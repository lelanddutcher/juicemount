package controlport

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/privatefile"
)

const (
	// Header carries the token. The token file holds this header as one line,
	// so "curl -H @<file>" sends it without putting it on a command line.
	Header = "X-JM-Control-Token"
	// RefusedHeader is set on every answer that Guard refused. Nothing ran, so
	// a client may read the file again and repeat the call once.
	RefusedHeader = "X-JM-Control-Refused"

	// Host is the only address that clients send the token to.
	Host = "127.0.0.1"

	tokenBytes  = 32
	maxFileSize = 256
)

// TokenFile is where the service that listens on this port keeps its token.
// The port is part of the name: two services of one user never share a port,
// so they never overwrite each other's file, and a client that calls another
// port never sends it this token.
func TokenFile(port string) (string, error) {
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
		return "", fmt.Errorf("control port %q is not a port number", port)
	}
	name := "control-" + port + ".token"
	scope, isolated, err := appisolation.CurrentControl()
	if err != nil {
		return "", err
	}
	if isolated {
		return filepath.Join(scope.Root, name), nil
	}
	base, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	// The private folder that also holds the service's socket.
	return filepath.Join(base, "JuiceMount", "service", name), nil
}

// NewToken returns 256 random bits as hex.
func NewToken() string {
	b := make([]byte, tokenBytes)
	_, _ = rand.Read(b) // never fails: crypto/rand ends the process instead
	return hex.EncodeToString(b)
}

// Publish puts token into the file at path. The caller already holds the
// port. A new file replaces whatever has the name, a link included: rename
// never follows it. The file is complete before it has the name.
func Publish(path, token string) error {
	dir, err := openPrivateDir(filepath.Dir(path), true)
	if err != nil {
		return err
	}
	defer dir.Close()
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	if err := sameDir(root, dir); err != nil {
		return err
	}
	name := filepath.Base(path)
	tmp := name + ".new"
	// Only a holder of this port writes this name, so a file that is there now
	// is left over from a service that was killed.
	if err := root.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := privatefile.OpenAt(dir, tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.WriteString(f, Header+": "+token+"\n")
	if err == nil {
		err = f.Chmod(0o600) // whatever the umask was
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = root.Rename(tmp, name)
	}
	if err != nil {
		_ = root.Remove(tmp)
	}
	return err
}

// Withdraw removes the file if it still holds token. The caller still holds
// the port, so no other service can publish between the two steps.
func Withdraw(path, token string) {
	if got, err := ReadToken(path); err == nil && got == token {
		_ = os.Remove(path)
	}
}

// ReadToken returns the token in the file at path. It accepts only a plain
// file that this user owns and nobody else can read.
func ReadToken(path string) (string, error) {
	dir, err := openPrivateDir(filepath.Dir(path), false)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	f, err := privatefile.OpenAt(dir, filepath.Base(path), os.O_RDONLY, 0)
	if err != nil {
		return "", err
	}
	defer f.Close()
	if err := private(f, false); err != nil {
		return "", err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxFileSize))
	if err != nil {
		return "", err
	}
	token, ok := strings.CutPrefix(strings.TrimSpace(string(data)), Header+": ")
	if raw, err := hex.DecodeString(token); !ok || err != nil || len(raw) != tokenBytes {
		return "", errors.New("control token file has unexpected content")
	}
	return token, nil
}

func openPrivateDir(path string, create bool) (*os.File, error) {
	if create {
		if err := os.MkdirAll(path, 0o700); err != nil {
			return nil, err
		}
	}
	dir, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	if err := private(dir, true); err != nil {
		dir.Close()
		return nil, err
	}
	return dir, nil
}

func private(f *os.File, directory bool) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	owner, ok := st.Sys().(*syscall.Stat_t)
	if !ok || int(owner.Uid) != os.Geteuid() || st.Mode().Perm()&0o077 != 0 ||
		st.IsDir() != directory || (!directory && !st.Mode().IsRegular()) {
		return errors.New("control token needs a file and folder that only this user can use")
	}
	return nil
}

func sameDir(root *os.Root, dir *os.File) error {
	a, err := root.Stat(".")
	if err != nil {
		return err
	}
	b, err := dir.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(a, b) {
		return errors.New("control token folder changed")
	}
	return nil
}
