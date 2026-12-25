package mountbroker

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lelanddutcher/juicemount/internal/privatefile"
	"golang.org/x/sys/unix"
)

// Custodian is a running "juicemount-mount-probe --nfs-custodian" of this user.
// It holds one mount's descriptor and can only unmount that mount.
type Custodian struct {
	PID       int
	Orphan    bool // its service has died
	Operation string
}

// TakeOverJournal frees the journal of a mount that is over from the custodian
// of a dead service. Builds up to 0.5.2 unmount with the lock held, and the
// unmount of a mount whose server is gone can hang in the kernel for ever; only
// a restart of the Mac ends such a process. The proof:
//
//   - The record says Observed, and it stays so. Whoever holds the lock to mount
//     writes InFlight first, so the holder cannot mount anything.
//   - No mount command runs, and two complete lists, pause apart, do not have
//     the mount.
//   - The custodian of exactly this operation runs, and its service has died.
//
// The custodian is killed first. If it hangs, the signal waits for it, so it can
// never write its old result over a newer record. Then the lock gets a new file.
// It returns the reason when the journal stays in use.
func (c Creator) TakeOverJournal(ctx context.Context, mountPath string, pause time.Duration, noMountCommand func() error,
	custodians func() ([]Custodian, error), kill func(pid int) error) error {
	before, err := readUnlocked(c.Directory, mountPath)
	if err != nil {
		return fmt.Errorf("%w; it cannot be read: %w", ErrJournalBusy, err)
	}
	if before == nil || before.State != Observed || before.Mount == nil {
		return fmt.Errorf("%w, which may still be mounting", ErrJournalBusy)
	}
	list, err := custodians()
	if err != nil {
		return fmt.Errorf("%w; its owner is not known: %w", ErrJournalBusy, err)
	}
	var mine []Custodian
	for _, p := range list {
		if p.Operation != before.OperationID {
			continue
		}
		if !p.Orphan {
			return fmt.Errorf("%w (custodian %d, whose service runs)", ErrJournalBusy, p.PID)
		}
		mine = append(mine, p)
	}
	if len(mine) == 0 {
		return fmt.Errorf("%w; no custodian of that mount runs", ErrJournalBusy)
	}
	held := fmt.Sprintf("custodian %d of a service that has died", mine[0].PID)
	for i := range 2 {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(pause):
			}
		}
		if err := noMountCommand(); err != nil {
			return fmt.Errorf("%w (%s): %w", ErrJournalBusy, held, err)
		}
		snapshot, err := c.Observe(ctx)
		if err != nil || !exactAbsent(snapshot, *before, before.Mount.FSID) {
			return errors.Join(fmt.Errorf("%w (%s); the mount is still there or cannot be checked", ErrJournalBusy, held), err)
		}
	}
	for _, p := range mine {
		if err := kill(p.PID); err != nil && !errors.Is(err, unix.ESRCH) {
			return fmt.Errorf("%w (%s, which cannot be ended: %w)", ErrJournalBusy, held, err)
		}
	}
	// An ordinary custodian ends now and frees the lock.
	for deadline := time.Now().Add(time.Second); ; time.Sleep(20 * time.Millisecond) {
		j, err := openJournal(c.Directory, mountPath)
		if err == nil {
			j.close()
			return nil
		}
		if !errors.Is(err, ErrJournalBusy) {
			return err
		}
		if time.Now().After(deadline) {
			break
		}
	}
	now, err := readUnlocked(c.Directory, mountPath)
	if err != nil || !exactObservedRecord(now, *before) {
		return errors.Join(fmt.Errorf("%w; it has changed", ErrJournalBusy), err)
	}
	return replaceLock(c.Directory, mountPath)
}

func journalName(mountPath string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(mountPath)))
	return hex.EncodeToString(sum[:]) + ".json"
}

func openJournalDirectory(directory string) (*os.File, error) {
	if !filepath.IsAbs(directory) || filepath.Clean(directory) != directory {
		return nil, errors.New("invalid journal directory")
	}
	dir, err := os.Open(directory)
	if err != nil {
		return nil, err
	}
	if err := privateFile(dir, true); err != nil {
		_ = dir.Close()
		return nil, err
	}
	return dir, nil
}

// readUnlocked reads the record without its lock. Every write is one rename of a
// complete file, so the content is never half-written, but it can be old.
func readUnlocked(directory, mountPath string) (*Record, error) {
	dir, err := openJournalDirectory(directory)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	return (&journal{dir: dir, name: journalName(mountPath)}).read()
}

// replaceLock puts a new lock file under the lock's name in one step. The old
// file stays with the process that holds it.
func replaceLock(directory, mountPath string) error {
	dir, err := openJournalDirectory(directory)
	if err != nil {
		return err
	}
	defer dir.Close()
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	temp := ".pending-" + hex.EncodeToString(nonce[:])
	f, err := privatefile.OpenAt(dir, temp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := unix.Renameat(int(dir.Fd()), temp, int(dir.Fd()), journalName(mountPath)+".lock"); err != nil {
		_ = unix.Unlinkat(int(dir.Fd()), temp, 0)
		return err
	}
	return dir.Sync()
}

// lockStillNamed: a lock counts only on the file that has the lock's name now.
func lockStillNamed(dir, lock *os.File, name string) error {
	var held, named unix.Stat_t
	if err := unix.Fstat(int(lock.Fd()), &held); err != nil {
		return err
	}
	if err := unix.Fstatat(int(dir.Fd()), name, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if held.Dev != named.Dev || held.Ino != named.Ino {
		return fmt.Errorf("%w; its lock was replaced", ErrJournalBusy)
	}
	return nil
}

// custodianOperation reads the answer of kern.procargs2: the number of
// arguments, the path of the program, padding, and then the arguments (session,
// boot, operation, path, source after the flag; nfscustody startSession).
func custodianOperation(raw []byte) (string, bool) {
	if len(raw) < 4 {
		return "", false
	}
	_, rest, ok := strings.Cut(string(raw[4:]), "\x00")
	if !ok {
		return "", false
	}
	args := strings.Split(strings.TrimLeft(rest, "\x00"), "\x00")
	if len(args) < 7 || args[1] != "--nfs-custodian" || !canonicalOperationID(args[4]) {
		return "", false
	}
	return args[4], true
}
