package metadata

import (
	"crypto/rand"
	"encoding/hex"
	"path"
	"path/filepath"
	"strings"
)

// The names and numbers in the records of saves. The table spool_custody belongs to an
// upload that no version of the app ever ran. It stays, because the rules of other tables
// ask that it has no row, also in an older version that opens this database.

// NewSpoolCustodyID makes the 128-bit number of an operation or of a private file.
func NewSpoolCustodyID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func validCustodyID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(b) == 16 && id == hex.EncodeToString(b)
}

func validCustodyPath(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.HasPrefix(name, "../") &&
		!strings.HasPrefix(name, "/") && !strings.ContainsRune(name, 0) && path.Clean(name) == name
}

func validPrivatePath(name string) bool {
	return name != "" && filepath.IsAbs(name) && filepath.Clean(name) == name && !strings.ContainsRune(name, 0)
}

func validIdentity(identity string) bool { return identity != "" && !strings.ContainsRune(identity, 0) }
