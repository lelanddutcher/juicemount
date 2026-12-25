//go:build darwin || linux

package metadata

import (
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/privatefile/forkstorm"
)

func TestStoreFileLockIsFreeAfterClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.db")
	forkstorm.Relock(t, func() error {
		l, _, err := acquireStoreFileLock(path)
		if err == nil {
			err = l.Close()
		}
		return err
	})
}
