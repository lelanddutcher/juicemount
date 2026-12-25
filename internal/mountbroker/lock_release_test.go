package mountbroker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/privatefile/forkstorm"
)

func TestJournalLockIsFreeAfterClose(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "journal")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	forkstorm.Relock(t, func() error {
		j, err := openJournal(dir, "/Volumes/fixture")
		if err == nil {
			j.close()
		}
		return err
	})
}
