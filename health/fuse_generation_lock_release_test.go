package health

import (
	"os"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/privatefile"
	"github.com/lelanddutcher/juicemount/internal/privatefile/forkstorm"
	"golang.org/x/sys/unix"
)

func TestGenerationLockIsFreeAfterClose(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	forkstorm.Relock(t, func() error {
		f, err := privatefile.OpenAt(dir, "ledger.lock", os.O_RDWR|os.O_CREATE, 0600)
		if err != nil {
			return err
		}
		r := &GenerationReservation{lock: f}
		defer r.close()
		return unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	})
}
