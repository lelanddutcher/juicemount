package servicecontrol

import (
	"testing"

	"github.com/lelanddutcher/juicemount/internal/privatefile/forkstorm"
)

func TestLifetimeLockIsFreeAfterClose(t *testing.T) {
	path := testPath(t)
	forkstorm.Relock(t, func() error {
		s, err := Listen(path)
		if err == nil {
			err = s.Close()
		}
		return err
	})
}
