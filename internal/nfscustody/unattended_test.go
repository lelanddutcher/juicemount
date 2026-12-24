package nfscustody

import (
	"errors"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
)

// An attempt that may not prompt names the reason, so the service can wait for
// the app. Outside /Volumes no administrator can help, and it says nothing.
func TestUnattendedMountNamesTheMissingAdministrator(t *testing.T) {
	for path, want := range map[string]bool{"/Volumes/jm-no-such-fixture": true, "/no-such-parent/volume": false} {
		c, _, _ := noMountController(t)
		c.spec.MountPath = path
		err := c.startCommand(mountbroker.Record{Version: 1, BootID: "boot", OperationID: "0123456789abcdef0123456789abcdef"})
		if err == nil || errors.Is(err, ErrNeedsAdministrator) != want || c.provisionAttempted {
			t.Errorf("%s: %v (prompted=%v), want administrator=%v", path, err, c.provisionAttempted, want)
		}
	}
}
