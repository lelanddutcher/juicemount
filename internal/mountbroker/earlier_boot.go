package mountbroker

import (
	"context"
	"errors"
	"fmt"
)

// RetireEarlierBoot closes the record of a mount from an earlier boot. Neither a
// mount nor its mount command survives a restart of the Mac, so the record is
// over, and CreateBound supersedes it as it is. JuiceMount 0.5.2 does not: it
// refuses every mount over an open record. A record of this boot is an error.
func (c Creator) RetireEarlierBoot(ctx context.Context, mountPath string) error {
	if ctx == nil || c.Observe == nil {
		return errors.New("missing retirement dependency")
	}
	journal, err := openJournal(c.Directory, mountPath)
	if err != nil {
		return err
	}
	defer journal.close()
	old, err := journal.read()
	if err != nil || old == nil || old.State == Retired {
		return err
	}
	now, err := c.Observe(ctx)
	if err != nil || !validSnapshot(now) {
		return fmt.Errorf("mount list unavailable: %w", observationError(err))
	}
	if now.BootID == old.BootID {
		return errors.New("the mount record is of this boot")
	}
	old.State = Retired
	return journal.write(*old)
}
