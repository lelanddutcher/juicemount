package nfs

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE LAST STEP OF AN UPLOAD FAILED.
//
// The bytes were sent and checked, the row is done, and then the mode, the
// caches or the cleanup failed. A common cause is that the file is gone: macOS
// deletes "._name" on a mount without native extended attributes when another
// file is renamed over "name", and JuiceFS answers a chmod of a deleted file
// with EPERM. The local bytes are still in the spool, so the volume decides:
//
//   - the name holds the file this row sent: the upload is complete;
//   - the name holds nothing, or another file: the row goes back and is sent
//     again. An ordinary attempt never overwrites another writer's file;
//   - the volume does not answer: the name stays held and this is asked again.

// failCompletion settles the last step at once, or leaves the name held with
// settleCompletion to be repeated. resend: the published file is not trusted.
func (d *Drainer) failCompletion(p *pendingDrain, result metadata.DrainCommitResult, op *namespaceOperation, cause error, resend bool) {
	row, dest, n := p.row, p.dest, p.n
	item := itemsForPending(*p)
	_ = p.closeFD()
	settle := func() error { return d.settleCompletion(row, dest, n, item, result, cause, resend) }
	err := settle()
	if err == nil {
		return
	}
	op.what, op.poison, op.settle = "upload", true, settle
	d.holdCompletion(row, errors.Join(cause, err))
}

func (d *Drainer) settleCompletion(row *metadata.SpoolRow, dest string, n int64, item metadata.DrainCommitItem, result metadata.DrainCommitResult, cause error, resend bool) error {
	if pin.IsOffline() {
		return pin.ErrOfflineNotAvailable
	}
	rt := d.nsRoute()
	if ok, why := rt.canDrain(); !ok {
		return fmt.Errorf("the volume is not mounted: %s", why)
	}
	st, err := d.nsLstatUnix(rt, dest)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	_, inode, _ := strings.Cut(item.BackingIdentity, ":")
	if err == nil && !resend && st.Mode&unix.S_IFMT == unix.S_IFREG && st.Size == item.Size && fmt.Sprint(st.Ino) == inode {
		if err := d.spool.CompleteAcknowledgedDrain(item, result); err != nil {
			return err
		}
		if d.ns != nil {
			d.ns.dropNameCaches(item.NFSPath)
		}
		d.metrics.DrainsSucceeded.Add(1)
		d.metrics.BytesDrained.Add(n)
		d.lastDrainSuccessNanos.Store(time.Now().UnixNano())
		jmlog.Warn("the last step of an upload failed, but the volume has the file; the upload is complete",
			"path", item.NFSPath, "error", cause.Error())
		if d.onDrainSucceeded != nil {
			d.onDrainSucceeded(item.NFSPath)
		}
		return nil
	}
	if err := d.spool.Meta().ReopenDrainCompletion(item, result); err != nil {
		return err
	}
	jmlog.Warn("the volume does not have the file that was just uploaded; it is sent again",
		"path", item.NFSPath, "error", cause.Error())
	d.failTransient(row, fmt.Errorf("the uploaded file is not at its name: %w", cause))
	return nil
}
