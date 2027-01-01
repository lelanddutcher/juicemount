package nfscustody

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
)

type fakePreparer struct {
	*fakeUnmountd
	answer func(client.MountpointArgs) (client.MountpointResult, error)
	calls  []client.MountpointArgs
}

func (f *fakePreparer) PrepareMountpoint(_ context.Context, a client.MountpointArgs) (client.MountpointResult, error) {
	f.calls = append(f.calls, a)
	return f.answer(a)
}

func created(a client.MountpointArgs) (client.MountpointResult, error) {
	return client.MountpointResult{Request: a, Path: "/Volumes/" + a.Name, UID: uint32(501), State: client.MountpointCreated,
		ParentDev: 7, ParentIno: 8, LeafDev: 7, LeafIno: 9, AfterUID: 501, AfterGID: 20, AfterMode: 0o700}, nil
}

// helperRig is a controller for /Volumes/JMTest whose /Volumes classifies as
// a fixed trusted parent, with the E-11 helper answering through answer.
func helperRig(t *testing.T, interactive bool, answer func(client.MountpointArgs) (client.MountpointResult, error)) (*Controller, *fakePreparer, mountbroker.Record) {
	c, _, _ := noMountController(t)
	c.spec.MountPath, c.interactive, c.targetUID, c.targetGID = "/Volumes/JMTest", interactive, 501, 20
	old := classifyForHelper
	classifyForHelper = func(string) (string, uint64, uint64, uint64, uint64, error) { return "create", 7, 8, 0, 0, nil }
	t.Cleanup(func() { classifyForHelper = old })
	f := &fakePreparer{fakeUnmountd: &fakeUnmountd{}, answer: answer}
	c.SetUnmountHelper(f)
	return c, f, mountbroker.Record{BootID: "boot", OperationID: strings.Repeat("0a", 16)}
}

func TestHelperMountpointOutcomes(t *testing.T) {
	uncertain := func(err error) func(client.MountpointArgs) (client.MountpointResult, error) {
		return func(client.MountpointArgs) (client.MountpointResult, error) { return client.MountpointResult{}, err }
	}
	for _, tc := range []struct {
		name   string
		answer func(client.MountpointArgs) (client.MountpointResult, error)
		want   helperOutcome
	}{
		{"refused", uncertain(client.ErrMountpointRefused), helperNoEffect},
		{"older helper", uncertain(&client.DaemonError{Code: client.CodeBadRequest}), helperNoEffect},
		{"before send", uncertain(client.ErrUnavailable), helperNoEffect},
		{"after send", uncertain(fmt.Errorf("%w: after send: %v", client.ErrMountpointUncertain, client.ErrUnavailable)), helperUncertain},
		{"uncorrelated", func(a client.MountpointArgs) (client.MountpointResult, error) {
			r, _ := created(a)
			r.Path = "/Volumes/Other"
			return r, nil
		}, helperUncertain},
		{"created", created, helperCommitted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, f, rec := helperRig(t, true, tc.answer)
			got, _ := c.prepareWithHelper(rec)
			if got != tc.want || len(f.calls) != 1 || f.calls[0].Name != "JMTest" || f.calls[0].GID != 20 || f.calls[0].Operation != rec.OperationID {
				t.Fatalf("outcome %d want %d, calls %+v", got, tc.want, f.calls)
			}
			if c.provisionAttempted != (tc.want != helperNoEffect) || (c.provisionReceipt != nil) != (tc.want == helperCommitted) {
				t.Fatalf("custody state attempted=%v receipt=%v", c.provisionAttempted, c.provisionReceipt)
			}
		})
	}
}

// An uncertain helper call is retained like an uncertain administrator call:
// no administrator prompt races it, and Stop does not drop the operation.
func TestHelperUncertainRetainsCustody(t *testing.T) {
	c, f, _ := helperRig(t, true, func(client.MountpointArgs) (client.MountpointResult, error) {
		return client.MountpointResult{}, fmt.Errorf("%w: after send: %v", client.ErrMountpointUncertain, client.ErrTimeout)
	})
	var startErr error
	<-c.createOperation(context.Background(), func(r mountbroker.Record) error { startErr = c.startCommand(r); return startErr })
	if len(f.calls) != 1 || c.provisionCmd != nil || startErr == nil || !strings.Contains(startErr.Error(), "mountpoint outcome uncertain") {
		t.Fatalf("helper calls %d, administrator route started %v, start error %v", len(f.calls), c.provisionCmd != nil, startErr)
	}
	if err := c.Stop(context.Background(), time.Second); err == nil || !strings.Contains(err.Error(), "provision outcome remains uncertain") || c.retired {
		t.Fatalf("uncertain helper outcome dropped: %v", err)
	}
}

// Non-interactive starts (background remounts) use the helper too; a proven
// refusal then ends with the original target error and no prompt.
func TestHelperTriedWithoutInteraction(t *testing.T) {
	c, f, rec := helperRig(t, false, func(client.MountpointArgs) (client.MountpointResult, error) {
		return client.MountpointResult{}, client.ErrMountpointRefused
	})
	if err := c.startCommand(rec); err == nil || errors.Is(err, client.ErrMountpointRefused) || len(f.calls) != 1 || c.provisionAttempted {
		t.Fatalf("err %v calls %d attempted %v", err, len(f.calls), c.provisionAttempted)
	}
	c.spec.MountPath = "/Volumes/Data" // directVolumesLeaf accepts it, the helper's name rule does not
	if got, _ := c.prepareWithHelper(rec); got != helperNoEffect || len(f.calls) != 1 || c.provisionAttempted {
		t.Fatalf("reserved name reached the helper: %d", got)
	}
}
