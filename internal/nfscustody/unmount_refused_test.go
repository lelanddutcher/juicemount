package nfscustody

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
)

type busyHoldersHelper struct {
	outcome client.Outcome
	err     error
	cancels int
}

func (h *busyHoldersHelper) Register(context.Context, client.RegisterRequest) (UnmountLease, error) {
	return nil, errors.New("unused")
}

func (h *busyHoldersHelper) Retire(context.Context, string, client.RetireRequest, time.Duration) (client.Outcome, error) {
	return h.outcome, h.err
}

func (h *busyHoldersHelper) Cancel(context.Context, string) (client.Outcome, error) {
	h.cancels++
	return client.Outcome{OpID: h.outcome.OpID, State: "CANCELLED"}, nil
}

type staticLease struct{ op string }

func (l staticLease) OpID() string          { return l.op }
func (l staticLease) Lost() <-chan struct{} { return nil }
func (l staticLease) Err() error            { return nil }
func (l staticLease) Close()                {}

func TestStopPreservesBusyHoldersInUnmountRefusedError(t *testing.T) {
	const opID = "0123456789abcdef0123456789abcdef"
	row := mounttable.MountEntry{
		Path:   "/Volumes/TestBusy",
		Source: "127.0.0.1:/jm-test",
		Type:   "nfs",
		FSID:   [2]int32{11, 22},
	}
	spec := mountbroker.Spec{
		MountPath: row.Path,
		Source:    row.Source,
	}
	rec := mountbroker.Record{
		Version:     1,
		OperationID: opID,
		BootID:      "boot-1",
		State:       mountbroker.Observed,
		Spec:        spec,
		Mount:       &row,
	}

	helper := &busyHoldersHelper{
		outcome: client.Outcome{
			OpID:  opID,
			State: "BACKOFF",
			Holders: []client.Holder{
				{PID: 101, Name: "Premiere Pro", Files: 2},
				{PID: 102, Name: "Premiere Pro", Files: 1},
				{PID: 202, Name: "Finder", Files: 1},
				{PID: 303, Name: "", Files: 1},
			},
		},
		err: client.ErrPending,
	}

	done := make(chan struct{})
	close(done)

	c := &Controller{
		creator: mountbroker.Creator{
			Observe: func(context.Context) (mounttable.Snapshot, error) {
				return mounttable.Snapshot{
					Version: 1,
					BootID:  "boot-1",
					Entries: []mounttable.MountEntry{row},
				}, nil
			},
		},
		spec:           spec,
		options:        "nfsv3",
		helper:         "/nonexistent-probe-helper",
		gate:           make(chan struct{}, 1),
		started:        true,
		jobDone:        done,
		commandDone:    done,
		commandStarted: false,
		record:         &rec,
		unmountd:       helper,
		unmountdLease:  staticLease{op: opID},
		unmountdOp:     opID,
		unmountdState:  HelperStateRegistered,
	}
	c.gate <- struct{}{}

	err := c.Stop(context.Background(), 3*time.Second)
	if err == nil {
		t.Fatal("Stop succeeded while unmount helper reported BACKOFF/ErrPending")
	}
	if !errors.Is(err, client.ErrPending) {
		t.Fatalf("Stop error does not wrap client.ErrPending: %v", err)
	}
	var refused *UnmountRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("Stop error is %T (%v), want *UnmountRefusedError", err, err)
	}
	if !refused.Busy || refused.State != "BACKOFF" {
		t.Fatalf("refused = %+v, want Busy=true State=BACKOFF", refused)
	}
	wantNames := []string{"Premiere Pro", "Finder", "pid 303"}
	if got := refused.HolderNames(); !reflect.DeepEqual(got, wantNames) {
		t.Fatalf("HolderNames = %v, want %v", got, wantNames)
	}
	if !strings.Contains(err.Error(), "Premiere Pro, Finder, pid 303") {
		t.Fatalf("Error() = %q, want formatted holder names", err.Error())
	}
	if helper.cancels != 1 {
		t.Fatalf("helper cancels = %d, want 1", helper.cancels)
	}
}
