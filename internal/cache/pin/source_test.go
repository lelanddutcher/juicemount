package pin

import (
	"context"
	"testing"
)

type recordingSource struct {
	PinSource
	opened []string
}

func (r *recordingSource) OpenPin(ctx context.Context, rel string) (PinFile, error) {
	r.opened = append(r.opened, rel)
	return r.PinSource.OpenPin(ctx, rel)
}

// Without a mount (engine level direct) the mount path is empty. A pin must
// then read through the source that was set, and end Ready.
func TestPinWithoutMountReadsThroughSource(t *testing.T) {
	s, p, path := pinnedFixture(t, "clip.mov", []byte("some frames"))
	src := &recordingSource{PinSource: mountSource{p.fusePath}}
	p.fusePath = ""
	p.SetSource(src)
	if err := claimAndPrefetch(t, s, p, path); err != nil {
		t.Fatal(err)
	}
	if e := pinEntry(t, s, path); e.Status != StatusReady {
		t.Fatalf("pin without a mount: %+v", e)
	}
	if len(src.opened) != 1 || src.opened[0] != "clip.mov" {
		t.Fatalf("opened %q", src.opened)
	}
}
