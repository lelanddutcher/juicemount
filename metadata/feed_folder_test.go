package metadata

import (
	"context"
	"net"
	"testing"
	"time"
)

func deferredClient(t *testing.T, addr string) (*Store, *RedisClient) {
	t.Helper()
	s, err := Open(t.TempDir() + "/m.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	rc, err := NewRedisClientDeferred("redis://"+addr, s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rc.Stop)
	return s, rc
}

// The feed's news of a folder that is known already keep its exact date.
func TestFolderEventKeepsTheExactDate(t *testing.T) {
	s, rc := deferredClient(t, "127.0.0.1:1")
	rc.SetBackendQualified(true)
	dir := MakeEntry("media", true, 0, time.Unix(1700000000, 123), 2)
	dir.MtimeNsecKnown = true
	if err := s.Insert(dir); err != nil {
		t.Fatal(err)
	}
	rc.ApplyEvent(MetadataEvent{Op: "create", Path: "media", Inode: 2, IsDir: true, Mtime: 1700000001})
	if e := s.LookupByPath("media"); !e.MtimeNsecKnown || e.Mtime.Nanosecond() != 123 {
		t.Fatalf("%v, exact %v", e.Mtime, e.MtimeNsecKnown)
	}
	rc.ApplyEvent(MetadataEvent{Op: "create", Path: "media", Inode: 99, IsDir: true, Mtime: 1700000001})
	if e := s.LookupByPath("media"); e.Inode != 99 {
		t.Fatalf("another folder was not taken over: %d", e.Inode)
	}
}

// A server that takes the questions and answers none is an error, so that the
// caller stops asking.
func TestReadParentPathProofsWithoutAnyAnswer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, rc := deferredClient(t, ln.Addr().String())
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	q := PathProofRequest{Path: "media/clip.mov", ExpectedInodes: []uint64{2, 3}}
	if got, err := rc.ReadParentPathProofs(ctx, "volume", []PathProofRequest{q, q}); err == nil {
		t.Fatalf("no error: %v", got)
	}
	// No question at all is no failure of the server.
	if got, err := rc.ReadParentPathProofs(ctx, "volume", []PathProofRequest{{}}); err != nil || got[0].Err == nil {
		t.Fatalf("%v %v", got, err)
	}
}
