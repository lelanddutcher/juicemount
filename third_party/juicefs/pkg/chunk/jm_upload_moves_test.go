package chunk

// JuiceMount: a slow link is no error (patch 0051, jm_upload_moves.go).

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
)

// slowLink takes a body in small parts, as a connection does. With stall it takes
// nothing after the first part.
type slowLink struct {
	object.ObjectStorage
	pause time.Duration
	stall atomic.Bool
	puts  atomic.Int32
}

func (s *slowLink) Put(key string, in io.Reader, getters ...object.AttrGetter) error {
	s.puts.Add(1)
	var got bytes.Buffer
	for {
		n, err := io.CopyN(&got, in, 256<<10)
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return err
		}
		if s.stall.Load() {
			time.Sleep(3 * time.Second)
		}
		_ = n
		time.Sleep(s.pause)
	}
	return s.ObjectStorage.Put(key, &got, getters...)
}

func slowLinkStore(t *testing.T, encrypted bool) (*slowLink, ChunkStore) {
	t.Helper()
	mem, err := object.CreateStorage("mem", "", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	link := &slowLink{ObjectStorage: mem, pause: 60 * time.Millisecond}
	var storage object.ObjectStorage = link
	if encrypted {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		enc, err := object.NewDataEncryptor(object.NewRSAEncryptor(key), object.AES256GCM_RSA)
		if err != nil {
			t.Fatal(err)
		}
		storage = object.NewEncrypted(link, enc)
	}
	conf := laneConf(0)
	conf.PutTimeout, conf.MaxRetries = 500*time.Millisecond, 1
	return link, NewCachedStore(storage, conf, nil)
}

// One block takes twice the time limit. Upstream gave each try up, and the block failed.
func TestJMSlowPutThatMovesIsNoError(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		link, store := slowLinkStore(t, encrypted)
		w := store.NewWriter(1)
		if _, err := w.WriteAt(make([]byte, 4<<20), 0); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := w.Finish(4 << 20); err != nil {
			t.Errorf("encrypted %v: %v after %v", encrypted, err, time.Since(start))
		}
		if n := link.puts.Load(); n != 1 || time.Since(start) < 700*time.Millisecond {
			t.Errorf("encrypted %v: %d tries in %v, want 1 that is slower than the limit", encrypted, n, time.Since(start))
		}
		if at := store.(*cachedStore).JMLastSent(); time.Since(at) > time.Second {
			t.Errorf("the store says that it sent at %v", at)
		}
	}
}

// A PUT whose bytes do not go out ends at the limit.
func TestJMPutThatStandsStillEnds(t *testing.T) {
	link, store := slowLinkStore(t, false)
	link.stall.Store(true)
	start := time.Now()
	err := store.(*cachedStore).put("chunks/0/0/1_0_4194304", NewPage(make([]byte, 4<<20)))
	if !errors.Is(err, utils.ErrFuncTimeout) || time.Since(start) > 2*time.Second {
		t.Fatalf("%v after %v, want a time-out after the limit of 0.5 s", err, time.Since(start))
	}
}
