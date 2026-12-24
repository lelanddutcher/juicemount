package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/memfs"
	"github.com/go-git/go-billy/v5/util"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// uploadedFS opens a file whose local copy goes away before the read, `ends`
// times. After that the file is read from the volume.
type uploadedFS struct {
	billy.Filesystem
	ends, opens int
}

type goneLocalCopy struct{ billy.File }

func (goneLocalCopy) ReadAt([]byte, int64) (int, error) { return 0, pin.ErrSpoolDrained }

func (f *uploadedFS) Open(name string) (billy.File, error) {
	fh, err := f.Filesystem.Open(name)
	if f.opens++; err == nil && f.opens <= f.ends {
		return goneLocalCopy{fh}, nil
	}
	return fh, err
}

// The upload of a save ends between the open and the read of one READ. The file
// is there: the program gets its bytes, not "no such file".
func TestReadGoesOnWhenTheUploadEnds(t *testing.T) {
	for _, c := range []struct {
		ends int
		want NFSStatus
	}{{0, NFSStatusOk}, {1, NFSStatusOk}, {resolveTries, NFSStatusOk}, {100, NFSStatusJukebox}} {
		fs := &uploadedFS{Filesystem: memfs.New(), ends: c.ends}
		if err := util.WriteFile(fs, "a.txt", []byte("bytes"), 0o644); err != nil {
			t.Fatal(err)
		}
		fs.opens = 0
		var b bytes.Buffer
		if err := xdr.Write(&b, nfsReadArgs{Handle: []byte{1}, Count: 64}); err != nil {
			t.Fatal(err)
		}
		w := newTestResponse(b.Bytes())
		err := onRead(context.Background(), w, &movingHandler{mockHandler{fs: fs}, [][]string{{"a.txt"}}})
		got := NFSStatusOk
		var status *NFSStatusError
		if errors.As(err, &status) {
			got = status.NFSStatus
		} else if err == nil {
			body := replyBodyAfterRPCHeader(t, w.writer.Bytes())
			got = NFSStatus(binary.BigEndian.Uint32(body))
			if !bytes.Contains(body, []byte("bytes")) {
				t.Errorf("%d times: the answer has no bytes", c.ends)
			}
		}
		if got != c.want {
			t.Errorf("%d times: %v (%v), want %v", c.ends, got, err, c.want)
		}
	}
}
