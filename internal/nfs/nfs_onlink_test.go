package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	"github.com/go-git/go-billy/v5"
)

type staleHandler struct{ mockHandler }

func (staleHandler) FromHandle([]byte) (billy.Filesystem, []string, error) {
	return nil, nil, errors.New("no such file")
}

// macOS checks the length of the answer: with too few bytes `ln` says "RPC struct is
// bad", and not that the volume has no hard links.
func TestHardLinkIsNotSupported(t *testing.T) {
	refused := NFSStatusNotSupp
	if runtime.GOOS == "darwin" {
		refused = 45 // ENOTSUP in Apple's sys/errno.h
	}
	for name, tc := range map[string]struct {
		handler Handler
		want    NFSStatus
	}{
		"a file":         {&mockHandler{fs: &mockFS{}}, refused},
		"a file no more": {&staleHandler{}, NFSStatusStale},
	} {
		t.Run(name, func(t *testing.T) {
			w := &response{conn: &conn{Server: &Server{}}, writer: &bytes.Buffer{}, req: &request{
				// LINK3args (RFC 1813, 3.3.15): the file, the folder, the new name.
				Body: xdrBody(t, []byte{1, 2, 3, 4}, DirOpArg{Handle: []byte{5, 6, 7, 8}, Filename: []byte("b")}),
			}}
			err := onLink(context.Background(), w, tc.handler)
			if err == nil {
				t.Fatal("a hard link was made")
			}
			body, err := w.errorFmt(err).(*StatusErrorWithBody).MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			// LINK3resfail: status, post_op_attr, and wcc_data with its two flags.
			want := append(binary.BigEndian.AppendUint32(nil, uint32(tc.want)), make([]byte, 12)...)
			if !bytes.Equal(body, want) {
				t.Errorf("the answer is %x, want %x", body, want)
			}
		})
	}
}

// FSINFO3resok ends with the properties. macOS tells programs from them whether the
// volume has hard links.
func TestTheVolumeSaysThatItHasNoHardLinks(t *testing.T) {
	w := &response{conn: &conn{Server: &Server{}}, writer: &bytes.Buffer{}, req: &request{Body: xdrBody(t, []byte{1, 2, 3, 4})}}
	if err := onFSInfo(context.Background(), w, &mockHandler{fs: &erofsFS{mockFS: &mockFS{}}}); err != nil {
		t.Fatal(err)
	}
	out := w.writer.Bytes()
	if got := binary.BigEndian.Uint32(out[len(out)-4:]); got&FSInfoPropertyLink != 0 || got&FSInfoPropertySymlink == 0 {
		t.Errorf("properties %#x, want symbolic links and no hard links", got)
	}
}
