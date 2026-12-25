package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/derivatives"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A file that was made on this Mac keeps its local number on the mount after its upload.
// What is kept for it on the volume has the volume's inode. A consumer that asks with the
// number that it sees gets the file's answers, and a registration names the inode to use.
func TestTheNumberOfAFileMadeHereLeadsToItsDerivatives(t *testing.T) {
	const local, other, onVolume = uint64(1<<63 + 45), uint64(1<<63 + 46), uint64(2000009)
	root := t.TempDir()
	files, err := metadata.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	kept, err := derivatives.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer kept.Close()
	made := time.Unix(1700000000, 0)
	for name, inode := range map[string]uint64{"clip.mov": local, "waits.mov": other} {
		if err := files.Insert(metadata.MakeEntry(name, false, 4096, made, inode)); err != nil {
			t.Fatal(err)
		}
	}
	files.NoteFileInode("clip.mov", local, onVolume)

	at, blob := derivatives.DerivBlobRel(onVolume, "poster.jpg"), "poster.jpg"
	if err := os.MkdirAll(filepath.Dir(filepath.Join(root, at)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, at), []byte("JPEGDATA"), 0o644); err != nil {
		t.Fatal(err)
	}
	size, mtime := int64(4096), made.Unix()
	if err := kept.PutSource(onVolume, nil); err != nil {
		t.Fatal(err)
	}
	if err := kept.PutDeriv(onVolume, derivatives.DerivRow{Kind: "thumbnail", Status: "ready", Producer: "farm", BlobRelPath: &blob, SourceSize: &size, SourceMtime: &mtime}); err != nil {
		t.Fatal(err)
	}
	if err := kept.PutMetadata(onVolume, "tech", "farm", 1, nil, json.RawMessage(`{"streams":[]}`)); err != nil {
		t.Fatal(err)
	}

	globalMu.Lock()
	wasFiles, wasKept, wasRoot := globalStore, globalDerivStore, globalFUSEPath
	globalStore, globalDerivStore, globalFUSEPath = files, kept, root
	globalMu.Unlock()
	defer func() {
		globalMu.Lock()
		globalStore, globalDerivStore, globalFUSEPath = wasFiles, wasKept, wasRoot
		globalMu.Unlock()
	}()

	ask := func(h http.HandlerFunc, method, url string, body any) (int, []byte) {
		t.Helper()
		b, _ := json.Marshal(body)
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest(method, url, bytes.NewReader(b)))
		return w.Code, w.Body.Bytes()
	}
	for what, url := range map[string]string{"derivatives": "/derivatives?inode=%d", "metadata": "/metadata?inode=%d"} {
		h := map[string]http.HandlerFunc{"derivatives": handleDerivativesHTTP, "metadata": handleMetadataHTTP}[what]
		var got struct {
			Inode  uint64
			Exists bool
		}
		_, body := ask(h, "GET", fmt.Sprintf(url, local), nil)
		if err := json.Unmarshal(body, &got); err != nil || !got.Exists || got.Inode != local {
			t.Errorf("%s: %s (%v)", what, body, err)
		}
	}
	for what, h := range map[string]http.HandlerFunc{"lookup": handleLookupHTTP, "residency": handleResidencyHTTP} {
		var got struct{ Inode uint64 }
		_, body := ask(h, "GET", "/"+what+"?path=clip.mov", nil)
		if err := json.Unmarshal(body, &got); err != nil || got.Inode != onVolume {
			t.Errorf("%s: %s (%v), want inode %d", what, body, err, onVolume)
		}
	}
	var batch map[string]struct {
		ReadyKinds []string `json:"ready_kinds"`
	}
	_, body := ask(handleDerivativesBatchHTTP, "POST", "/derivatives/batch", map[string]any{"inodes": []uint64{local, other}})
	if err := json.Unmarshal(body, &batch); err != nil || len(batch[fmt.Sprint(local)].ReadyKinds) != 1 || len(batch[fmt.Sprint(other)].ReadyKinds) != 0 {
		t.Errorf("batch: %s (%v)", body, err)
	}
	if code, body := ask(handleBlobHTTP, "GET", fmt.Sprintf("/blob?inode=%d&kind=thumbnail", local), nil); code != 200 || string(body) != "JPEGDATA" {
		t.Errorf("blob: %d %q", code, body)
	}

	// The row still has the local number: the folder was not read since the upload.
	for inode, want := range map[uint64]uint64{local: onVolume, other: 0} {
		var c registerConflict
		code, body := ask(handleDerivativesRegisterHTTP, "POST", "/derivatives/register", map[string]any{
			"inode": inode, "kind": "thumbnail", "producer": "on-device", "source_size": size, "source_mtime": mtime, "blob_rel_path": "poster.jpg"})
		if err := json.Unmarshal(body, &c); err != nil || code != 409 || c.Code != "synthetic_inode" || c.RealInode != want {
			t.Errorf("register %d: %d %s, want real_inode %d", inode, code, body, want)
		}
	}
}
