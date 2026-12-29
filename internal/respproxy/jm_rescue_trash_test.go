package respproxy

// JuiceFS patch 0060 (JMRescueTrash) through the real proxy in enforce mode:
// a non-root client can rescue a file that was displaced from its own leased
// project into .trash back into its original folder as a conflict copy, while
// attempting to rescue a file into another Mac's project is refused with EROFS
// and nothing written.

import (
	"context"
	"encoding/binary"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/vfs"
	"github.com/prometheus/client_golang/prometheus"
)

type jmTrashRescuer interface {
	JMRescueTrash(ctx meta.Context, trashDir meta.Ino, trashName string, expectedIno meta.Ino, destParent meta.Ino, destName string, attr *meta.Attr) syscall.Errno
}

func TestJMRescueTrashThroughProxy(t *testing.T) {
	r, db := cleanupScopeRig(t, 1)
	ctx := context.Background()
	ma := scopeClient(t, r, "mac1", nil)
	mb := scopeClient(t, r, "mac2", nil)
	ra, ok := ma.(jmTrashRescuer)
	if !ok {
		t.Fatal("the vendored meta client has no JMRescueTrash")
	}

	userCtx := meta.NewContext(100, 501, []uint32{20})

	// 1. Own project (A = ino 3): create clip.mov, replace it so oldIno lands in
	// .trash, simulate a teammate's late write into oldIno, then rescue as non-root.
	var oldIno, stageIno meta.Ino
	var oldAttr, stageAttr meta.Attr
	if st := ma.Create(userCtx, 3, "clip.mov", 0o644, 0, 0, &oldIno, &oldAttr); st != 0 {
		t.Fatalf("create clip.mov: %v", st)
	}
	if st := ma.Create(userCtx, 3, "stage.tmp", 0o644, 0, 0, &stageIno, &stageAttr); st != 0 {
		t.Fatalf("create stage.tmp: %v", st)
	}
	if st := ma.Rename(userCtx, 3, "stage.tmp", 3, "clip.mov", 0, nil, nil); st != 0 {
		t.Fatalf("replace clip.mov: %v", st)
	}
	if st := ma.GetAttr(userCtx, oldIno, &oldAttr); st != 0 || !oldAttr.Parent.IsTrash() {
		t.Fatalf("displaced clip.mov not in trash: st=%v parent=%d", st, oldAttr.Parent)
	}
	// Direct-Redis peer (e.g. Linux mount / render farm node) writes on an open fd
	// into the trashed inode after mac1's replacing rename.
	peerConf := meta.DefaultConf()
	peerConf.Retries = 0
	peerConf.MaxDeletes = 0
	peerConf.NoBGJob = true
	peer := meta.NewClient(fmt.Sprintf("redis://%s/%d", r.tp.Proxy.cfg.Upstream, testDB), peerConf)
	t.Cleanup(func() { _ = peer.Shutdown() })
	if _, err := peer.Load(false); err != nil {
		t.Fatalf("load peer meta: %v", err)
	}
	var sid uint64
	if st := peer.NewSlice(userCtx, &sid); st != 0 {
		t.Fatalf("peer new slice: %v", st)
	}
	if st := peer.Write(userCtx, oldIno, 0, 0, meta.Slice{Id: sid, Size: 512, Len: 512}, time.Now()); st != 0 {
		t.Fatalf("late write to trashed inode: %v", st)
	}

	trashDir := oldAttr.Parent
	trashLeaf := fmt.Sprintf("3-%d-clip.mov", oldIno)
	conflictLeaf := "clip (conflict teammate 2026-10-06 140309).mov"
	var rescuedAttr meta.Attr
	if st := ra.JMRescueTrash(userCtx, trashDir, trashLeaf, oldIno, 3, conflictLeaf, &rescuedAttr); st != 0 {
		t.Fatalf("JMRescueTrash in own project: %v", st)
	}
	noRefusals(t, r, "mac1", "JMRescueTrash in its own project")

	if got := db.HGet(ctx, "d3", conflictLeaf).Val(); got != mkEntry(typeFile, uint64(oldIno)) {
		t.Fatalf("rescued entry missing from d3: got %q, keys=%v", got, db.HKeys(ctx, "d3").Val())
	}
	if db.HExists(ctx, "d"+inoStr(uint64(trashDir)), trashLeaf).Val() {
		t.Fatalf("trash entry %q still present after rescue", trashLeaf)
	}
	if st := ma.GetAttr(userCtx, oldIno, &oldAttr); st != 0 || oldAttr.Parent != 3 || oldAttr.Length != 512 {
		t.Fatalf("rescued attr = %+v, st=%v; want parent=3 len=512", oldAttr, st)
	}

	// 2. Another Mac's project (B = ino 4): mac2 replaces secret.mov so it lands
	// in trash; mac1 attempting to rescue it into B must be refused (EROFS).
	var bOldIno, bStageIno meta.Ino
	var bOldAttr, bStageAttr meta.Attr
	if st := mb.Create(userCtx, 4, "secret.mov", 0o644, 0, 0, &bOldIno, &bOldAttr); st != 0 {
		t.Fatalf("mac2 create secret.mov: %v", st)
	}
	if st := mb.Create(userCtx, 4, "secret.tmp", 0o644, 0, 0, &bStageIno, &bStageAttr); st != 0 {
		t.Fatalf("mac2 create secret.tmp: %v", st)
	}
	if st := mb.Rename(userCtx, 4, "secret.tmp", 4, "secret.mov", 0, nil, nil); st != 0 {
		t.Fatalf("mac2 replace secret.mov: %v", st)
	}
	if st := mb.GetAttr(userCtx, bOldIno, &bOldAttr); st != 0 || !bOldAttr.Parent.IsTrash() {
		t.Fatalf("mac2 displaced file not in trash: st=%v parent=%d", st, bOldAttr.Parent)
	}
	bTrashLeaf := fmt.Sprintf("4-%d-secret.mov", bOldIno)
	if st := ra.JMRescueTrash(userCtx, bOldAttr.Parent, bTrashLeaf, bOldIno, 4, "stolen.mov", nil); st != syscall.EROFS {
		t.Fatalf("mac1 rescue into B: got %v, want EROFS", st)
	}
	if db.HExists(ctx, "d4", "stolen.mov").Val() {
		t.Fatal("refused rescue created entry in project B")
	}
	if !db.HExists(ctx, "d"+inoStr(uint64(bOldAttr.Parent)), bTrashLeaf).Val() {
		t.Fatal("refused rescue removed project B's trash entry")
	}
	// mac1 trying to rescue B's trashed file into A fails prefix validation (EINVAL)
	// before touching Redis.
	if st := ra.JMRescueTrash(userCtx, bOldAttr.Parent, bTrashLeaf, bOldIno, 3, "exfil.mov", nil); st != syscall.EINVAL {
		t.Fatalf("cross-parent rescue: got %v, want EINVAL", st)
	}
	if db.HExists(ctx, "d3", "exfil.mov").Val() {
		t.Fatal("cross-parent rescue created entry in project A")
	}
	projectBIntact(t, db)
}

func TestJMRescueTrashControlMessageThroughProxy(t *testing.T) {
	r, db := cleanupScopeRig(t, 1)
	ctx := context.Background()
	ma := scopeClient(t, r, "mac1", nil)
	format := ma.GetFormat()
	chunkConf := chunk.Config{
		BlockSize: 4 << 20, Compress: "none", MaxUpload: 2, BufferSize: 30 << 20,
		CacheDir: "memory", CacheSize: 10 << 20, MaxRetries: 1,
	}
	blob, err := object.CreateStorage("mem", "", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewRegistry()
	store := chunk.NewCachedStore(blob, chunkConf, registry)
	conf := &vfs.Config{Meta: meta.DefaultConf(), Format: format, Version: "save27", Chunk: &chunkConf, FuseOpts: &vfs.FuseOptions{}}
	v := vfs.NewVFS(conf, ma, store, prometheus.WrapRegistererWithPrefix("juicefs_", registry), registry)

	userCtx := meta.NewContext(100, 501, []uint32{20})
	var oldIno, stageIno meta.Ino
	var oldAttr, stageAttr meta.Attr
	if st := ma.Create(userCtx, 3, "doc.prproj", 0o644, 0, 0, &oldIno, &oldAttr); st != 0 {
		t.Fatal(st)
	}
	if st := ma.Create(userCtx, 3, "doc.tmp", 0o644, 0, 0, &stageIno, &stageAttr); st != 0 {
		t.Fatal(st)
	}
	if st := ma.Rename(userCtx, 3, "doc.tmp", 3, "doc.prproj", 0, nil, nil); st != 0 {
		t.Fatal(st)
	}
	if st := ma.GetAttr(userCtx, oldIno, &oldAttr); st != 0 || !oldAttr.Parent.IsTrash() {
		t.Fatalf("not in trash: st=%v parent=%d", st, oldAttr.Parent)
	}

	trashLeaf := fmt.Sprintf("3-%d-doc.prproj", oldIno)
	conflictLeaf := "doc (conflict teammate 2026-10-06 140309).prproj"
	body := make([]byte, 0, 1+8+8+8+1+len(trashLeaf)+1+len(conflictLeaf))
	body = append(body, 1)
	body = binary.BigEndian.AppendUint64(body, uint64(oldAttr.Parent))
	body = binary.BigEndian.AppendUint64(body, uint64(oldIno))
	body = binary.BigEndian.AppendUint64(body, 3)
	body = append(body, byte(len(trashLeaf)))
	body = append(body, trashLeaf...)
	body = append(body, byte(len(conflictLeaf)))
	body = append(body, conflictLeaf...)

	vctx := vfs.NewLogContext(userCtx)
	ce, st := v.Lookup(vctx, meta.RootInode, ".control")
	if st != 0 {
		t.Fatalf("lookup .control: %v", st)
	}
	_, fh, st := v.Open(vctx, ce.Inode, uint32(syscall.O_RDWR))
	if st != 0 {
		t.Fatalf("open .control: %v", st)
	}
	defer v.Release(vctx, ce.Inode, fh)

	msg := binary.BigEndian.AppendUint32(nil, meta.JMRescueTrash)
	msg = binary.BigEndian.AppendUint32(msg, uint32(len(body)))
	msg = append(msg, body...)
	if st := v.Write(vctx, ce.Inode, msg, 0, fh); st != 0 {
		t.Fatalf("write control: %v", st)
	}
	reply := make([]byte, 2)
	got := 0
	deadline := time.Now().Add(10 * time.Second)
	for got < len(reply) {
		n, st := v.Read(vctx, ce.Inode, reply[got:], uint64(len(msg)+got), fh)
		if st != 0 {
			t.Fatalf("read reply: %v", st)
		}
		got += n
		if n == 0 {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for JMRescueTrash reply")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if reply[0] != 0xA7 || reply[1] != 0 {
		t.Fatalf("reply = %x, want a700", reply)
	}
	noRefusals(t, r, "mac1", "JMRescueTrash control message")
	if got := db.HGet(ctx, "d3", conflictLeaf).Val(); got != mkEntry(typeFile, uint64(oldIno)) {
		t.Fatalf("d3 missing rescued file: %q", got)
	}
	projectBIntact(t, db)
}
