package nfs

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

type ctimeMockFileInfo struct {
	mockFileInfo
	mtime time.Time
	ctime time.Time
	sys   any
}

func (m *ctimeMockFileInfo) ModTime() time.Time    { return m.mtime }
func (m *ctimeMockFileInfo) ChangeTime() time.Time { return m.ctime }
func (m *ctimeMockFileInfo) Sys() any              { return m.sys }

func TestToFileAttributeUsesTrueCtimeAndPreSerializesIt(t *testing.T) {
	oldMtime := time.Date(2020, 1, 1, 0, 0, 0, 123456789, time.UTC)
	freshCtime := time.Date(2026, 12, 29, 12, 34, 56, 987654321, time.UTC)

	fi := &ctimeMockFileInfo{
		mockFileInfo: mockFileInfo{name: "._clip.mov"},
		mtime:        oldMtime,
		ctime:        freshCtime,
		sys:          &syscall.Stat_t{Ino: 77, Uid: 501, Gid: 20, Nlink: 1},
	}

	attr := ToFileAttribute(fi, "/dir/._clip.mov")
	if want := ToNFSTime(oldMtime); attr.Mtime != want {
		t.Fatalf("Mtime = %+v, want %+v", attr.Mtime, want)
	}
	if want := ToNFSTime(freshCtime); attr.Ctime != want {
		t.Fatalf("Ctime = %+v, want %+v", attr.Ctime, want)
	}

	body := PreSerializeGetAttrBody(attr)
	gotMtimeSec := binary.BigEndian.Uint32(body[72:76])
	gotMtimeNsec := binary.BigEndian.Uint32(body[76:80])
	gotCtimeSec := binary.BigEndian.Uint32(body[80:84])
	gotCtimeNsec := binary.BigEndian.Uint32(body[84:88])
	if gotMtimeSec != attr.Mtime.Seconds || gotMtimeNsec != attr.Mtime.Nseconds {
		t.Fatalf("pre-serialized mtime = %d.%09d, want %d.%09d", gotMtimeSec, gotMtimeNsec, attr.Mtime.Seconds, attr.Mtime.Nseconds)
	}
	if gotCtimeSec != attr.Ctime.Seconds || gotCtimeNsec != attr.Ctime.Nseconds {
		t.Fatalf("pre-serialized ctime = %d.%09d, want %d.%09d", gotCtimeSec, gotCtimeNsec, attr.Ctime.Seconds, attr.Ctime.Nseconds)
	}
}

func TestToFileAttributeReadsOSCtimeWhenMtimeBackdated(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "._vintage.mov")
	if err := os.WriteFile(p, []byte("appledouble"), 0o644); err != nil {
		t.Fatal(err)
	}
	oldMtime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	beforeChtimes := time.Now().Add(-2 * time.Second)
	if err := os.Chtimes(p, oldMtime, oldMtime); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}

	attr := ToFileAttribute(fi, p)
	if attr.Mtime.Seconds != uint32(oldMtime.Unix()) {
		t.Fatalf("Mtime.Seconds = %d, want %d", attr.Mtime.Seconds, oldMtime.Unix())
	}
	gotCtime := time.Unix(int64(attr.Ctime.Seconds), int64(attr.Ctime.Nseconds))
	if gotCtime.Before(beforeChtimes) {
		t.Fatalf("Ctime = %v, expected fresh >= %v (not backdated mtime %v)", gotCtime, beforeChtimes, oldMtime)
	}
}

func TestToFileAttributeFallsBackToMtimeWhenCtimeZero(t *testing.T) {
	oldMtime := time.Date(2020, 6, 15, 10, 20, 30, 0, time.UTC)
	fi := &ctimeMockFileInfo{
		mockFileInfo: mockFileInfo{name: "._legacy"},
		mtime:        oldMtime,
		ctime:        time.Time{},
		sys:          &syscall.Stat_t{Ino: 88, Uid: 501, Gid: 20, Nlink: 1},
	}

	attr := ToFileAttribute(fi, "/._legacy")
	if attr.Ctime != attr.Mtime {
		t.Fatalf("zero ctime fallback: Ctime = %+v, want Mtime %+v", attr.Ctime, attr.Mtime)
	}
}

func TestToFileAttributeEpochZeroCtimeFallsBackToMtime(t *testing.T) {
	oldMtime := time.Date(2020, 6, 15, 10, 20, 30, 0, time.UTC)
	fi := &ctimeMockFileInfo{
		mockFileInfo: mockFileInfo{name: "._epoch0"},
		mtime:        oldMtime,
		ctime:        time.Unix(0, 0),
		sys:          &syscall.Stat_t{Ino: 89, Uid: 501, Gid: 20, Nlink: 1},
	}

	attr := ToFileAttribute(fi, "/._epoch0")
	if attr.Ctime != attr.Mtime {
		t.Fatalf("epoch-0 ctime leaked 1970: Ctime = %+v, want Mtime %+v", attr.Ctime, attr.Mtime)
	}
}

func TestHeardWCCPreservesDistinctCtime(t *testing.T) {
	oldMtime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	freshCtime := time.Date(2026, 12, 29, 12, 0, 0, 500, time.UTC)

	wcc := (Heard{Size: 128, Date: oldMtime, Ctime: freshCtime}).wcc()
	if wcc == nil {
		t.Fatal("expected non-nil wcc")
	}
	if want := ToNFSTime(oldMtime); wcc.Mtime != want {
		t.Fatalf("wcc.Mtime = %+v, want %+v", wcc.Mtime, want)
	}
	if want := ToNFSTime(freshCtime); wcc.Ctime != want {
		t.Fatalf("wcc.Ctime = %+v, want %+v", wcc.Ctime, want)
	}

	fallback := (Heard{Size: 128, Date: oldMtime}).wcc()
	if fallback.Ctime != fallback.Mtime {
		t.Fatalf("zero-ctime Heard fallback: Ctime = %+v, want Mtime %+v", fallback.Ctime, fallback.Mtime)
	}
}
