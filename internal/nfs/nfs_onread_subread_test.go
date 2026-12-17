package nfs

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	billy "github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

type readCall struct {
	off int64
	len int
}

type subreadTrackingFile struct {
	trackFile
	body      []byte
	calls     []readCall
	firstWait time.Duration
}

func (f *subreadTrackingFile) ReadAt(p []byte, off int64) (int, error) {
	if len(f.calls) == 0 && f.firstWait > 0 {
		time.Sleep(f.firstWait)
	}
	f.calls = append(f.calls, readCall{off: off, len: len(p)})
	if off >= int64(len(f.body)) {
		return 0, nil
	}
	n := copy(p, f.body[off:])
	return n, nil
}

type subreadSizedFile struct {
	*subreadTrackingFile
	sizeFn func(offset int64) int
}

func (f *subreadSizedFile) SubreadSize(offset int64) int {
	return f.sizeFn(offset)
}

func forceNetClass(t *testing.T, c netprofile.LinkClass) {
	t.Helper()
	p := netprofile.Default()
	prev, hadPrev := p.ForcedClass()
	t.Cleanup(func() {
		if hadPrev {
			cPrev := prev
			p.ForceClass(&cPrev)
		} else {
			p.ForceClass(nil)
		}
	})
	cc := c
	p.ForceClass(&cc)
}

type subreadTestFS struct {
	*eofTestFS
}

func (f *subreadTestFS) Lstat(string) (os.FileInfo, error) {
	return &mockFileInfo{name: "f.bin", size: f.size}, nil
}

func execOnRead(t *testing.T, file billy.File, fileSize int64, off uint64, count uint32) nfsReadResponse {
	t.Helper()
	fs := &subreadTestFS{eofTestFS: &eofTestFS{file: file, size: fileSize}}
	var args bytes.Buffer
	if err := xdr.Write(&args, nfsReadArgs{Handle: []byte{1}, Offset: off, Count: count}); err != nil {
		t.Fatal(err)
	}
	w := newTestResponse(args.Bytes())
	if err := onRead(context.Background(), w, &mockHandler{fs: fs}); err != nil {
		t.Fatalf("onRead failed: %v", err)
	}
	r := bytes.NewReader(replyBodyAfterRPCHeader(t, w.writer.Bytes()))
	if status := readU32(t, r); status != 0 {
		t.Fatalf("status=%d, want 0", status)
	}
	if readU32(t, r) == 1 {
		skipN(t, r, 84)
	}
	var got nfsReadResponse
	if err := xdr.Read(r, &got); err != nil {
		t.Fatal(err)
	}
	if r.Len() != 0 {
		t.Fatalf("trailing reply bytes=%d", r.Len())
	}
	return got
}

func TestEffectiveSubreadSize(t *testing.T) {
	const (
		kib256 = 256 * 1024
		mib1   = 1 << 20
	)
	plain := &subreadTrackingFile{}

	for _, tc := range []struct {
		name   string
		fh     interface{}
		offset int64
		class  netprofile.LinkClass
		want   int
	}{
		{"fast", plain, 0, netprofile.ClassFast, mib1},
		{"medium", plain, 0, netprofile.ClassMedium, mib1},
		{"slow", plain, 0, netprofile.ClassSlow, kib256},
		{"metered", plain, 0, netprofile.ClassMetered, kib256},
		{"unknown", plain, 0, netprofile.LinkClass(99), kib256},
		{"nil-fast", nil, 0, netprofile.ClassFast, mib1},
		{"nil-slow", nil, 0, netprofile.ClassSlow, kib256},
		{
			name:  "sizer-1mib-overrides-slow",
			fh:    &subreadSizedFile{plain, func(int64) int { return mib1 }},
			class: netprofile.ClassSlow,
			want:  mib1,
		},
		{
			name:  "sizer-1mib-overrides-metered",
			fh:    &subreadSizedFile{plain, func(int64) int { return mib1 }},
			class: netprofile.ClassMetered,
			want:  mib1,
		},
		{
			name:  "sizer-512kib-passthrough",
			fh:    &subreadSizedFile{plain, func(int64) int { return 512 * 1024 }},
			class: netprofile.ClassSlow,
			want:  512 * 1024,
		},
		{
			name:  "sizer-zero-falls-back-to-slow",
			fh:    &subreadSizedFile{plain, func(int64) int { return 0 }},
			class: netprofile.ClassSlow,
			want:  kib256,
		},
		{
			name:  "sizer-zero-falls-back-to-fast",
			fh:    &subreadSizedFile{plain, func(int64) int { return 0 }},
			class: netprofile.ClassFast,
			want:  mib1,
		},
		{
			name:  "sizer-negative-falls-back-to-medium",
			fh:    &subreadSizedFile{plain, func(int64) int { return -1 }},
			class: netprofile.ClassMedium,
			want:  mib1,
		},
		{
			name:  "sizer-negative-falls-back-to-metered",
			fh:    &subreadSizedFile{plain, func(int64) int { return -4096 }},
			class: netprofile.ClassMetered,
			want:  kib256,
		},
		{
			name:  "sizer-below-floor-clamps-up",
			fh:    &subreadSizedFile{plain, func(int64) int { return 64 * 1024 }},
			class: netprofile.ClassFast,
			want:  kib256,
		},
		{
			name:  "sizer-above-ceiling-clamps-down",
			fh:    &subreadSizedFile{plain, func(int64) int { return 4 << 20 }},
			class: netprofile.ClassSlow,
			want:  mib1,
		},
		{
			name: "sizer-per-offset-warm-then-cold",
			fh: &subreadSizedFile{plain, func(off int64) int {
				if off == 0 {
					return mib1
				}
				return 0
			}},
			offset: mib1,
			class:  netprofile.ClassSlow,
			want:   kib256,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := effectiveSubreadSize(tc.fh, tc.offset, tc.class); got != tc.want {
				t.Fatalf("effectiveSubreadSize=%d, want %d", got, tc.want)
			}
		})
	}
}

func makePatternBody(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + 7)
	}
	return b
}

func TestOnReadAdaptiveSubreadSize(t *testing.T) {
	const (
		kib256 = 256 * 1024
		mib1   = 1 << 20
	)
	body := makePatternBody(2 << 20)

	for _, tc := range []struct {
		name      string
		class     netprofile.LinkClass
		sizer     func(offset int64) int
		wantSizes []int
	}{
		{"fast", netprofile.ClassFast, nil, []int{mib1}},
		{"medium", netprofile.ClassMedium, nil, []int{mib1}},
		{"slow", netprofile.ClassSlow, nil, []int{kib256, kib256, kib256, kib256}},
		{"metered", netprofile.ClassMetered, nil, []int{kib256, kib256, kib256, kib256}},
		{"unknown", netprofile.LinkClass(99), nil, []int{kib256, kib256, kib256, kib256}},
		{"slow-with-1mib-sizer", netprofile.ClassSlow, func(int64) int { return mib1 }, []int{mib1}},
		{"metered-with-1mib-sizer", netprofile.ClassMetered, func(int64) int { return mib1 }, []int{mib1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forceNetClass(t, tc.class)
			track := &subreadTrackingFile{body: body}
			var file billy.File = track
			if tc.sizer != nil {
				file = &subreadSizedFile{track, tc.sizer}
			}
			got := execOnRead(t, file, int64(len(body)), 0, mib1)
			if got.Count != mib1 || got.EOF != 0 || !bytes.Equal(got.Data, body[:mib1]) {
				t.Fatalf("Count=%d EOF=%d dataMatch=%v", got.Count, got.EOF, bytes.Equal(got.Data, body[:mib1]))
			}
			if track.closeCalls != 1 {
				t.Fatalf("Close calls=%d, want 1", track.closeCalls)
			}
			if len(track.calls) != len(tc.wantSizes) {
				t.Fatalf("ReadAt calls=%v, want %d calls %v", track.calls, len(tc.wantSizes), tc.wantSizes)
			}
			var off int64
			for i, wantLen := range tc.wantSizes {
				if track.calls[i].off != off || track.calls[i].len != wantLen {
					t.Fatalf("call[%d]=%+v, want {off:%d len:%d}", i, track.calls[i], off, wantLen)
				}
				off += int64(wantLen)
			}
		})
	}
}

func TestOnReadAdaptivePerOffsetAndDeadline(t *testing.T) {
	const (
		kib256 = 256 * 1024
		mib1   = 1 << 20
		mib2   = 2 << 20
	)
	body := makePatternBody(3 << 20)

	t.Run("per-offset-adaptation-within-rpc-and-across-rpcs", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassSlow)
		sizer := func(off int64) int {
			if off == 0 {
				return mib1
			}
			return kib256
		}

		// Single 2 MiB RPC starting at offset 0: first subread is 1 MiB,
		// subsequent subreads adapt down to 256 KiB.
		track := &subreadTrackingFile{body: body}
		got := execOnRead(t, &subreadSizedFile{track, sizer}, int64(len(body)), 0, mib2)
		if got.Count != mib2 || got.EOF != 0 || !bytes.Equal(got.Data, body[:mib2]) {
			t.Fatalf("2MiB Count=%d EOF=%d dataMatch=%v", got.Count, got.EOF, bytes.Equal(got.Data, body[:mib2]))
		}
		want := []readCall{
			{0, mib1},
			{mib1, kib256},
			{mib1 + kib256, kib256},
			{mib1 + 2*kib256, kib256},
			{mib1 + 3*kib256, kib256},
		}
		if len(track.calls) != len(want) {
			t.Fatalf("calls=%+v, want %+v", track.calls, want)
		}
		for i := range want {
			if track.calls[i] != want[i] {
				t.Fatalf("call[%d]=%+v, want %+v", i, track.calls[i], want[i])
			}
		}

		// Separate 1 MiB RPC at offset 1 MiB uses 4 x 256 KiB subreads.
		track2 := &subreadTrackingFile{body: body}
		got2 := execOnRead(t, &subreadSizedFile{track2, sizer}, int64(len(body)), mib1, mib1)
		if got2.Count != mib1 || got2.EOF != 0 || !bytes.Equal(got2.Data, body[mib1:mib2]) {
			t.Fatalf("1MiB@1MiB Count=%d EOF=%d dataMatch=%v", got2.Count, got2.EOF, bytes.Equal(got2.Data, body[mib1:mib2]))
		}
		if len(track2.calls) != 4 {
			t.Fatalf("calls@1MiB=%+v, want 4 subreads", track2.calls)
		}
	})

	t.Run("subread-deadline-stops-cleanly-between-subreads", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassSlow)
		track := &subreadTrackingFile{
			body:      body,
			firstWait: subreadDeadline + 25*time.Millisecond,
		}
		got := execOnRead(t, track, int64(len(body)), 0, mib1)
		if got.Count != kib256 || got.EOF != 0 || !bytes.Equal(got.Data, body[:kib256]) {
			t.Fatalf("deadline READ Count=%d EOF=%d dataMatch=%v", got.Count, got.EOF, bytes.Equal(got.Data, body[:kib256]))
		}
		if len(track.calls) != 1 || track.closeCalls != 1 {
			t.Fatalf("calls=%d close=%d, want 1 and 1", len(track.calls), track.closeCalls)
		}
	})
}
