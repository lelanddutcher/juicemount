package nfs

import (
	"bytes"
	"context"
	"io"
	"math"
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
	custom    func(p []byte, off int64, callIdx int) (int, error)
}

func (f *subreadTrackingFile) ReadAt(p []byte, off int64) (int, error) {
	if len(f.calls) == 0 && f.firstWait > 0 {
		time.Sleep(f.firstWait)
	}
	idx := len(f.calls)
	f.calls = append(f.calls, readCall{off: off, len: len(p)})
	if f.custom != nil {
		return f.custom(p, off, idx)
	}
	if off < 0 || off >= int64(len(f.body)) {
		return 0, io.EOF
	}
	n := copy(p, f.body[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

type subreadSizedFile struct {
	*subreadTrackingFile
	sizeFn func(offset int64) int
}

func (f *subreadSizedFile) SubreadSize(offset int64) int {
	return f.sizeFn(offset)
}

type subreadTestFS struct {
	*eofTestFS
}

func (f *subreadTestFS) Lstat(string) (os.FileInfo, error) {
	return &mockFileInfo{name: "f.bin", size: f.size}, nil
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
		name         string
		fh           interface{}
		offset       int64
		class        netprofile.LinkClass
		adaptiveEnv  string
		want         int
		wantClassHit bool
	}{
		{"fast", plain, 0, netprofile.ClassFast, "", mib1, true},
		{"medium", plain, 0, netprofile.ClassMedium, "", kib256, true},
		{"slow", plain, 0, netprofile.ClassSlow, "", kib256, true},
		{"metered", plain, 0, netprofile.ClassMetered, "", kib256, true},
		{"negative-class", plain, 0, netprofile.LinkClass(-1), "", kib256, true},
		{"unknown-class", plain, 0, netprofile.LinkClass(99), "", kib256, true},
		{"nil-fast", nil, 0, netprofile.ClassFast, "", mib1, true},
		{"nil-medium", nil, 0, netprofile.ClassMedium, "", kib256, true},
		{"nil-slow", nil, 0, netprofile.ClassSlow, "", kib256, true},
		{
			name:         "sizer-1mib-overrides-slow-skips-classfn",
			fh:           &subreadSizedFile{plain, func(int64) int { return mib1 }},
			class:        netprofile.ClassSlow,
			want:         mib1,
			wantClassHit: false,
		},
		{
			name:         "sizer-1mib-overrides-metered-skips-classfn",
			fh:           &subreadSizedFile{plain, func(int64) int { return mib1 }},
			class:        netprofile.ClassMetered,
			want:         mib1,
			wantClassHit: false,
		},
		{
			name:         "sizer-512kib-passthrough",
			fh:           &subreadSizedFile{plain, func(int64) int { return 512 * 1024 }},
			class:        netprofile.ClassSlow,
			want:         512 * 1024,
			wantClassHit: false,
		},
		{
			name:         "sizer-zero-falls-back-to-slow",
			fh:           &subreadSizedFile{plain, func(int64) int { return 0 }},
			class:        netprofile.ClassSlow,
			want:         kib256,
			wantClassHit: true,
		},
		{
			name:         "sizer-zero-falls-back-to-fast",
			fh:           &subreadSizedFile{plain, func(int64) int { return 0 }},
			class:        netprofile.ClassFast,
			want:         mib1,
			wantClassHit: true,
		},
		{
			name:         "sizer-negative-falls-back-to-medium",
			fh:           &subreadSizedFile{plain, func(int64) int { return -1 }},
			class:        netprofile.ClassMedium,
			want:         kib256,
			wantClassHit: true,
		},
		{
			name:         "sizer-minint-falls-back-to-fast",
			fh:           &subreadSizedFile{plain, func(int64) int { return math.MinInt }},
			class:        netprofile.ClassFast,
			want:         mib1,
			wantClassHit: true,
		},
		{
			name:         "sizer-minint-falls-back-to-metered",
			fh:           &subreadSizedFile{plain, func(int64) int { return math.MinInt }},
			class:        netprofile.ClassMetered,
			want:         kib256,
			wantClassHit: true,
		},
		{
			name:         "sizer-below-floor-clamps-up",
			fh:           &subreadSizedFile{plain, func(int64) int { return 64 * 1024 }},
			class:        netprofile.ClassFast,
			want:         kib256,
			wantClassHit: false,
		},
		{
			name:         "sizer-above-ceiling-clamps-down",
			fh:           &subreadSizedFile{plain, func(int64) int { return 4 << 20 }},
			class:        netprofile.ClassSlow,
			want:         mib1,
			wantClassHit: false,
		},
		{
			name:         "sizer-maxint-clamps-down",
			fh:           &subreadSizedFile{plain, func(int64) int { return math.MaxInt }},
			class:        netprofile.ClassSlow,
			want:         mib1,
			wantClassHit: false,
		},
		{
			name: "sizer-per-offset-warm-then-cold",
			fh: &subreadSizedFile{plain, func(off int64) int {
				if off == 0 {
					return mib1
				}
				return 0
			}},
			offset:       mib1,
			class:        netprofile.ClassMedium,
			want:         kib256,
			wantClassHit: true,
		},
		{
			name: "killswitch-disables-fast-and-sizer",
			fh: &subreadSizedFile{plain, func(int64) int {
				t.Fatal("SubreadSize must not be called when JM_NFS_SUBREAD_ADAPTIVE=0")
				return mib1
			}},
			class:        netprofile.ClassFast,
			adaptiveEnv:  "0",
			want:         kib256,
			wantClassHit: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("JM_NFS_SUBREAD_ADAPTIVE", tc.adaptiveEnv)
			classCalls := 0
			got := effectiveSubreadSizeWithClass(tc.fh, tc.offset, func() netprofile.LinkClass {
				classCalls++
				return tc.class
			})
			if got != tc.want {
				t.Fatalf("effectiveSubreadSize=%d, want %d", got, tc.want)
			}
			wantCalls := 0
			if tc.wantClassHit {
				wantCalls = 1
			}
			if classCalls != wantCalls {
				t.Fatalf("classFn calls=%d, want %d", classCalls, wantCalls)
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
		name        string
		class       netprofile.LinkClass
		adaptiveEnv string
		sizer       func(offset int64) int
		wantSizes   []int
	}{
		{"fast", netprofile.ClassFast, "", nil, []int{mib1}},
		{"medium", netprofile.ClassMedium, "", nil, []int{kib256, kib256, kib256, kib256}},
		{"slow", netprofile.ClassSlow, "", nil, []int{kib256, kib256, kib256, kib256}},
		{"metered", netprofile.ClassMetered, "", nil, []int{kib256, kib256, kib256, kib256}},
		{"negative-class", netprofile.LinkClass(-1), "", nil, []int{kib256, kib256, kib256, kib256}},
		{"unknown-class", netprofile.LinkClass(99), "", nil, []int{kib256, kib256, kib256, kib256}},
		{"slow-with-1mib-sizer", netprofile.ClassSlow, "", func(int64) int { return mib1 }, []int{mib1}},
		{"metered-with-1mib-sizer", netprofile.ClassMetered, "", func(int64) int { return mib1 }, []int{mib1}},
		{"killswitch-fast-and-sizer", netprofile.ClassFast, "0", func(int64) int { return mib1 }, []int{kib256, kib256, kib256, kib256}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("JM_NFS_SUBREAD_ADAPTIVE", tc.adaptiveEnv)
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

func TestOnReadAdaptiveEdgeCases(t *testing.T) {
	t.Setenv("JM_NFS_SUBREAD_ADAPTIVE", "")
	const (
		kib256 = 256 * 1024
		mib1   = 1 << 20
		mib2   = 2 << 20
	)
	body := makePatternBody(3 << 20)

	t.Run("short-circuit-small-and-zero-reads-skip-sizer", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassFast)
		for _, count := range []uint32{0, 4096, kib256} {
			sizerCalls := 0
			track := &subreadTrackingFile{body: body}
			file := &subreadSizedFile{track, func(int64) int {
				sizerCalls++
				return mib1
			}}
			got := execOnRead(t, file, int64(len(body)), 0, count)
			if got.Count != count || got.EOF != 0 || !bytes.Equal(got.Data, body[:count]) {
				t.Fatalf("count=%d got.Count=%d EOF=%d dataMatch=%v", count, got.Count, got.EOF, bytes.Equal(got.Data, body[:count]))
			}
			if sizerCalls != 0 {
				t.Fatalf("count=%d invoked SubreadSize %d times, want 0", count, sizerCalls)
			}
		}
	})

	t.Run("fast-1mib-short-read-no-eof", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassFast)
		const shortLen = 512 * 1024
		track := &subreadTrackingFile{
			body: body,
			custom: func(p []byte, off int64, _ int) (int, error) {
				n := copy(p[:shortLen], body[off:])
				return n, nil
			},
		}
		got := execOnRead(t, track, int64(len(body)), 0, mib1)
		if got.Count != shortLen || got.EOF != 0 || !bytes.Equal(got.Data, body[:shortLen]) {
			t.Fatalf("short read Count=%d EOF=%d dataMatch=%v", got.Count, got.EOF, bytes.Equal(got.Data, body[:shortLen]))
		}
		if len(track.calls) != 1 || track.calls[0] != (readCall{0, mib1}) {
			t.Fatalf("calls=%+v, want [{0 %d}]", track.calls, mib1)
		}
	})

	t.Run("fast-1mib-mid-chunk-eof", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassFast)
		const eofLen = 512 * 1024
		track := &subreadTrackingFile{
			body: body[:eofLen],
			custom: func(p []byte, off int64, _ int) (int, error) {
				n := copy(p, body[off:eofLen])
				return n, io.EOF
			},
		}
		got := execOnRead(t, track, int64(len(body)), 0, mib1)
		if got.Count != eofLen || got.EOF != 1 || !bytes.Equal(got.Data, body[:eofLen]) {
			t.Fatalf("mid-chunk EOF Count=%d EOF=%d dataMatch=%v", got.Count, got.EOF, bytes.Equal(got.Data, body[:eofLen]))
		}
		if len(track.calls) != 1 || track.calls[0] != (readCall{0, mib1}) {
			t.Fatalf("calls=%+v, want [{0 %d}]", track.calls, mib1)
		}
	})

	t.Run("offset-near-maxint64-never-overflows", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassFast)
		const nearEnd = uint64(math.MaxInt64 - 1024)
		var sizerOffsets []int64
		track := &subreadTrackingFile{
			custom: func(p []byte, off int64, _ int) (int, error) {
				if off < 0 || off > math.MaxInt64-int64(len(p)) {
					t.Fatalf("ReadAt out-of-bounds span: off=%d len=%d", off, len(p))
				}
				for i := range p {
					p[i] = 'Z'
				}
				return len(p), nil
			},
		}
		file := &subreadSizedFile{track, func(off int64) int {
			sizerOffsets = append(sizerOffsets, off)
			return mib1
		}}
		got := execOnRead(t, file, math.MaxInt64, nearEnd, mib2)
		if got.Count != 1024 || got.EOF != 1 || !bytes.Equal(got.Data, bytes.Repeat([]byte{'Z'}, 1024)) {
			t.Fatalf("near-maxint64 Count=%d EOF=%d len=%d", got.Count, got.EOF, len(got.Data))
		}
		if len(sizerOffsets) != 0 {
			t.Fatalf("expected short-circuit below subreadSize near MaxInt64, got sizerOffsets=%v", sizerOffsets)
		}
		wantCalls := []readCall{{math.MaxInt64 - 1024, 1024}}
		if len(track.calls) != 1 || track.calls[0] != wantCalls[0] {
			t.Fatalf("calls=%+v, want %+v", track.calls, wantCalls)
		}
	})

	t.Run("offset-exact-maxint64-eof", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassFast)
		track := &subreadTrackingFile{
			custom: func(p []byte, off int64, _ int) (int, error) {
				t.Fatalf("unexpected ReadAt at off=%d len=%d", off, len(p))
				return 0, io.EOF
			},
		}
		got := execOnRead(t, track, math.MaxInt64, math.MaxInt64, mib1)
		if got.Count != 0 || got.EOF != 1 {
			t.Fatalf("exact MaxInt64 Count=%d EOF=%d", got.Count, got.EOF)
		}
		if len(track.calls) != 0 {
			t.Fatalf("calls=%+v, want 0 calls", track.calls)
		}
	})

	t.Run("offset-maxint64-minus-1", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassFast)
		for _, tc := range []struct {
			name    string
			retN    int
			wantEOF uint32
		}{
			{"reads-final-byte-sets-eof", 1, 1},
			{"zero-short-read-no-eof", 0, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				track := &subreadTrackingFile{
					custom: func(p []byte, off int64, _ int) (int, error) {
						if off < 0 || off > math.MaxInt64-int64(len(p)) {
							t.Fatalf("ReadAt out-of-bounds span: off=%d len=%d", off, len(p))
						}
						if off != math.MaxInt64-1 || len(p) != 1 {
							t.Fatalf("got off=%d len=%d, want off=%d len=1", off, len(p), math.MaxInt64-1)
						}
						if tc.retN == 1 {
							p[0] = 'X'
						}
						return tc.retN, nil
					},
				}
				got := execOnRead(t, track, math.MaxInt64, math.MaxInt64-1, mib1)
				if got.Count != uint32(tc.retN) || got.EOF != tc.wantEOF {
					t.Fatalf("Count=%d EOF=%d, want Count=%d EOF=%d", got.Count, got.EOF, tc.retN, tc.wantEOF)
				}
				if tc.retN == 1 && !bytes.Equal(got.Data, []byte{'X'}) {
					t.Fatalf("Data=%q, want X", got.Data)
				}
				if len(track.calls) != 1 || track.calls[0] != (readCall{math.MaxInt64 - 1, 1}) {
					t.Fatalf("calls=%+v", track.calls)
				}
			})
		}
	})

	t.Run("offset-near-maxint64-above-subread-clamps-span", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassFast)
		const span = 512 * 1024
		const nearEnd = uint64(math.MaxInt64 - span)
		var sizerOffsets []int64
		track := &subreadTrackingFile{
			custom: func(p []byte, off int64, _ int) (int, error) {
				if off < 0 || off > math.MaxInt64-int64(len(p)) {
					t.Fatalf("overflow: off=%d len=%d", off, len(p))
				}
				return len(p), nil
			},
		}
		file := &subreadSizedFile{track, func(off int64) int {
			sizerOffsets = append(sizerOffsets, off)
			if off < 0 {
				t.Fatalf("negative SubreadSize offset %d", off)
			}
			return mib1
		}}
		got := execOnRead(t, file, math.MaxInt64, nearEnd, mib2)
		if got.Count != span || got.EOF != 1 {
			t.Fatalf("Count=%d EOF=%d, want %d and 1", got.Count, got.EOF, span)
		}
		if len(sizerOffsets) != 1 || sizerOffsets[0] != math.MaxInt64-span {
			t.Fatalf("sizerOffsets=%v", sizerOffsets)
		}
		if len(track.calls) != 1 || track.calls[0] != (readCall{math.MaxInt64 - span, span}) {
			t.Fatalf("calls=%+v", track.calls)
		}
	})

	t.Run("per-offset-adaptation-within-rpc-and-across-rpcs", func(t *testing.T) {
		forceNetClass(t, netprofile.ClassSlow)
		sizer := func(off int64) int {
			if off == 0 {
				return mib1
			}
			return kib256
		}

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
