package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path"
	"slices"
	"sync"
	"testing"
	"time"

	billy "github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// folderFS is one folder at path; onRead runs inside each read of it.
type folderFS struct {
	mockFS
	names  []string
	onRead func(names []string)
	read   func() []string // instead of names
	reads  int
}

func (f *folderFS) Join(e ...string) string { return path.Join(e...) }
func (f *folderFS) Lstat(name string) (os.FileInfo, error) {
	return &mockFileInfo{name: name, dir: true}, nil
}
func (f *folderFS) ReadDir(string) ([]os.FileInfo, error) {
	var names []string
	if f.read != nil {
		names = f.read()
	} else {
		f.reads++
		names = slices.Clone(f.names)
	}
	if f.onRead != nil {
		f.onRead(names)
	}
	infos := []os.FileInfo{}
	for _, n := range names {
		infos = append(infos, &mockFileInfo{name: n})
	}
	return infos, nil
}

type folderHandler struct {
	mockHandler
	path  string
	lists *DirLists
}

func (h *folderHandler) FromHandle([]byte) (billy.Filesystem, []string, error) {
	return h.fs, []string{h.path}, nil
}
func (h *folderHandler) HandleLimit() int    { return 10000 }
func (h *folderHandler) DirLists() *DirLists { return h.lists }
func (h *folderHandler) VerifierFor(p string, c []os.FileInfo) uint64 {
	return hashPathAndContents(p, c)
}

func newFolder(names ...string) (*folderFS, *folderHandler) {
	fs := &folderFS{names: names}
	return fs, &folderHandler{mockHandler: mockHandler{fs: fs}, path: "d", lists: &DirLists{}}
}

func files(n int) (names []string) {
	for i := range n {
		names = append(names, fmt.Sprintf("f%05d.mov", i))
	}
	return names
}

// readPage is one READDIR; it returns the names and the cookie of the last one.
func readPage(t *testing.T, h Handler, cookie uint64, count uint32) (names []string, last uint64, eof bool, err error) {
	t.Helper()
	var args bytes.Buffer
	if err := xdr.Write(&args, readDirArgs{Handle: []byte{1}, Cookie: cookie, CookieVerif: 7, Count: count}); err != nil {
		t.Fatal(err)
	}
	w := newTestResponse(args.Bytes())
	if err := onReadDir(context.Background(), w, h); err != nil {
		return nil, cookie, false, err
	}
	b := replyBodyAfterRPCHeader(t, w.writer.Bytes())[4:]
	if len(b) > int(count) {
		t.Fatalf("a reply of %d bytes, the client asked for %d", len(b), count)
	}
	u32 := func() uint32 { v := binary.BigEndian.Uint32(b); b = b[4:]; return v }
	if u32() == 1 {
		b = b[84:]
	}
	b = b[8:]
	last = cookie
	for u32() == 1 {
		b = b[8:]
		n := u32()
		names = append(names, string(b[:n]))
		b = b[(n+3)&^3:]
		last = binary.BigEndian.Uint64(b)
		b = b[8:]
	}
	return names, last, u32() == 1, nil
}

// readRest reads on from cookie to the end.
func readRest(t *testing.T, h Handler, cookie uint64) (names []string, err error) {
	t.Helper()
	for i := 0; ; i++ {
		page, last, eof, err := readPage(t, h, cookie, 1024)
		if err != nil {
			return names, err
		}
		names = append(names, page...)
		if eof {
			return names, nil
		}
		if i > 10000 || last == cookie {
			t.Fatal("the list does not end")
		}
		cookie = last
	}
}

func wantNames(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("got %d names %v\nwant %d names %v", len(got), got, len(want), want)
	}
}

// A list can go on after each single name, also after "." and "..".
func TestAListGoesOnAfterEachName(t *testing.T) {
	all := append([]string{".", ".."}, files(60)...)
	_, h := newFolder(files(60)...)
	if _, err := readRest(t, h, 0); err != nil {
		t.Fatal(err)
	}
	for i, name := range all[:len(all)-1] {
		cookie := nameCookie(name)
		if i < 2 {
			cookie = []uint64{dotCookie, dotdotCookie}[i]
		}
		got, err := readRest(t, h, cookie)
		if err != nil {
			t.Fatal(err)
		}
		wantNames(t, got, all[i+1:])
	}
}

// After a restart of the server, with the mount kept, a list goes on: the cookie
// of a file that is there needs no memory. When that file has gone too, the
// server does not know the place. It must say so, and not end the list.
func TestAListGoesOnAfterARestart(t *testing.T) {
	fs, h := newFolder(files(100)...)
	first, cookie, _, err := readPage(t, h, 0, 1024)
	if err != nil {
		t.Fatal(err)
	}
	last := len(first) - 3 // place of the last name in fs.names

	h.lists = &DirLists{}
	fs.names = slices.Delete(files(100), 0, 5) // others went away meanwhile
	rest, err := readRest(t, h, cookie)
	if err != nil {
		t.Fatal(err)
	}
	wantNames(t, rest, files(100)[last+1:])

	h.lists = &DirLists{}
	fs.names = slices.Delete(files(100), last, last+1)
	_, _, _, err = readPage(t, h, cookie, 1024)
	var status *NFSStatusError
	if !errors.As(err, &status) || status.NFSStatus != NFSStatusIO {
		t.Fatalf("a cookie that nobody knows: %v, want an I/O error", err)
	}

	// In a folder that is empty now, no file can be missed: rm -r goes on.
	h.lists, fs.names = &DirLists{}, nil
	if names, _, eof, err := readPage(t, h, cookie, 1024); err != nil || len(names) != 0 || !eof {
		t.Fatalf("the rest of an empty folder: %v, %v, %v", names, eof, err)
	}
}

// rm -r: the program deletes what it has listed and reads on, while another
// program lists the folder and the kept list grows old.
func TestAListGoesOnWhileItsFilesAreDeleted(t *testing.T) {
	const n = 20000
	for _, when := range []string{"alone", "others list", "others list and the list was dropped"} {
		t.Run(when, func(t *testing.T) {
			fs, h := newFolder(files(n)...)
			cookie, page, eof := uint64(0), []string(nil), false
			for i := 0; !eof; i++ {
				var err error
				if page, cookie, eof, err = readPage(t, h, cookie, 32768); err != nil {
					t.Fatalf("%d of %d files are still there: %v", len(fs.names), n, err)
				}
				fs.names = slices.DeleteFunc(fs.names, func(name string) bool { return slices.Contains(page, name) })
				if when != "alone" && i%3 == 0 {
					if _, _, _, err := readPage(t, h, 0, 1024); err != nil {
						t.Fatal(err)
					}
				}
				if when == "others list and the list was dropped" {
					h.lists.Sweep(-1)
				}
			}
			if len(fs.names) != 0 {
				t.Fatalf("%d of %d files are still there", len(fs.names), n)
			}
		})
	}
}

// Two programs start a list at the same time. The one that began first ends its
// read last. Its older list must not take the place of the newer one: a file
// made in between was there before the second program began.
func TestAnOlderReadDoesNotReplaceANewerList(t *testing.T) {
	fs, h := newFolder(files(60)...)
	var second uint64
	fs.onRead = func([]string) {
		fs.onRead = nil
		fs.names = append(fs.names, "made-between")
		_, cookie, _, err := readPage(t, h, 0, 1024)
		if err != nil {
			t.Error(err)
		}
		second = cookie
	}
	if _, _, _, err := readPage(t, h, 0, 1024); err != nil {
		t.Fatal(err)
	}
	rest, err := readRest(t, h, second)
	if err != nil || !slices.Contains(rest, "made-between") {
		t.Fatalf("the second list misses a file that was there before it began: %v, %v", rest, err)
	}
}

// The same race, seen from the first program: the last name that its page shows
// went away before the second program began. It goes on after that name.
func TestAnOlderReadGoesOnAfterANameThatWent(t *testing.T) {
	fs, h := newFolder(files(60)...)
	page, _, _, err := readPage(t, h, 0, 1024)
	if err != nil {
		t.Fatal(err)
	}
	h.lists = &DirLists{}
	last := len(page) - 3 // place of the last name in fs.names
	fs.onRead = func([]string) {
		fs.onRead = nil
		fs.names = slices.Delete(files(60), last, last+1)
		if _, _, _, err := readPage(t, h, 0, 1024); err != nil {
			t.Error(err)
		}
	}
	_, cookie, _, err := readPage(t, h, 0, 1024)
	if err != nil {
		t.Fatal(err)
	}
	rest, err := readRest(t, h, cookie)
	if err != nil {
		t.Fatal(err)
	}
	wantNames(t, rest, files(60)[last+1:])
}

// The name after which a program goes on went away, and came back while the folder was read
// for it. Another program's list, begun later, has the name; its own does not.
func TestAReadGoesOnAfterANameThatCameBack(t *testing.T) {
	for _, swept := range []bool{false, true} { // what the other list keeps: its entries, or the names alone
		fs, h := newFolder(files(60)...)
		page, cookie, _, err := readPage(t, h, 0, 1024)
		if err != nil {
			t.Fatal(err)
		}
		last := len(page) - 3 // place of the last name in fs.names
		h.lists.Sweep(-1)     // nobody listed the folder for a while, so it is read again
		fs.names = slices.Delete(files(60), last, last+1)
		fs.onRead = func([]string) {
			fs.onRead = nil
			fs.names = files(60)
			if _, _, _, err := readPage(t, h, 0, 1024); err != nil {
				t.Error(err)
			}
			if swept {
				h.lists.Sweep(-1)
			}
		}
		rest, err := readRest(t, h, cookie)
		if err != nil {
			t.Fatal(err)
		}
		wantNames(t, rest, files(60)[last+1:])
	}
}

// A list that starts shows the folder of now, whatever verifier it brings.
func TestANewListReadsTheFolder(t *testing.T) {
	fs, h := newFolder(files(60)...)
	if _, err := readRest(t, h, 0); err != nil {
		t.Fatal(err)
	}
	if fs.reads != 1 {
		t.Fatalf("one list read the folder %d times", fs.reads)
	}
	fs.names = append(fs.names, "new")
	names, err := readRest(t, h, 0)
	if err != nil || !slices.Contains(names, "new") {
		t.Fatalf("the new file is not in a new list: %v", err)
	}
}

// Hashing all names of a large folder costs more than a page. A list from start
// to end does not need it, and the other lists need it once.
func TestAListHashesTheFolderOnceAtMost(t *testing.T) {
	_, h := newFolder(files(200)...)
	if _, err := readRest(t, h, 0); err != nil {
		t.Fatal(err)
	}
	l := h.lists.folder([]byte{1}).listed
	if l.cookies != nil {
		t.Fatal("a list from start to end hashed the folder")
	}
	if _, err := readRest(t, h, nameCookie("f00001.mov")); err != nil {
		t.Fatal(err)
	}
	if len(l.cookies) != 200 {
		t.Fatalf("%d cookies are kept", len(l.cookies))
	}
	first := &l.cookies[0]
	if _, err := readRest(t, h, nameCookie("f00002.mov")); err != nil {
		t.Fatal(err)
	}
	if &l.cookies[0] != first {
		t.Fatal("the folder was hashed again")
	}
}

// The folder was renamed in the middle of a list. The kept entries carry the old
// path, so they are read again.
func TestAListGoesOnInARenamedFolder(t *testing.T) {
	fs, h := newFolder(files(60)...)
	first, cookie, _, err := readPage(t, h, 0, 1024)
	if err != nil {
		t.Fatal(err)
	}
	h.path = "e"
	fs.names = append(files(60)[:len(first)-3], files(60)[len(first)-2:]...) // the last name went too
	rest, err := readRest(t, h, cookie)
	if err != nil {
		t.Fatal(err)
	}
	wantNames(t, rest, files(60)[len(first)-2:])
	if fs.reads != 2 {
		t.Fatalf("the folder was read %d times, want 2", fs.reads)
	}
}

// Programs list, make and delete at the same time, and the sweep runs too.
func TestFolderListsWithManyPrograms(t *testing.T) {
	setLimit(t, &dirListMaxGone, 2000)
	stay := files(100)
	fs, h := newFolder()
	var mu sync.Mutex
	there := map[string]bool{}
	fs.read = func() []string {
		mu.Lock()
		defer mu.Unlock()
		names := slices.Clone(stay)
		for n := range there {
			names = append(names, n)
		}
		return names
	}
	stop := make(chan struct{})
	var others, listers sync.WaitGroup
	others.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			name := fmt.Sprintf("f%05d.mov-tmp", i*7%100)
			mu.Lock()
			if there[name] {
				delete(there, name)
			} else {
				there[name] = true
			}
			mu.Unlock()
			if i%100 == 0 {
				h.lists.Sweep(-1)
			}
		}
	})
	for range 4 {
		listers.Go(func() {
			for range 200 {
				got, err := readRest(t, h, 0)
				if err != nil {
					t.Error(err)
					return
				}
				got = slices.DeleteFunc(got, func(n string) bool { return !slices.Contains(stay, n) })
				if !slices.Equal(got, stay) {
					t.Errorf("a list has %d of the %d files that stay", len(got), len(stay))
					return
				}
			}
		})
	}
	listers.Wait()
	close(stop)
	others.Wait()
}

func setLimit[T any](t *testing.T, v *T, to T) {
	old := *v
	*v = to
	t.Cleanup(func() { *v = old })
}

// The memory has a limit, and the folder in use is the last to go.
func TestFolderListsForgetTheOldestFolder(t *testing.T) {
	setLimit(t, &dirListsMaxNames, 1000)
	d := &DirLists{}
	entries := func(n int) (e []os.FileInfo) {
		for _, name := range files(n) {
			e = append(e, &mockFileInfo{name: name})
		}
		return e
	}
	add := func(folder string, n int) {
		d.add([]byte(folder), folder, &listed{entries: entries(n)}, uint64(n), d.begin())
	}
	known := func(folder string) bool { e, _ := d.newest([]byte(folder), folder); return e != nil }
	add("a", 300)
	add("b", 300)
	add("c", 300)
	if !known("a") { // and a is used now
		t.Fatal("forgotten below the limit")
	}
	add("d", 300)
	if known("b") || !known("a") || !known("c") || !known("d") {
		t.Fatal("the folder that was used least recently must go, and only that one")
	}
	add("huge", 5000)
	if !known("huge") || len(d.folders) != 1 {
		t.Fatalf("a folder above the limit is kept alone; %d folders", len(d.folders))
	}
	for i := range 2000 {
		add(fmt.Sprint("empty", i), 0)
	}
	if n := len(d.folders); n > 1000/dirListWeight || n != d.byUse.Len() {
		t.Fatalf("%d folders are kept, %d in the order", n, d.byUse.Len())
	}
	sum := 0
	for e := d.byUse.Front(); e != nil; e = e.Next() {
		sum += e.Value.(*dirList).weight
	}
	if sum != d.names {
		t.Fatalf("counted %d names, there are %d", d.names, sum)
	}
}

// Names that went away are kept up to a limit, the newest ones for certain.
func TestFolderListsLimitTheNamesThatWent(t *testing.T) {
	setLimit(t, &dirListMaxGone, 100)
	fs, h := newFolder(files(60)...)
	for i := range 1000 {
		fs.names = append(files(60), fmt.Sprintf("tmp-%04d", i))
		if _, _, _, err := readPage(t, h, 0, 1024); err != nil {
			t.Fatal(err)
		}
	}
	l := h.lists.folder([]byte{1})
	if n := len(l.gone) + len(l.goneBefore); n < 100 || n > 200 {
		t.Fatalf("%d names that went are kept", n)
	}
	for i := 899; i < 999; i++ {
		if _, ok := h.lists.after([]byte{1}, l.listed, nameCookie(fmt.Sprintf("tmp-%04d", i))); !ok {
			t.Fatalf("tmp-%04d is forgotten, and only %d went after it", i, 998-i)
		}
	}
}

// Attributes go after the short time, names after a day.
func TestFolderListsAreSwept(t *testing.T) {
	_, h := newFolder(files(60)...)
	if _, err := readRest(t, h, 0); err != nil {
		t.Fatal(err)
	}
	l := h.lists.folder([]byte{1})
	h.lists.Sweep(time.Minute)
	if l.listed == nil {
		t.Fatal("a list in use was dropped")
	}
	l.used = time.Now().Add(-time.Hour)
	h.lists.Sweep(time.Minute)
	if l.listed != nil || l.length() != 60 {
		t.Fatalf("after an hour: dropped %v, %d names", l.listed == nil, l.length())
	}
	l.used = time.Now().Add(-25 * time.Hour)
	h.lists.Sweep(time.Minute)
	if len(h.lists.folders) != 0 || h.lists.byUse.Len() != 0 || h.lists.names != 0 {
		t.Fatal("a folder that nobody listed for a day is still kept")
	}
}

// macOS and Linux take 0 for the start of a list. macOS compares cookies whose
// upper half is empty by 32 bits only.
func TestCookiesOfNames(t *testing.T) {
	for _, name := range append(files(1000), "", "a") {
		if c := nameCookie(name); c>>62 != 1 || c == dotCookie || c == dotdotCookie {
			t.Fatalf("cookie of %q is %#x", name, c)
		}
	}
	// Cookies live on in clients over an update of the app.
	if got := nameCookie("clip.mov"); got != 0x59de972a0ce8514e {
		t.Fatalf("the cookie of clip.mov is %#x now: lists that are open during an update break", got)
	}
}
