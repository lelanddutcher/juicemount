// Command save-dates saves files through one client and watches the dates that
// it and a second client of the same volume give for them. One save must have
// one date, to the nanosecond. See README.md.
//
//	save-dates run    save, watch, rename, let the other client save
//	save-dates late   save and leave the uploads waiting
//	save-dates check  compare the dates with the ones that run and late saw
//	save-dates time   time per WRITE
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

const tryLater = 10008

type client struct{ v *nfsc.Target }

func dial(addr, export string) *client {
	c, err := rpc.DialTCP("tcp", addr, false)
	for n := 0; err != nil && n < 50; n++ { // the library picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", addr, false)
	}
	if err != nil {
		log.Fatal(err)
	}
	v, err := (&nfsc.Mount{Client: c}).Mount(export, rpc.NewAuthUnix("dates", 0, 0).Auth())
	if err != nil {
		log.Fatal(err)
	}
	return &client{v}
}

// again repeats call while the server says "try later", which the library
// reports as os.ErrInvalid.
func again(call func() error) error {
	for start := time.Now(); ; time.Sleep(50 * time.Millisecond) {
		if err := call(); !errors.Is(err, os.ErrInvalid) || time.Since(start) > time.Minute {
			return err
		}
	}
}

func (c *client) handle(name string) (fh []byte, err error) {
	err = again(func() (err error) { _, fh, err = c.v.Lookup(name); return err })
	return fh, err
}

func (c *client) attr(fh []byte) (at int64, size uint64, err error) {
	err = again(func() error {
		a, err := c.v.GetAttr(fh)
		if err == nil {
			at, size = int64(a.Mtime.Seconds)*1e9+int64(a.Mtime.Nseconds), a.Filesize
		}
		return err
	})
	return at, size, err
}

func (c *client) date(name string) (at int64, size uint64, err error) {
	fh, err := c.handle(name)
	if err != nil {
		return 0, 0, err
	}
	return c.attr(fh)
}

// write is a stable WRITE, a whole small save of a Mac.
func (c *client) write(fh []byte, off uint64, data []byte) error {
	return c.writeAs(2, fh, off, data)
}

// writeSoon is one WRITE of a larger save, which ends with a commit.
func (c *client) writeSoon(fh []byte, off uint64, data []byte) error {
	return c.writeAs(0, fh, off, data)
}

func (c *client) commit(fh []byte) error {
	return c.call(&struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{header(nfsc.NFSProc3Commit), fh, 0, 0})
}

func header(proc uint32) rpc.Header {
	return rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc,
		Cred: rpc.NewAuthUnix("dates", 0, 0).Auth(), Verf: rpc.AuthNull}
}

func (c *client) writeAs(how uint32, fh []byte, off uint64, data []byte) error {
	return c.call(&struct {
		rpc.Header
		FH         []byte
		Offset     uint64
		Count, How uint32
		Contents   []byte
	}{header(nfsc.NFSProc3Write), fh, off, uint32(len(data)), how, data})
}

func (c *client) call(args any) error {
	return again(func() error {
		r, err := c.v.Call(args)
		if err != nil {
			return err
		}
		status, err := xdr.ReadUint32(r)
		switch {
		case err != nil:
			return err
		case status == tryLater:
			return os.ErrInvalid
		case status != 0:
			return fmt.Errorf("NFS status %d", status)
		}
		return nil
	})
}

func (c *client) put(name string, body []byte) (fh []byte, err error) {
	if err = again(func() (err error) { fh, err = c.v.Create(name, 0o644); return err }); err != nil {
		return nil, fmt.Errorf("CREATE %s: %w", name, err)
	}
	return fh, c.write(fh, 0, body)
}

func (c *client) setDate(fh []byte, at int64) error {
	return again(func() error {
		_, err := c.v.SetAttr(fh, nfsc.Sattr3{Mtime: nfsc.SetTime{SetIt: nfsc.SetToClientTime,
			Time: nfsc.NFS3Time{Seconds: uint32(at / 1e9), Nseconds: uint32(at % 1e9)}}})
		return err
	})
}

func (c *client) rename(a, b string) error {
	tried := false
	return again(func() error {
		err := c.v.Rename(a, b)
		if tried && errors.Is(err, os.ErrNotExist) {
			return nil // the first try did it, its answer was "try later"
		}
		tried = true
		return err
	})
}

func (c *client) mkdir(name string) {
	if err := again(func() error { _, err := c.v.Mkdir(name, 0o755); return err }); err != nil && !os.IsExist(err) {
		log.Fatal(err)
	}
}

func body(size int, seed byte) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i*7) ^ seed
	}
	return b
}

const size = 40000

// A way to save. over: the name has an uploaded file already. dated: the date
// that the application set, relative to now.
var ways = []struct {
	name  string
	over  bool
	dated time.Duration
	save  func(c *client, name string, date int64) error
}{
	{"in place", true, 0, func(c *client, name string, _ int64) error {
		fh, err := c.handle(name)
		if err != nil {
			return err
		}
		return errors.Join(c.writeSoon(fh, 0, body(size/2, 3)), c.writeSoon(fh, size/2, body(size/2, 4)), c.commit(fh))
	}},
	{"append", true, 0, func(c *client, name string, _ int64) error {
		fh, err := c.handle(name)
		if err != nil {
			return err
		}
		return c.write(fh, size, body(100, 5))
	}},
	{"rename over", true, 0, func(c *client, name string, _ int64) error {
		if _, err := c.put(name+".tmp", body(size, 6)); err != nil {
			return err
		}
		return c.rename(name+".tmp", name)
	}},
	{".sb- swap", true, 0, func(c *client, name string, _ int64) error {
		// TextEdit: the new version in a folder of its own, the old one out
		// of the way, the new one in.
		d := name + ".sb-1"
		c.mkdir(d)
		if _, err := c.put(d+"/new", body(size, 7)); err != nil {
			return err
		}
		if err := c.rename(name, d+"/old"); err != nil {
			return err
		}
		return c.rename(d+"/new", name)
	}},
	{"cp -p", false, -400 * 24 * time.Hour, func(c *client, name string, date int64) error {
		fh, err := c.put(name, body(size, 8))
		if err != nil {
			return err
		}
		return c.setDate(fh, date)
	}},
	{"ditto", false, -400 * 24 * time.Hour, func(c *client, name string, date int64) error {
		tmp := path.Join(path.Dir(name), ".BC.T_"+path.Base(name))
		fh, err := c.put(tmp, body(size, 9))
		if err != nil {
			return err
		}
		if err := c.setDate(fh, date); err != nil {
			return err
		}
		return c.rename(tmp, name)
	}},
}

type result struct {
	Way         string  `json:"way"`
	Saves       int     `json:"saves"`
	OneDate     int     `json:"one_date"`
	MostDates   int     `json:"most_dates_of_one_save"`
	OwnDate     int     `json:"last_date_is_the_apps,omitempty"`
	Server      int     `json:"server_has_it"`
	Second      int     `json:"second_client_same"`
	SecondOne   int     `json:"second_client_one_date"`
	Renamed     int     `json:"same_after_rename"`
	RenamedTwo  int     `json:"same_after_rename_on_second"`
	PeerMoves   int     `json:"peer_save_moves_it"`
	Failed      int     `json:"failed"`
	WatchedSecs float64 `json:"watched_s"`
	Example     string  `json:"example,omitempty"`
	SecondSaw   []int64 `json:"second_example,omitempty"` // ns from the last date
}

func parallel(n, workers int, f func(i int)) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				f(i)
			}
		}()
	}
	wg.Wait()
}

func main() {
	log.SetFlags(0)
	rpc.DefaultReadTimeout = 10 * time.Minute // it sends a call again by itself otherwise
	if len(os.Args) < 2 {
		log.Fatal("save-dates run|busy|late|check|time")
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	a, ax := fs.String("a", "127.0.0.1:21049", ""), fs.String("a-export", "", "")
	b, bx := fs.String("b", "127.0.0.1:22049", ""), fs.String("b-export", "", "")
	mount := fs.String("mount", "/mnt/b", "the second client's JuiceFS mount")
	n := fs.Int("n", 200, "saves in each way")
	watch := fs.Duration("watch", 90*time.Second, "")
	state := fs.String("state", "/var/jm/state.json", "")
	_ = fs.Parse(os.Args[2:])
	switch os.Args[1] {
	case "run":
		run(*a, *ax, *b, *bx, *mount, *state, *n, *watch)
	case "late":
		late(*a, *ax, *state, *n)
	case "check":
		check(*a, *ax, *mount, *state)
	case "busy":
		busy(dial(*a, *ax), dial(*b, *bx))
	case "time":
		timing([]*client{dial(*a, *ax), dial(*b, *bx)}, *mount, *n)
	}
}

func onVolume(p string, size int64) bool {
	for end := time.Now().Add(2 * time.Minute); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if fi, err := os.Stat(p); err == nil && fi.Size() == size {
			return true
		}
	}
	return false
}

func load(p string) map[string]int64 {
	m := map[string]int64{}
	if b, err := os.ReadFile(p); err == nil {
		_ = json.Unmarshal(b, &m)
	}
	return m
}

func store(p string, m map[string]int64) {
	b, _ := json.Marshal(m)
	if err := os.WriteFile(p, b, 0o644); err != nil {
		log.Fatal(err)
	}
}

func run(a, ax, b, bx, mount, state string, n int, watch time.Duration) {
	kept := map[string]int64{}
	var keep sync.Mutex
	// Two ways at a time: 400 files, 20 looks a second at each.
	for at := 0; at < len(ways); at += 2 {
		var wg sync.WaitGroup
		for w := at; w < at+2; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res := oneWay(w, a, ax, b, bx, mount, n, watch, func(name string, at int64) {
					keep.Lock()
					kept[name] = at
					keep.Unlock()
				})
				out, _ := json.Marshal(res)
				fmt.Println(string(out))
			}()
		}
		wg.Wait()
	}
	store(state, kept)
}

func oneWay(w int, a, ax, b, bx, mount string, n int, watch time.Duration, keep func(string, int64)) result {
	way := ways[w]
	res := result{Way: way.name, Saves: n, WatchedSecs: watch.Seconds()}
	const workers = 20
	dir := fmt.Sprintf("/w%d", w)
	dial(a, ax).mkdir(dir)
	name := func(i int) string { return fmt.Sprintf("%s/f%d", dir, i) }
	pool := make(chan *client, 2*workers)
	second := make(chan *client, 2*workers)
	for range workers {
		pool <- dial(a, ax)
		second <- dial(b, bx)
	}
	use := func(p chan *client, f func(c *client)) { c := <-p; f(c); p <- c }
	var mu sync.Mutex
	fail := func(what string, i int, err error) {
		mu.Lock()
		defer mu.Unlock()
		res.Failed++
		if res.Example == "" {
			res.Example = fmt.Sprintf("%s: %s: %v", name(i), what, err)
		}
	}
	if way.over {
		parallel(n, workers, func(i int) {
			use(pool, func(c *client) {
				if _, err := c.put(name(i), body(size, 1)); err != nil {
					fail("the first save", i, err)
				}
			})
		})
		parallel(n, workers, func(i int) {
			if !onVolume(mount+name(i), size) {
				fail("the first upload", i, os.ErrDeadlineExceeded)
			}
		})
		time.Sleep(3 * time.Second) // the feeds
	}
	type seen struct {
		fh            []byte
		dates, second map[int64]bool
		last, before  int64
		want          int64
	}
	files := make([]seen, n)
	var saving sync.WaitGroup
	saving.Add(n)
	var watching sync.WaitGroup
	for i := range files {
		files[i] = seen{dates: map[int64]bool{}, second: map[int64]bool{}}
		if way.dated != 0 {
			files[i].want = time.Now().Add(way.dated).UnixNano() + int64(i)
		}
	}
	// The second client's old dates, so that only dates of the save count.
	if way.over {
		parallel(n, workers, func(i int) {
			use(second, func(c *client) { files[i].before, _, _ = c.date(name(i)) })
		})
	}
	go parallel(n, workers, func(i int) {
		use(pool, func(c *client) {
			defer saving.Done()
			err := way.save(c, name(i), files[i].want)
			if err == nil {
				files[i].fh, err = c.handle(name(i))
			}
			if err != nil {
				fail("save", i, err)
				return
			}
			watching.Add(1)
			go func() { // the application's looks at its file, by its handle
				defer watching.Done()
				f := &files[i]
				tick := time.NewTicker(50 * time.Millisecond)
				defer tick.Stop()
				for end := time.Now().Add(watch); time.Now().Before(end); <-tick.C {
					use(pool, func(c *client) {
						if at, _, err := c.attr(f.fh); err == nil {
							f.dates[at], f.last = true, at
						} else if f.fh, err = c.handle(name(i)); err != nil {
							fail("look", i, err)
						}
					})
				}
			}()
			watching.Add(1)
			go func() {
				defer watching.Done()
				f := &files[i]
				for end := time.Now().Add(watch); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
					use(second, func(c *client) {
						if at, _, err := c.date(name(i)); err == nil && at != f.before {
							f.second[at] = true
						}
					})
				}
			}()
		})
	})
	saving.Wait()
	watching.Wait()
	sum := func(ok bool, to *int) {
		if ok {
			mu.Lock()
			*to++
			mu.Unlock()
		}
	}
	parallel(n, workers, func(i int) {
		f := &files[i]
		if f.fh == nil {
			return
		}
		sum(len(f.dates) == 1, &res.OneDate)
		mu.Lock()
		res.MostDates = max(res.MostDates, len(f.dates))
		if len(f.dates) > 1 && res.Example == "" {
			res.Example = fmt.Sprint(name(i), " ", slices.Sorted(maps.Keys(f.dates)))
		}
		mu.Unlock()
		sum(f.want != 0 && f.last == f.want, &res.OwnDate)
		fi, err := os.Stat(mount + name(i))
		sum(err == nil && fi.ModTime().UnixNano() == f.last, &res.Server)
		sum(len(f.second) == 1, &res.SecondOne)
		mu.Lock()
		if len(f.second) > 1 && res.SecondSaw == nil {
			for _, at := range slices.Sorted(maps.Keys(f.second)) {
				res.SecondSaw = append(res.SecondSaw, at-f.last)
			}
		}
		mu.Unlock()
		use(second, func(c *client) {
			at, _, err := c.date(name(i))
			sum(err == nil && at == f.last, &res.Second)
		})
		// Half of the files get another name, the other half a teammate's save.
		if i%2 == 0 {
			moved := name(i) + "-renamed"
			use(pool, func(c *client) {
				if err := c.rename(name(i), moved); err != nil {
					fail("rename", i, err)
				}
			})
			time.Sleep(3 * time.Second)
			use(pool, func(c *client) {
				at, _, err := c.date(moved)
				sum(err == nil && at == f.last, &res.Renamed)
			})
			use(second, func(c *client) {
				at, _, err := c.date(moved)
				for end := time.Now().Add(20 * time.Second); err != nil && time.Now().Before(end); at, _, err = c.date(moved) {
					time.Sleep(100 * time.Millisecond) // the new name is not here yet
				}
				if sum(err == nil && at == f.last, &res.RenamedTwo); err != nil || at != f.last {
					log.Printf("%s on the second client: %d ns off, %v", moved, at-f.last, err)
				}
			})
			keep(moved, f.last)
			return
		}
		// A plain client of the volume, whose clock is just behind.
		if err := errors.Join(os.WriteFile(mount+name(i), body(size-1, 2), 0o644),
			os.Chtimes(mount+name(i), time.Unix(0, f.last-1), time.Unix(0, f.last-1))); err != nil {
			fail("teammate", i, err)
			return
		}
		for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
			var at int64
			var got uint64
			use(pool, func(c *client) { at, got, _ = c.date(name(i)) })
			if got == size-1 {
				sum(at != f.last, &res.PeerMoves)
				break
			}
		}
	})
	return res
}

// late makes n saves whose upload has not begun when it ends.
func late(a, ax, state string, n int) {
	c, kept := dial(a, ax), load(state)
	c.mkdir("/late")
	for i := range n {
		name := fmt.Sprintf("/late/f%d", i)
		fh, err := c.put(name, body(size, 1))
		if err == nil && i%2 == 0 {
			err = c.setDate(fh, time.Now().UnixNano()-int64(time.Hour)*1000+int64(i))
		}
		if err != nil {
			log.Fatal(err)
		}
		at, _, err := c.attr(fh)
		if err != nil {
			log.Fatal(err)
		}
		kept[name] = at
	}
	store(state, kept)
}

func check(a, ax, mount, state string) {
	c := dial(a, ax)
	count := func(when string) {
		var late, lateOK, done, doneOK int
		example := ""
		for name, want := range load(state) {
			at, _, err := c.date(name)
			ok := err == nil && at == want
			if !ok && example == "" {
				example = fmt.Sprintf("%s moved by %d ns, %v", name, at-want, err)
			}
			if filepath.Dir(name) == "/late" {
				late++
				if ok {
					lateOK++
				}
			} else if done++; ok {
				doneOK++
			}
		}
		out, _ := json.Marshal(map[string]any{"restart": when, "waiting": late, "waiting_same": lateOK,
			"uploaded": done, "uploaded_same": doneOK, "example": example})
		fmt.Println(string(out))
	}
	count("just after")
	for name := range load(state) {
		if filepath.Dir(name) == "/late" && !onVolume(mount+name, size) {
			log.Fatalf("%s was not uploaded", name)
		}
	}
	time.Sleep(3 * time.Second)
	count("after the uploads")
}

// timing compares servers on one volume: each step goes to one after the other,
// so the load of the machine is the same for all of them.
func timing(cs []*client, mount string, n int) {
	dir := fmt.Sprintf("/time-%d", time.Now().UnixNano())
	cs[0].mkdir(dir)
	data := body(64<<10, 1)
	out := make([]map[string]any, len(cs))
	name := func(i int, f string) string { return fmt.Sprintf("%s/%c-%s", dir, 'a'+i, f) }
	measure := func(what string, n int, step func(i, k int) error) {
		all := make([][]time.Duration, len(cs))
		for k := range n {
			for j := range cs {
				i := (j + k) % len(cs) // who is first changes
				start := time.Now()
				if err := step(i, k); err != nil {
					log.Fatal(what, ": ", err)
				}
				all[i] = append(all[i], time.Since(start))
			}
		}
		for i := range cs {
			slices.Sort(all[i])
			out[i][what] = float64(all[i][n/2].Nanoseconds()) / 1000
		}
	}
	fhs := make([][]byte, len(cs))
	for i, c := range cs {
		out[i] = map[string]any{"client": string(rune('a' + i))}
		for end := time.Now().Add(20 * time.Second); fhs[i] == nil; time.Sleep(100 * time.Millisecond) {
			var err error // the folder is new to the others
			if fhs[i], err = c.put(name(i, "f"), nil); err != nil && time.Now().After(end) {
				log.Fatal(err)
			}
		}
	}
	at := func(k int) uint64 { return uint64(k) * uint64(len(data)) }
	measure("write_waiting_us", n, func(i, k int) error { return cs[i].write(fhs[i], at(k), data) })
	for i, c := range cs {
		if !onVolume(mount+name(i, "f"), int64(n*len(data))) {
			log.Fatal("no upload")
		}
		time.Sleep(2 * time.Second)
		var err error
		if fhs[i], err = c.handle(name(i, "f")); err != nil {
			log.Fatal(err)
		}
	}
	m := min(n, 400)
	measure("write_in_place_us", m, func(i, k int) error { return cs[i].writeSoon(fhs[i], at(k), data) })
	measure("write_in_place_stable_us", m, func(i, k int) error { return cs[i].write(fhs[i], at(k), data) })
	for i, c := range cs {
		out[i]["date_moves_of_50_writes"], _ = c.moves(fhs[i], c.writeSoon, nil, "")
		out[i]["date_moves_of_50_stable_writes"], _ = c.moves(fhs[i], c.write, nil, "")
	}
	// The uploads of small files, timed by the server's own log.
	measure("save_small_us", 200, func(i, k int) error {
		_, err := cs[i].put(name(i, fmt.Sprint("u", k)), body(size, 1))
		return err
	})
	for i := range cs {
		for k := range 200 {
			if !onVolume(mount+name(i, fmt.Sprint("u", k)), size) {
				log.Fatal("no upload")
			}
		}
		line, _ := json.Marshal(out[i])
		fmt.Println(string(line))
	}
}

// moves counts how often the date moves for a program that makes ten WRITEs a
// second in place, for five seconds, and looks; there is what the second client
// sees meanwhile.
func (c *client) moves(fh []byte, write func(fh []byte, off uint64, data []byte) error, second *client, name string) (here, there int) {
	time.Sleep(3 * time.Second)
	last, _, _ := c.attr(fh)
	var lastThere int64
	if second != nil {
		lastThere, _, _ = second.date(name)
	}
	stop := time.Now().Add(5 * time.Second)
	for next := time.Now(); time.Now().Before(stop); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(next) {
			next = next.Add(100 * time.Millisecond)
			if err := write(fh, 0, make([]byte, 4096)); err != nil {
				log.Fatal(err)
			}
		}
		if at, _, err := c.attr(fh); err == nil && at != last {
			last = at
			here++
		}
		if second != nil {
			if at, _, err := second.date(name); err == nil && at != lastThere {
				lastThere = at
				there++
			}
		}
	}
	return here, there
}

// busy is a program that writes in place all the time, seen by both clients.
func busy(c, second *client) {
	c.mkdir("/busy")
	for _, w := range []struct {
		name  string
		write func([]byte, uint64, []byte) error
	}{{"writes", c.writeSoon}, {"stable writes", c.write}} {
		name := "/busy/" + w.name
		fh, err := c.put(name, body(size, 1))
		for end := time.Now().Add(30 * time.Second); err == nil; time.Sleep(200 * time.Millisecond) {
			if _, got, e := second.date(name); e == nil && got == size {
				break
			} else if time.Now().After(end) {
				err = fmt.Errorf("the second client does not have %s", name)
			}
		}
		if err == nil {
			time.Sleep(3 * time.Second)
			fh, err = c.handle(name)
		}
		if err != nil {
			log.Fatal(err)
		}
		here, there := c.moves(fh, w.write, second, name)
		time.Sleep(4 * time.Second)
		a, _, _ := c.attr(fh)
		b, _, _ := second.date(name)
		out, _ := json.Marshal(map[string]any{"busy": w.name, "date_moves": here, "date_moves_on_second": there, "same_at_the_end": a == b})
		fmt.Println(string(out))
	}
}
