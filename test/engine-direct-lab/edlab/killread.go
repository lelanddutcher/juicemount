//go:build linux

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// caseKillRead: programs read large files that this machine does not have, and the helper dies
// four times in 50 s. Every read that falls into such a moment opens its file while no helper
// is there, or loses it in the middle. No program may see an error. (The case kill reads mostly
// blocks that are on this machine, and does not show it.) Use a far link and -link-later.
func caseKillRead(l *lab, r *result) {
	const files, size = 12, 48 * mib
	name := func(i int) string { return fmt.Sprintf("%s/big-%02d.mov", l.dir, i) }
	must(os.MkdirAll(filepath.Join(mate, l.dir), 0o755), "folder")
	each(files, 4, func(i int) {
		must(writeLarge(filepath.Join(mate, name(i)), uint64(900+i), size), "a large file")
	})
	l.linkLater()
	l.start(serverOpts{})
	for i := range files {
		l.visible(name(i), size)
	}
	time.Sleep(3 * time.Second)
	before := refused()
	stop := time.Now().Add(50 * time.Second)
	for k := range 4 {
		time.AfterFunc(time.Duration(4+11*k)*time.Second, func() {
			if pid := l.engine(); pid != 0 {
				_ = syscall.Kill(pid, syscall.SIGKILL)
				logf("killed the engine")
			}
		})
	}
	var next, reads, bad, wrong atomic.Int64
	var mu sync.Mutex
	errs := map[string]int{}
	each(16, 16, func(int) {
		for time.Now().Before(stop) {
			k := int(next.Add(1) - 1)
			file, block := k%files, (k/files)*7%(size/mib)
			f, err := os.OpenFile(filepath.Join(vol, name(file)), os.O_RDONLY|syscall.O_DIRECT, 0)
			buf := aligned(mib)
			if err == nil {
				_, err = f.ReadAt(buf[:128<<10], int64(block)*mib)
				f.Close()
			}
			reads.Add(1)
			if err != nil {
				bad.Add(1)
				mu.Lock()
				errs[errors.Unwrap(err).Error()]++
				mu.Unlock()
				continue
			}
			want := make([]byte, mib)
			fill(want, uint64(900+file), uint64(block))
			if !bytes.Equal(buf[:128<<10], want[:128<<10]) {
				wrong.Add(1)
			}
		}
	})
	r.set("reads", reads.Load())
	r.set("answers_try_later", refused()-before)
	logf("RESULT helper killed 4 times: %d reads, %d errors %v, %d wrong, %d told try later", reads.Load(), bad.Load(), errs, wrong.Load(), refused()-before)
	r.check("no read ended in an error", bad.Load() == 0, "%d of %d", bad.Load(), reads.Load())
	r.check("the right bytes", wrong.Load() == 0, "%d of %d wrong", wrong.Load(), reads.Load())
}
