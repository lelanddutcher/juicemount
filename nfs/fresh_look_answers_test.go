package nfs

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// shortServerPause makes the pause short that a save makes when the server is away.
func shortServerPause(t *testing.T) {
	pause := infraUnavailableBackoff
	infraUnavailableBackoff = 10 * time.Millisecond
	t.Cleanup(func() { infraUnavailableBackoff = pause })
}

// Redis misses some questions. A Mac alone gets no conflict copy, and no change
// of a teammate is written over: not one that this Mac had not shown, and not one
// that comes between the save and its upload.
func TestUnansweredQuestionsCostNothing(t *testing.T) {
	const files = 100
	ours, theirs := patternedPayload(900, 2), patternedPayload(900, 7)
	shortServerPause(t)
	for _, tc := range []struct {
		name  string
		fails func(question int64, saving bool) bool
	}{
		{"each one at the save", func(_ int64, saving bool) bool { return saving }},
		{"1 of 100", func(n int64, _ bool) bool { return n%100 == 7 }},
		{"10 of 100", func(n int64, _ bool) bool { return n%10 == 7 }},
	} {
		for _, teammate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, teammate %v", tc.name, teammate), func(t *testing.T) {
				jfs, spool, d, root, k := startStaleVolume(t)
				var asked, missed atomic.Int64
				var saving atomic.Bool
				redisFileAt = func(rc *metadata.RedisClient, ctx context.Context, folder uint64, name string, inode uint64) (metadata.FileNow, error) {
					if tc.fails(asked.Add(1), saving.Load()) {
						missed.Add(1)
						return metadata.FileNow{}, errors.New("i/o timeout")
					}
					return rc.FileAt(ctx, folder, name, inode)
				}
				defer func() { redisFileAt = (*metadata.RedisClient).FileAt }()
				changes := []func(string){
					func(dest string) { overwrite(t, dest, theirs, false) },
					func(dest string) { overwrite(t, dest, theirs, true) },
					func(dest string) { swapFile(t, dest, theirs) },
				}
				name := func(i int) string { return fmt.Sprintf("edit%03d.prproj", i) }
				saving.Store(true)
				for i := range files {
					dest := filepath.Join(root, name(i))
					putListed(t, jfs, dest, name(i), patternedPayload(900, 1))
					if teammate && i%8 == 3 { // before the save; nothing here showed it
						k.change(dest, changes[0])
					} else if teammate && i%8 == 7 { // the kernel has it, the mirror does not
						changes[0](dest)
					}
					simulateNFSCreateThenWrite(t, jfs, name(i)+".tmp", ours, 1<<20)
					if err := jfs.Rename(name(i)+".tmp", name(i)); err != nil {
						t.Fatal(err)
					}
				}
				saving.Store(false)
				spool.sweepOnce(0)
				for i := range files {
					if teammate && i%4 != 3 {
						k.change(filepath.Join(root, name(i)), changes[i%4])
					}
				}
				ended := func() bool {
					drainAllForTest(t, d)
					rows, err := spool.Meta().ListAll()
					if err != nil {
						t.Fatal(err)
					}
					for _, r := range rows {
						if r.DrainState == metadata.DrainReady || r.DrainState == metadata.DrainDraining {
							return false
						}
					}
					return true
				}
				// 100 uploads, each with its fsyncs: a busy disk needs more than untilTrue gives.
				for deadline := time.Now().Add(time.Minute); !ended(); {
					if time.Now().After(deadline) {
						t.Fatal("timed out: each save has an end")
					}
				}
				if missed.Load() == 0 {
					t.Fatal("precondition: Redis answered each question")
				}
				for i := range files {
					if dest := filepath.Join(root, name(i)); teammate {
						wantFiles(t, dest, theirs, ours)
					} else {
						wantFiles(t, dest, ours)
					}
				}
			})
		}
	}
}

// answeringRedis is a server that has one answer to every question about a file.
func answeringRedis(t *testing.T, jfs *juiceFS, answer string) *metadata.RedisClient {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				for r := bufio.NewReader(c); ; {
					args, err := readRESPArray(r)
					if err != nil || len(args) == 0 {
						return
					}
					reply := "+OK\r\n"
					switch cmd := strings.ToUpper(args[0]); {
					case cmd == "HELLO":
						reply = "-ERR unknown command\r\n"
					case cmd == "HGET", cmd == "GET", cmd == "AUTH":
						reply = "-" + answer + "\r\n"
					}
					if _, err := c.Write([]byte(reply)); err != nil {
						return
					}
				}
			}()
		}
	}()
	login := ""
	if strings.HasPrefix(answer, "WRONGPASS") {
		login = ":secret@"
	}
	rc, err := metadata.NewRedisClientDeferred("redis://"+login+ln.Addr().String()+"/1", jfs.handler.store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rc.Stop)
	return rc
}

var stayingRefusals = []string{
	"NOPERM User mac has no permissions to access one of the keys used as arguments",
	"READONLY You can't write against a read only replica.",
	"ERR Error running script",
	"WRONGPASS invalid username-password pair or user is disabled.",
}

// An error reply is an answer. One that waiting ends is "try later". One that
// stays uses the save's tries, and its words are shown. The bytes stay here, and
// the file on the server is as it was.
func TestErrorReplyIsAnAnswer(t *testing.T) {
	shortServerPause(t)
	const name = "edit.prproj"
	first, ours := patternedPayload(900, 1), patternedPayload(900, 2)
	soon := []string{
		"LOADING Redis is loading the dataset in memory",
		"MASTERDOWN Link with MASTER is down",
		"BUSY Redis is busy running a script.",
		"ERR max number of clients reached",
		"ERR proxy: metadata server unavailable",
	}
	for i, answer := range append(append([]string{}, stayingRefusals...), soon...) {
		for _, inPlace := range []bool{false, true} {
			t.Run(fmt.Sprintf("%.20s, in place %v", answer, inPlace), func(t *testing.T) {
				jfs, spool, d, root, _ := startStaleVolume(t)
				dest := filepath.Join(root, name)
				putListed(t, jfs, dest, name, first)
				if inPlace {
					writeSpoolEntry(t, spool, name, ours)
				} else {
					simulateNFSCreateThenWrite(t, jfs, name+".tmp", ours, 1<<20)
					if err := jfs.Rename(name+".tmp", name); err != nil {
						t.Fatal(err)
					}
					spool.sweepOnce(0)
				}
				rc := jfs.handler.redisClient.Load()
				jfs.handler.SetRedisClient(answeringRedis(t, jfs, answer))
				drainAllForTest(t, d)
				rows, err := spool.Meta().ListAll()
				if err != nil || len(rows) != 1 {
					t.Fatal(rows, err)
				}
				row := rows[0]
				if refused := i < len(stayingRefusals); refused && !strings.Contains(row.LastError, strings.TrimPrefix(answer, "ERR ")) {
					t.Errorf("the words of the refusal are not shown: %q", row.LastError)
				} else if refused && row.DrainAttempts == 0 && row.PauseSince.IsZero() {
					t.Errorf("the save waits as if the server were away: %+v", row)
				} else if !refused && (row.DrainState != metadata.DrainReady || row.DrainAttempts != 0 || !row.PauseSince.IsZero()) {
					t.Errorf("a server that starts cost the save a try: %+v", row)
				}
				if got, err := os.ReadFile(row.SpoolFile); err != nil || !bytes.Equal(got, ours) {
					t.Errorf("the save's bytes are not here any more: %d bytes, %v", len(got), err)
				}
				wantFiles(t, dest, first)
				jfs.handler.SetRedisClient(rc)
				untilTrue(t, "the save arrives", func() bool {
					drainAllForTest(t, d)
					row, err := spool.Meta().Get(row.ID)
					return err == nil && row.DrainState == metadata.DrainDone
				})
				wantFiles(t, dest, ours)
			})
		}
	}
}

// A refusal does not hold up the application's own rename for ever. The file moves,
// and without the server's word no record goes with it.
func TestRenameWhileTheServerRefuses(t *testing.T) {
	for _, size := range []int{smallFile, largeFile} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			u := startEndless(t, "refused", size, false, nil)
			k := startStaleKernel(t, u.root)
			rc := k.serve(u.jfs, u.d)
			u.jfs.handler.SetRedisClient(answeringRedis(t, u.jfs, stayingRefusals[0]))
			if err := u.jfs.Rename(u.name, "final.mov"); err != nil {
				t.Fatal(err)
			}
			u.name = "final.mov"
			u.jfs.handler.SetRedisClient(rc)
			u.ends(u.first, 0)
		})
	}
}

// The last look of a large upload has no answer. The finished stage stays for the
// next look, a few times.
func TestFinishedStageOutlivesALostAnswer(t *testing.T) {
	shortServerPause(t)
	const name = "clip.mov"
	first, ours, theirs := patternedPayload(900, 1), patternedPayload(largeFile, 2), patternedPayload(900, 7)
	was := silentLookWait
	silentLookWait = 5 * time.Millisecond
	defer func() { silentLookWait = was }()
	for _, tc := range []struct {
		lost    int64
		changed bool
	}{{1, false}, {silentLooksLimit, false}, {1, true}, {silentLooksLimit + 1, false}} {
		t.Run(fmt.Sprintf("%d lost, changed %v", tc.lost, tc.changed), func(t *testing.T) {
			jfs, spool, d, root, k := startStaleVolume(t)
			dest := filepath.Join(root, name)
			putListed(t, jfs, dest, name, first)
			simulateNFSCreateThenWrite(t, jfs, name+".tmp", ours, 1<<20)
			if err := jfs.Rename(name+".tmp", name); err != nil {
				t.Fatal(err)
			}
			spool.sweepOnce(0)
			var asked atomic.Int64
			redisFileAt = func(rc *metadata.RedisClient, ctx context.Context, folder uint64, name string, inode uint64) (metadata.FileNow, error) {
				if asked.Add(1) <= tc.lost {
					return metadata.FileNow{}, errors.New("i/o timeout")
				}
				if tc.changed && asked.Load() == tc.lost+1 {
					k.change(dest, func(dest string) { overwrite(t, dest, theirs, true) })
				}
				return rc.FileAt(ctx, folder, name, inode)
			}
			defer func() { redisFileAt = (*metadata.RedisClient).FileAt }()
			drainAllForTest(t, d)
			rows, err := spool.Meta().ListAll()
			if err != nil || len(rows) != 1 {
				t.Fatal(rows, err)
			}
			stages, _ := filepath.Glob(filepath.Join(root, drainStagePrefix+"*"))
			if len(stages) != 0 {
				t.Errorf("a stage is left: %q", stages)
			}
			switch {
			case tc.lost > silentLooksLimit:
				if rows[0].DrainState != metadata.DrainReady || rows[0].DrainAttempts != 0 {
					t.Errorf("the save does not wait with all its tries: %+v", rows[0])
				}
				wantFiles(t, dest, first)
			case tc.changed:
				wantFiles(t, dest, theirs, ours)
			default:
				wantFiles(t, dest, ours)
			}
		})
	}
}
