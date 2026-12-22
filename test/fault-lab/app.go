package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"modernc.org/sqlite"

	"github.com/lelanddutcher/juicemount/internal/serve"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// The app process. It wires the same pieces as the bridge, in the same order:
// checked store, handler, spool, drainer, boot recovery, NFS listener. A plain
// folder stands for the JuiceFS mount.
//
// Faults need no hook in the product. SQLite calls lab_fault() from a trigger
// at a chosen statement: the process then kills itself, or the statement fails
// once as a full disk would make it fail.

// fault is one injection. When is the trigger event and condition, for example
// "UPDATE OF drain_state ON spool_entries WHEN NEW.drain_state='done'".
type fault struct {
	When string `json:"when"`
	Kill bool   `json:"kill"` // false: the statement fails once
}

type appConfig struct {
	Dir     string // holds nas/, spool/ and meta.db
	Fault   *fault
	NoDrain bool     // saved files stay queued
	Seed    []string // NAS files the mirror learns before serving
}

type appReady struct {
	Refused string `json:"refused,omitempty"`
	NFS     string `json:"nfs,omitempty"`
	Export  string `json:"export,omitempty"`
	Status  string `json:"status,omitempty"`
}

var (
	faultKills atomic.Bool
	faultFired atomic.Bool
)

func init() {
	sqlite.MustRegisterScalarFunction("lab_fault", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
		if faultKills.Load() {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {} // the signal ends the process here
		}
		if faultFired.Swap(true) {
			return int64(0), nil
		}
		return int64(1), nil
	})
}

func labSQL(db string, statements ...string) error {
	c, err := sql.Open("sqlite", db+"?_pragma=busy_timeout(10000)")
	if err != nil {
		return err
	}
	defer c.Close()
	for _, s := range statements {
		if _, err := c.Exec(s); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

func runApp(raw string) int {
	allowTrace()
	var cfg appConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	say := func(r appReady) { _ = json.NewEncoder(os.Stdout).Encode(r) }
	refuse := func(step string, err error) int {
		say(appReady{Refused: step + ": " + err.Error()})
		return 3
	}
	db, nas, spoolDir := filepath.Join(cfg.Dir, "meta.db"), filepath.Join(cfg.Dir, "nas"), filepath.Join(cfg.Dir, "spool")

	store, err := serve.OpenCheckedStore(db)
	if err != nil {
		return refuse("open store", err)
	}
	for _, name := range cfg.Seed {
		if store.LookupByPath(name) != nil {
			continue
		}
		fi, err := os.Stat(filepath.Join(nas, name))
		if err != nil {
			return refuse("seed", err)
		}
		if err := store.Insert(metadata.MakeEntry(name, fi.IsDir(), fi.Size(), fi.ModTime(), fi.Sys().(*syscall.Stat_t).Ino)); err != nil {
			return refuse("seed", err)
		}
	}
	srv := jmnfs.NewServer(jmnfs.Config{ListenAddr: "127.0.0.1:0", FUSEPath: nas}, store)
	meta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(meta)
	spool, err := jmnfs.NewSpoolStore(spoolDir, 4<<30, meta)
	if err != nil {
		return refuse("open spool", err)
	}
	drainer, err := jmnfs.NewDrainer(spool, jmnfs.DrainerConfig{FuseRoot: nas,
		BackoffBase: 50 * time.Millisecond, PollFallback: 200 * time.Millisecond})
	if err != nil {
		return refuse("open drainer", err)
	}
	if _, err := spool.RecoverOnBoot(context.Background()); err != nil {
		return refuse("recover local spool", err)
	}
	srv.Handler().SetSpool(spool, drainer)
	if err := drainer.SweepStreamPartials(); err != nil {
		fmt.Fprintln(os.Stderr, "sweep:", err)
	}
	if !cfg.NoDrain {
		drainer.Start()
	}
	if err := srv.Start(); err != nil {
		return refuse("start NFS server", err)
	}
	if cfg.Fault != nil {
		faultKills.Store(cfg.Fault.Kill)
		if err := labSQL(db, `CREATE TRIGGER lab_fault BEFORE `+cfg.Fault.When+
			` BEGIN SELECT CASE lab_fault() WHEN 1 THEN RAISE(FAIL,'database or disk is full') END; END`); err != nil {
			return refuse("arm fault", err)
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return refuse("status listener", err)
	}
	go func() {
		_ = http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			jmnfs.WriteSpoolStatusJSON(w, spool, drainer)
		}))
	}()
	say(appReady{NFS: srv.Addr(), Export: srv.Handler().ExportPath(), Status: "http://" + l.Addr().String()})
	_, _ = io.Copy(io.Discard, os.Stdin) // the lab closes stdin or kills the process
	return 0
}
