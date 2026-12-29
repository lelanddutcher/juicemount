//go:build linux

// Command edlab runs the cases of the engine-direct lab. It runs as root inside
// a client container (run.sh starts it), where it starts the real server, mounts
// it with the Linux kernel's NFSv3 client, does what applications do, breaks
// things, and compares every byte with a second JuiceFS client of the volume.
//
//	edlab fixture                      write the shared files (once per lab)
//	edlab case -name rewrite -arm direct -profile lan [-long] [-break]
//	edlab hold -arm direct [-seconds 60] start and mount the server, then wait
//	edlab mv FROM TO                   one rename, with the time it took
//	edlab peer [-rounds 5]             the teammate of offlinemove -peer (peer.go)
//	edlab teammate [-seconds 600]      the teammate of offlinefolders -peer
//	edlab summary RESULTS.jsonl        the table
//
// A case prints one JSON line. Exit status 0: the case passed; 1: it failed.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// retryWindow is the longest an application may wait for one call: the app
// gives up an in-flight read after this long (pin.OfflineReadStallWindow).
const retryWindow = 90 * time.Second

type check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

// result is one case, once, on one arm.
type result struct {
	Case    string         `json:"case"`
	Arm     string         `json:"arm"`
	Profile string         `json:"profile"`
	Run     int            `json:"run"`
	Long    bool           `json:"long,omitempty"`
	Broken  bool           `json:"broken,omitempty"` // a fault was planted: the case must fail
	Pass    bool           `json:"pass"`
	Checks  []check        `json:"checks"`
	Numbers map[string]any `json:"numbers,omitempty"`
	Errors  []string       `json:"first_errors,omitempty"`
	TookS   float64        `json:"took_s"`
}

func (r *result) check(name string, ok bool, format string, args ...any) {
	r.Checks = append(r.Checks, check{name, ok, fmt.Sprintf(format, args...)})
}

func (r *result) set(name string, v any) { r.Numbers[name] = v }

type options struct {
	arm, profile string
	run          int
	long, broken bool
	trace        bool // renamekinds: print each rename and wait -settle after it
	seconds      int
	hangLimit    time.Duration
	spoolGB      int
	files        int
	again        bool
	peer         bool
	settle       time.Duration
	then         string
	change       string
	rounds       int
	env          []string // added to the server's environment
	journal      string   // powerwrite, powercheck: the journal of calls
	cutNS        int64    // powercheck: the moment of the mark (UnixNano)
	mb, pauses   int      // longcopy: the size in MB, and how often the writer stops
	part         int      // longcopy: the KB of one WRITE
	pause        time.Duration
	later        bool   // openproject, opencold, farfolder: wait for another link before the server starts; farmove: while it runs
	film         int    // farfolder: the film's Mbit/s
	moved        bool   // besidefetch: the link changes while the fetch runs
	over         bool   // longcopy: over a file that the server has
	dated        bool   // longcopy: the writer sets a date at its end
	way          string // insidespeed: prepare, mac, dd or small
	atOnce       int    // insidespeed: how many WRITEs wait for an answer at most
	bin          string // the folder under /lab/bin with another build of jm5 and juicefs
}

type caseFunc func(*lab, *result)

var cases = map[string]caseFunc{
	"rewrite":    caseRewrite,
	"kill":       caseKill,
	"busy":       caseBusy,
	"flags":      caseFlags,
	"pins":       casePins,
	"replace":    caseReplace,
	"rename":     caseRename,
	"spool":      caseSpool,
	"freeze":     caseFreeze,
	"linkdown":   caseLinkDown,
	"restart":    caseRestart,
	"crash":      caseCrash,
	"crashdone":  caseCrashDone,
	"speed":      caseSpeed,
	"powerwrite": casePowerWrite,
	"powercheck": casePowerCheck,

	"pinchange":   casePinChange,
	"folders":     caseFolders,
	"reopen":      caseReopen,
	"offlinesave": caseOfflineSave,
	"offlinemove": caseOfflineMove,
	"begunupload": caseBegunUpload,
	"renamekinds": caseRenameKinds,
	"manysaves":   caseManySaves,
	"saveinplace": caseSaveInPlace,
	"killsave":    caseKillSave,
	"killhalf":    caseKillHalf,
	"stages":      caseStages,
	"longcopy":    caseLongCopy,
	"inside":      caseInside,
	"insidekill":  caseInsideKill,
	"newdatabase": caseNewDatabase,
	"oldnumber":   caseOldNumber,
	"openproject": caseOpenProject,
	"opencold":    caseOpenCold,
	"farfolder":   caseFarFolder,
	"farmove":     caseFarMove,
	"besidefetch": caseBesideFetch,
	"killread":    caseKillRead,

	"largesave": caseLargeSave,
	"largekill": caseLargeKill,
	"largecut":  caseLargeCut,

	"insidespeed": caseInsideSpeed,
	"insidedate":  caseInsideDate,

	"cutduringsave": caseCutDuringSave,

	"offlinefolders": caseOfflineFolders,
	"offlinerandom":  caseOfflineRandom,
	"onlinecost":     caseOnlineCost,

	"writeaftercut": caseWriteAfterCut,

	"cutduringchanges": caseCutDuringChanges,

	"closes": caseCloses,
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: edlab fixture | case -name NAME -arm fuse|direct -profile lan|abroad | summary FILE...")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "fixture":
		if err := fixture(); err != nil {
			fmt.Fprintln(os.Stderr, "edlab fixture:", err)
			os.Exit(1)
		}
	case "hold":
		hold(os.Args[2:])
	case "trips": // count this machine's link for 5 s, to try the counter by hand
		c := countLink()
		time.Sleep(5 * time.Second)
		fmt.Printf("%+v\n", c.stop())
	case "noio":
		noIO(os.Args[2:])
	case "teammate":
		if err := runTeammate(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "edlab teammate:", err)
			os.Exit(1)
		}
	case "mv":
		mv(os.Args[2:])
	case "program":
		if err := runProgram(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "edlab program:", err)
			os.Exit(1)
		}
	case "case":
		os.Exit(runCase(os.Args[2:]))
	case "peer":
		if err := runPeer(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "edlab peer:", err)
			os.Exit(1)
		}
	case "stream":
		if err := streamLarge(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "edlab stream:", err)
			os.Exit(1)
		}
	case "summary":
		if err := summary(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "edlab summary:", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "edlab: unknown command %q\n", os.Args[1])
		os.Exit(2)
	}
}

// hold starts the server of one arm on a clean state and mounts it at /vol, for
// work by hand with docker exec.
func hold(args []string) {
	fs := flag.NewFlagSet("hold", flag.ExitOnError)
	o := options{profile: "lan", hangLimit: retryWindow}
	fs.StringVar(&o.arm, "arm", "direct", "JM_ENGINE: fuse or direct")
	fs.StringVar(&o.profile, "profile", "lan", "the link profile run.sh applied")
	seconds := fs.Int("seconds", 60, "how long to serve")
	fs.Func("env", "NAME=VALUE for the server (repeatable)", func(v string) error {
		o.env = append(o.env, v)
		return nil
	})
	_ = fs.Parse(args)
	l := newLab(o, "hold")
	l.cleanSlate()
	l.start(serverOpts{})
	fmt.Println("serving " + l.dir)
	time.Sleep(time.Duration(*seconds) * time.Second)
	l.teardown()
}

func runCase(args []string) int {
	var o options
	fs := flag.NewFlagSet("case", flag.ExitOnError)
	name := fs.String("name", "", "the case")
	fs.StringVar(&o.arm, "arm", "direct", "JM_ENGINE: fuse or direct")
	fs.StringVar(&o.profile, "profile", "lan", "the link profile run.sh applied")
	fs.IntVar(&o.run, "run", 1, "run number, kept in the result")
	fs.BoolVar(&o.long, "long", false, "the long version (kill: 10 minutes and 20 GB; rename: 100 per run)")
	fs.BoolVar(&o.broken, "break", false, "plant a fault this case must catch")
	fs.IntVar(&o.seconds, "seconds", 0, "length of a timed case (0 = its default); offlinemove: of each cut (40)")
	fs.BoolVar(&o.trace, "trace", false, "renamekinds: print each rename, and wait -settle after it")
	fs.DurationVar(&o.hangLimit, "hang-limit", retryWindow, "the longest one call may take")
	fs.IntVar(&o.spoolGB, "spool-gb", 1, "spool: the write buffer; with 3 the file fits, and the case must pass")
	fs.IntVar(&o.files, "files", 0, "busy, kill: how many files the saves go to in turn (0 = busy: every save another file; kill: 10); largesave: small files that wait when each save begins")
	fs.BoolVar(&o.again, "again", false, "busy: at the end, quit and start the server on the same state; offlinemove: kill the app during each cut and start it without a link")
	fs.DurationVar(&o.settle, "settle", 0, "replace: wait this long before the first read; reopen: the pause (31s)")
	fs.BoolVar(&o.peer, "peer", false, "offlinemove: a teammate saves when the link is back; run `edlab peer` in the client of the other arm")
	fs.StringVar(&o.then, "then", "", "restart: start again at this level (fuse or direct), with the saves that wait; largesave: the ways to save, with commas between them")
	fs.StringVar(&o.journal, "journal", "", "powerwrite, powercheck: the journal of calls, outside the server's state")
	fs.Int64Var(&o.cutNS, "cut", 0, "powercheck: the moment of the cut, in ns since 1970")
	fs.StringVar(&o.change, "change", "replace", "pinchange: what the teammate does: "+strings.Join(pinChanges, ", "))
	fs.IntVar(&o.rounds, "rounds", 10, "pinchange: how many folders are pinned; reopen: how many pauses; offlinemove: how many cuts (at most 5)")
	fs.IntVar(&o.mb, "mb", 60, "longcopy: the size of the file in MB")
	fs.IntVar(&o.part, "part", 1024, "longcopy: the KB of one WRITE")
	fs.IntVar(&o.pauses, "pauses", 2, "longcopy: how often the writer sends a COMMIT and stops")
	fs.DurationVar(&o.pause, "pause", 6500*time.Millisecond, "longcopy: for how long; farmove: from the change of the link to the first read")
	fs.IntVar(&o.film, "film", 50, "farfolder: the Mbit/s of the film that plays beside the files (0: no film)")
	fs.BoolVar(&o.later, "link-later", false, "openproject, opencold, farfolder, farmove, killread: make the files, then wait until the link was changed and /var/ed-link-changed is there")
	fs.BoolVar(&o.moved, "moved", false, "besidefetch: start the app on the near link; the link changes while the fetch runs")
	fs.BoolVar(&o.over, "over", false, "longcopy: write over a file that the server has")
	fs.BoolVar(&o.dated, "dated", false, "longcopy: set a date after the last COMMIT, as cp -p and Finder do")
	fs.StringVar(&o.way, "way", "mac", "insidespeed: prepare (make -files files), mac (send the WRITEs as macOS does), dd (through the kernel's mount) or small (-rounds small writes); insidedate: stream, dates, database or teammate")
	fs.StringVar(&o.bin, "bin", "", "run the jm5 and juicefs of this folder under /lab/bin, for example a build of before a change")
	fs.IntVar(&o.atOnce, "at-once", 128, "insidespeed: how many WRITEs wait for an answer at most")
	fs.Func("env", "NAME=VALUE for the server (repeatable), for example JM_NFS_TRACE=1", func(v string) error {
		o.env = append(o.env, v)
		return nil
	})
	_ = fs.Parse(args)
	fn := cases[*name]
	if fn == nil || (o.arm != "fuse" && o.arm != "direct") {
		names := make([]string, 0, len(cases))
		for n := range cases {
			names = append(names, n)
		}
		sort.Strings(names)
		fmt.Fprintf(os.Stderr, "edlab: -name is one of %s; -arm is fuse or direct\n", strings.Join(names, ", "))
		return 2
	}
	r := &result{Case: *name, Arm: o.arm, Profile: o.profile, Run: o.run, Long: o.long, Broken: o.broken, Numbers: map[string]any{}}
	start := time.Now()
	l := newLab(o, *name)
	if *name == "powercheck" {
		l.keptSlate() // the state is what the cut left
	} else {
		l.cleanSlate()
	}
	func() {
		defer func() {
			if p := recover(); p != nil {
				f, ok := p.(labFailure)
				if !ok {
					panic(p)
				}
				r.check("ran", false, "%s", f)
			}
		}()
		fn(l, r)
	}()
	l.teardown()
	r.Errors = l.rec.first
	r.Pass = len(r.Checks) > 0
	for _, c := range r.Checks {
		r.Pass = r.Pass && c.OK
	}
	r.TookS = round(time.Since(start).Seconds())
	b, _ := json.Marshal(r)
	fmt.Println(string(b))
	if !r.Pass {
		return 1
	}
	return 0
}

func round(f float64) float64 { return float64(int64(f*1000+0.5)) / 1000 }
