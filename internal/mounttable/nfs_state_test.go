package mounttable

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func words(v ...uint32) []byte {
	b := []byte{}
	for _, w := range v {
		b = binary.BigEndian.AppendUint32(b, w)
	}
	return b
}

// The head as nfs_mountinfo_assemble writes it: version, length, one word of
// attributes, one word of flags, then the mount arguments.
func TestTheKernelsAnswerAboutAnNFSMount(t *testing.T) {
	const all = 0xf // flags, original arguments, current arguments, location
	for name, tc := range map[string]struct {
		raw           []byte
		dead, waiting bool
		wrong         bool
	}{
		"healthy":             {words(0, 28, 1, all, 1, 0, 0), false, false, false},
		"not responding":      {words(0, 28, 1, all, 1, 2, 0), false, true, false},
		"dead":                {words(0, 28, 1, all, 1, 1, 0), true, false, false},
		"dead and silent":     {words(0, 28, 1, all, 1, 3, 0), true, true, false},
		"recovery only":       {words(0, 28, 1, all, 1, 4, 0), false, false, false},
		"longer bitmaps":      {words(0, 36, 2, all, 9, 2, 1, 9, 0), true, false, false},
		"rest of the buffer":  {append(words(0, 28, 1, all, 1, 1, 0), make([]byte, 4096)...), true, false, false},
		"nothing answered":    {append(words(0x1000005, 28), make([]byte, 4096)...), false, false, true},
		"only zeros":          {make([]byte, 4096), false, false, true},
		"flag after the end":  {words(0, 20, 1, all, 1, 1, 0), false, false, true},
		"another version":     {words(1, 28, 1, all, 1, 1, 0), false, false, true},
		"no flags":            {words(0, 28, 1, 0xe, 1, 1, 0), false, false, true},
		"empty":               {nil, false, false, true},
		"cut before the flag": {words(0, 20, 1, all, 1), false, false, true},
		"longer than it is":   {words(0, 4096, 1, all, 1, 1), false, false, true},
		"no bitmap":           {words(0, 28, 0, 0, 1, 1, 0), false, false, true},
		"a huge bitmap":       {words(0, 28, 1<<30, all, 1, 1, 0), false, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			dead, waiting, err := parseNFSMountInfo(tc.raw)
			if (err != nil) != tc.wrong || dead != tc.dead || waiting != tc.waiting {
				t.Fatalf("dead=%v waiting=%v err=%v", dead, waiting, err)
			}
		})
	}
}

func TestAnAnswerAboutAnotherMountIsNoAnswer(t *testing.T) {
	good := `{"version":1,"boot_id":"b","fsid":[12,-34],"dead":true,"waiting":false}`
	for name, tc := range map[string]struct {
		out  string
		fsid [2]int32
		ok   bool
	}{
		"right":         {good, [2]int32{12, -34}, true},
		"another fsid":  {good, [2]int32{12, 34}, false},
		"no fsid asked": {`{"version":1,"boot_id":"b","fsid":[0,0],"dead":true,"waiting":false}`, [2]int32{}, false},
		"no boot":       {`{"version":1,"boot_id":"","fsid":[12,-34],"dead":true,"waiting":false}`, [2]int32{12, -34}, false},
		"other version": {`{"version":2,"boot_id":"b","fsid":[12,-34],"dead":true,"waiting":false}`, [2]int32{12, -34}, false},
		"more text":     {good + good, [2]int32{12, -34}, false},
		"empty":         {"", [2]int32{12, -34}, false},
	} {
		t.Run(name, func(t *testing.T) {
			helper := filepath.Join(t.TempDir(), "probe")
			script := "#!/bin/sh\n[ \"$1 $2 $3\" = \"" + NFSStateFlag + " 12 -34\" ] || [ -n \"$ANY\" ] || exit 2\nprintf '%s' '" + tc.out + "'\n"
			if tc.fsid != [2]int32{12, -34} {
				t.Setenv("ANY", "1")
			}
			if err := os.WriteFile(helper, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			s, err := NFSStateFromHelper(ctx, helper, tc.fsid)
			if (err == nil) != tc.ok || tc.ok && !s.Dead {
				t.Fatalf("%+v %v", s, err)
			}
		})
	}
}

func TestTheProbeAnswersOnlyACompleteQuestion(t *testing.T) {
	ask := func(fsid [2]int32) (NFSState, error) {
		if fsid != [2]int32{-7, 8} {
			return NFSState{}, errors.New("no such mount")
		}
		return NFSState{Version: 1, BootID: "b", FSID: fsid, Dead: true}, nil
	}
	for _, tc := range []struct {
		args []string
		rc   int
	}{{[]string{"-7", "8"}, 0}, {[]string{"1", "2"}, 1}, {[]string{"-7"}, 2}, {[]string{"-7", "x"}, 2}, {[]string{"-7", "4294967296"}, 2}} {
		var out, errs bytes.Buffer
		if rc := RunNFSState(tc.args, &out, &errs, ask); rc != tc.rc || (rc == 0) != strings.Contains(out.String(), `"dead":true`) {
			t.Fatalf("%v: rc=%d %s %s", tc.args, rc, out.String(), errs.String())
		}
	}
}
