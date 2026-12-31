package nfs

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"
)

// tellerFS says what the client has to know for a date to be its own doing.
type tellerFS struct {
	*mockFS
	before  Heard
	now     time.Time
	durable []bool
}

func (f *tellerFS) TellDate(_ string, durable bool, _ func() bool) (Heard, time.Time) {
	f.durable = append(f.durable, durable)
	return f.before, f.now
}

// TestAWriteAnswerSaysBeforeOnlyForItsOwnDate: macOS takes the date of a WRITE answer as
// its own doing when "before" is the date that it knows, and then keeps the bytes that it
// has read. So "before" must never go with a date that it was not said for: that one can
// be the date of a teammate's change.
func TestAWriteAnswerSaysBeforeOnlyForItsOwnDate(t *testing.T) {
	info := &mockFileInfo{name: "f.bin", size: 4096, mode: 0o644}
	shown, known := info.ModTime(), info.ModTime().Add(-3*time.Second)
	for name, tc := range map[string]struct {
		before Heard
		now    time.Time
		stable writeStability
		said   bool
	}{
		"its own date":              {Heard{Size: 4096, Date: known}, shown, unstable, true},
		"a durable WRITE":           {Heard{Size: 4096, Date: known}, shown, fileSync, true},
		"the date moved since":      {Heard{Size: 4096, Date: known}, shown.Add(-time.Second), unstable, false},
		"by one nanosecond":         {Heard{Size: 4096, Date: known}, shown.Add(-1), unstable, false},
		"somebody else changed it":  {Heard{}, shown, unstable, false},
		"nothing to say about this": {Heard{}, time.Time{}, unstable, false},
	} {
		t.Run(name, func(t *testing.T) {
			fs := &tellerFS{mockFS: &mockFS{lstatInfo: info}, before: tc.before, now: tc.now}
			w := &response{conn: &conn{Server: &Server{}}, writer: &bytes.Buffer{}, req: &request{}}
			if err := writeReply(w, fs, []string{"f.bin"}, 100, tc.stable); err != nil {
				t.Fatal(err)
			}
			if len(fs.durable) != 1 || fs.durable[0] != (tc.stable != unstable) {
				t.Fatalf("asked %v", fs.durable)
			}
			// The end of the answer has one length: attributes (4+84), count, stability, verifier.
			body := w.writer.Bytes()
			body = body[:len(body)-(4+84+4+4+8)]
			at := ToNFSTime(tc.before.Date)
			date := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, at.Seconds), at.Nseconds)
			if said := bytes.HasSuffix(body, append(date, date...)); said != tc.said {
				t.Errorf("before was said: %v, want %v", said, tc.said)
			}
		})
	}
}
