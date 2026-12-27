package farm

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The document of another program that uses the same file name. JuiceMount knows
// none of its keys. The numbers do not fit in a float64.
const otherProgramsFile = `{
    "schema_version": 7,
    "user": {"title": "Morning <light> & fog", "notes": "line 1\nline 2", "markers": [ {"at": 12.500, "text": "caf\u00e9"} ]},
    "ai": {"transcript": [{"t": 9007199254740993, "word": "hello"}], "score": 1.0},
    "a key from next year": [1e400, 12345678901234567890, null, true]
}
`

func rating(value any, at string) SidecarAssertion {
	return SidecarAssertion{Namespace: "rating", Key: "value", Value: value, AssertedBy: "a:one", AssertedAt: at}
}

// put writes text to a new sidecar and returns its path.
func put(t *testing.T, text string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "clip.mov.logger.json")
	if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func read(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// applyToFile is what nfs.EditFile does with EditAssertionSidecar, on a plain file.
func applyToFile(p, assetKey, media string, in SidecarAssertion) (ApplyAssertionResult, error) {
	old, err := os.ReadFile(p)
	if err != nil && !os.IsNotExist(err) {
		return ApplyAssertionResult{}, err
	}
	text, res, err := EditAssertionSidecar(old, assetKey, media, in)
	if err == nil && text != nil {
		err = os.WriteFile(p, text, 0o644)
	}
	return res, err
}

func apply(t *testing.T, p string, in SidecarAssertion) {
	t.Helper()
	res, err := applyToFile(p, "xxh3:2e9cf3ae98300fda", "clip.mov", in)
	if err != nil || !res.Accepted || res.WinningAssertedAt != in.AssertedAt {
		t.Fatalf("result %+v, error %v", res, err)
	}
}

func topLevel(t *testing.T, text string) map[string]json.RawMessage {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(text), &m); err != nil {
		t.Fatalf("not valid JSON: %v\n%s", err, text)
	}
	return m
}

// One rating must not remove what another program keeps in the file.
func TestARatingKeepsTheOtherKeysOfTheFile(t *testing.T) {
	for name, text := range map[string]string{
		"on lines":           otherProgramsFile,
		"on one line":        `{"user":{"title":"x"},"n":12345678901234567890}`,
		"with spaces":        `{ "user" : {"title":"x"} , "n" : 12345678901234567890 }`,
		"with tabs and CRLF": "{\r\n\t\"user\": {\"title\": \"x\"},\r\n\t\"n\": 12345678901234567890\r\n}\r\n",
		"schema is another":  `{"schema":"other/3","user":{"title":"x"}}`,
		"schema is a number": `{"schema":3,"user":{"title":"x"}}`,
		"has a null list":    `{"user":{"title":"x"},"assertions":null,"z":1}`,
		"has an empty list":  `{"user":{"title":"x"},"assertions":[],"z":1}`,
	} {
		t.Run(name, func(t *testing.T) {
			p := put(t, text)
			before := topLevel(t, text)
			apply(t, p, rating(4, "2026-06-27T18:40:00Z"))
			got := read(t, p)
			after := topLevel(t, got)
			for key, value := range before {
				if key != "assertions" && string(after[key]) != string(value) {
					t.Errorf("%q was\n%s\nand is\n%s", key, value, after[key])
				}
			}
			for key := range after {
				if _, had := before[key]; !had && key != "assertions" {
					t.Errorf("the file of another program got the key %q", key)
				}
			}
			var list []SidecarAssertion
			if err := json.Unmarshal(after["assertions"], &list); err != nil || len(list) != 1 || list[0].Value != 4.0 {
				t.Errorf("assertions: %s (%v)", after["assertions"], err)
			}

			// The second rating touches the bytes of the first one only.
			apply(t, p, rating(5, "2026-06-27T18:41:00Z"))
			want := strings.NewReplacer(`"value": 4`, `"value": 5`, `"value":4`, `"value":5`, "18:40", "18:41").Replace(got)
			if now := read(t, p); now != want {
				t.Errorf("after the second rating\n%s\nwant\n%s", now, want)
			}
		})
	}
}

// What stays is the text itself: order, spaces and the way a number is written.
func TestARatingChangesNoOtherByte(t *testing.T) {
	p := put(t, otherProgramsFile)
	apply(t, p, rating(4, "2026-06-27T18:40:00Z"))
	want := strings.TrimSuffix(otherProgramsFile, "\n}\n") + `,
    "assertions": [
      {
        "namespace": "rating",
        "key": "value",
        "value": 4,
        "asserted_by": "a:one",
        "asserted_at": "2026-06-27T18:40:00Z"
      }
    ]
}
`
	if got := read(t, p); got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
}

// The other triples of the list stay as they are, with keys and numbers that this
// version does not know.
func TestARatingKeepsTheOtherTriples(t *testing.T) {
	person := `{"namespace":"person", "key":"c_3f", "value":9007199254740993, "asserted_by":"b", "asserted_at":"2026-06-27T18:41:12Z", "sure": 0.10}`
	old := `{"schema":"loupe.assertions/1","asset_key":"xxh3:1111111111111111","media_filename":"clip.mov","assertions":[` +
		person + `, "a text", {"Namespace":"rating","Key":"value"}, {"note": "by hand", "namespace":"rating", "key":"value", "value": 1, "asserted_by":"b", "asserted_at":"2026-06-27T10:00:00Z","sure":0.50}]}`
	p := put(t, old)
	apply(t, p, rating(json.RawMessage("12345678901234567890"), "2026-06-27T18:40:00Z"))
	want := strings.Replace(old, `"value": 1, "asserted_by":"b", "asserted_at":"2026-06-27T10:00:00Z"`,
		`"value": 12345678901234567890, "asserted_by":"a:one", "asserted_at":"2026-06-27T18:40:00Z"`, 1)
	if got := read(t, p); got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
	apply(t, p, SidecarAssertion{Namespace: "pick", Key: "value", Value: "a<b>&c", AssertedBy: "a", AssertedAt: "2026-06-27T18:42:00Z"})
	want = strings.TrimSuffix(want, "]}") + `, {"namespace":"pick","key":"value","value":"a<b>&c","asserted_by":"a","asserted_at":"2026-06-27T18:42:00Z"}]}`
	if got := read(t, p); got != want {
		t.Errorf("after a new triple\n%s\nwant\n%s", got, want)
	}
}

// JuiceMount's own document gets the identity that it lacks and keeps its tag.
func TestOwnSidecarGetsItsIdentity(t *testing.T) {
	for name, c := range map[string]struct{ old, schema, asset, media string }{
		"null for a key":       {`{"schema":"logger.assertions/1","asset_key":null,"assertions":[]}`, AssertionSidecarSchema, "xxh3:2e9cf3ae98300fda", "clip.mov"},
		"no tag":               {`{"assertions":[]}`, "", "", ""},
		"an empty object":      {`{}`, "", "", ""},
		"legacy without a key": {`{"schema":"loupe.assertions/1","asset_key":"","media_filename":"old.mov","assertions":[],"later":1}`, AssertionSidecarSchemaLegacy, "xxh3:2e9cf3ae98300fda", "old.mov"},
		"complete":             {`{"schema":"logger.assertions/1","asset_key":"xxh3:1111111111111111","media_filename":"old.mov","assertions":[]}`, AssertionSidecarSchema, "xxh3:1111111111111111", "old.mov"},
	} {
		t.Run(name, func(t *testing.T) {
			p := put(t, c.old)
			apply(t, p, rating(4, "2026-06-27T18:40:00Z"))
			sc, ok, err := ReadAssertionSidecar(p)
			if !ok || err != nil {
				t.Fatal(ok, err)
			}
			want := &AssertionSidecar{c.schema, c.asset, c.media, []SidecarAssertion{rating(4.0, "2026-06-27T18:40:00Z")}}
			if !reflect.DeepEqual(sc, want) {
				t.Errorf("got %+v, want %+v\n%s", sc, want, read(t, p))
			}
		})
	}
}

// A file that is not a sidecar, or an older rating, changes nothing.
func TestAFileThatIsNotUnderstoodStays(t *testing.T) {
	for name, text := range map[string]string{
		"empty":             "",
		"cut off":           otherProgramsFile[:120],
		"a list":            `[1,2]`,
		"a text":            `"hello"`,
		"two documents":     `{"user":{}} {"user":{}}`,
		"assertions twice":  `{"assertions":[],"assertions":[]}`,
		"assertions object": `{"assertions":{"rating":4}}`,
		"assertions text":   `{"assertions":"none"}`,
		"starts with a BOM": "\ufeff{}",
	} {
		t.Run(name, func(t *testing.T) {
			p := put(t, text)
			res, err := applyToFile(p, "k", "clip.mov", rating(4, "2026-06-27T18:40:00Z"))
			if err == nil || res.Accepted {
				t.Errorf("result %+v, error %v; want an error", res, err)
			}
			if got := read(t, p); got != text {
				t.Errorf("the file is now %q", got)
			}
		})
	}
	p := put(t, otherProgramsFile)
	apply(t, p, rating(4, "2026-06-27T18:40:00Z"))
	before := read(t, p)
	for _, at := range []string{"2026-06-27T18:40:00Z", "2026-06-27T18:39:00Z"} {
		res, err := applyToFile(p, "k", "clip.mov", rating(1, at))
		if err != nil || res.Accepted || res.WinningAssertedAt != "2026-06-27T18:40:00Z" || read(t, p) != before {
			t.Errorf("an older rating: %+v %v\n%s", res, err, read(t, p))
		}
	}
}

// A client that did not hear the answer sends the same rating again: it is accepted, and
// the file stays as it is. Another value or person with that date is not the same.
func TestTheSameRatingAgain(t *testing.T) {
	const at = "2026-06-27T18:40:00Z"
	first := SidecarAssertion{Namespace: "rating", Key: "value", Value: json.RawMessage(`{"stars": 4, "of": 5}`), AssertedBy: "a", AssertedAt: at}
	text, _, err := EditAssertionSidecar([]byte(`{"notes": "n"}`), "", "clip.mov", first)
	if err != nil {
		t.Fatal(err)
	}
	for what, change := range map[string]func(*SidecarAssertion){
		"the same":           func(*SidecarAssertion) {},
		"other white space":  func(a *SidecarAssertion) { a.Value = json.RawMessage(`{"stars":4,"of":5}`) },
		"another value":      func(a *SidecarAssertion) { a.Value = json.RawMessage(`3`) },
		"another person":     func(a *SidecarAssertion) { a.AssertedBy = "b" },
		"the same, but late": func(a *SidecarAssertion) { a.AssertedAt = "2026-06-27T18:39:00Z" },
	} {
		again := first
		change(&again)
		now, res, err := EditAssertionSidecar(text, "", "clip.mov", again)
		same := what == "the same" || what == "other white space"
		if err != nil || now != nil || res.Accepted != same || res.WinningAssertedAt != at {
			t.Errorf("%s: %+v, %v, new text %s", what, res, err, now)
		}
	}
}

// Another program can leave two triples for one key. The newest one counts, and it is the
// one that changes.
func TestTwoTriplesForOneKey(t *testing.T) {
	const old = `{"assertions":[{"namespace":"rating","key":"value","value":1,"asserted_by":"a","asserted_at":"2026-06-27T18:00:00Z"},` +
		`{"namespace":"rating","key":"value","value":2,"asserted_by":"a","asserted_at":"2026-06-27T19:00:00Z"}]}`
	for at, want := range map[string]struct {
		value    string
		accepted bool
		winner   string
	}{
		"2026-06-27T18:00:00Z": {"1", false, "2026-06-27T19:00:00Z"}, // the very same as the older one
		"2026-06-27T19:00:00Z": {"2", true, "2026-06-27T19:00:00Z"},
		"2026-06-27T20:00:00Z": {"3", true, "2026-06-27T20:00:00Z"},
	} {
		text, res, err := EditAssertionSidecar([]byte(old), "", "clip.mov",
			SidecarAssertion{Namespace: "rating", Key: "value", Value: json.RawMessage(want.value), AssertedBy: "a", AssertedAt: at})
		if err != nil || res.Accepted != want.accepted || res.WinningAssertedAt != want.winner {
			t.Errorf("%s: %+v, %v", at, res, err)
		}
		if want.value == "3" && string(text) != strings.Replace(strings.Replace(old, `"value":2`, `"value":3`, 1), "19:00", "20:00", 1) {
			t.Errorf("the text is now %s", text)
		}
	}
}
