package appisolation

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// requireKey is stamped into the enclosing app bundle's Info.plist by
// scripts/build-app.sh when JM_REQUIRE_ISOLATION=1. A bundle built that way is
// a test/acceptance bundle: it must never run against the ordinary user's
// state, so a launch without a valid isolated namespace is refused.
const requireKey = "JMRequireIsolation"

// executablePath is replaced by tests; production uses os.Executable.
var executablePath = os.Executable

// bundleRequiresIsolation reports whether the app bundle that contains this
// executable (Contents/MacOS/<exe>, so ../Info.plist) demands isolation. A
// missing plist means this is not a bundled run and nothing is required. Any
// plist that mentions the key but does not say exactly `<false/>` requires
// isolation, including a malformed or binary one.
func bundleRequiresIsolation() (bool, error) {
	exe, err := executablePath()
	if err != nil {
		// Without the executable path the bundle cannot be inspected. Only a
		// bundled build can carry the key, so fail closed here too.
		return true, errors.New("cannot locate the app bundle to check its isolation requirement: " + err.Error())
	}
	data, err := os.ReadFile(filepath.Join(filepath.Dir(exe), "..", "Info.plist"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, errors.New("cannot read the app bundle Info.plist: " + err.Error())
	}
	if !bytes.Contains(data, []byte(requireKey)) {
		return false, nil
	}
	if explicitlyFalse(data) {
		return false, nil
	}
	return true, nil
}

// explicitlyFalse is true only for a well-formed XML plist whose top-level
// dictionary holds JMRequireIsolation with the value <false/>. Anything else,
// including a repeated key or the key nested deeper, is not accepted.
func explicitlyFalse(data []byte) bool {
	dec := xml.NewDecoder(bytes.NewReader(data))
	depth, found := 0, false
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return found
		}
		if err != nil {
			return false
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "dict", "array":
				depth++
			case "key":
				var name string
				if dec.DecodeElement(&name, &t) != nil {
					return false
				}
				if depth != 1 || name != requireKey {
					continue
				}
				if value, ok := nextElement(dec); !ok || value != "false" {
					return false
				}
				found = true
			}
		case xml.EndElement:
			if t.Name.Local == "dict" || t.Name.Local == "array" {
				depth--
			}
		}
	}
}

func nextElement(dec *xml.Decoder) (string, bool) {
	for {
		tok, err := dec.Token()
		if err != nil {
			return "", false
		}
		switch t := tok.(type) {
		case xml.StartElement:
			return t.Name.Local, true
		case xml.EndElement:
			return "", false
		}
	}
}
