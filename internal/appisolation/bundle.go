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

// executablePath and evalSymlinks are replaced by tests; production uses
// os.Executable and filepath.EvalSymlinks.
var (
	executablePath = os.Executable
	evalSymlinks   = filepath.EvalSymlinks
)

// bundleRequiresIsolation reports whether the app bundle that contains this
// executable (Contents/MacOS/<exe>, so ../Info.plist) demands isolation. A
// missing plist means this is not a bundled run and nothing is required. Any
// plist that mentions the key but does not say exactly `<false/>` requires
// isolation, including a malformed or binary one.
//
// On macOS os.Executable returns the path the process was started through, so a
// symlink outside the bundle would hide the plist. Both the raw path and its
// resolved target are checked; either one demanding isolation, or failing in
// any way other than "no such file", refuses.
func bundleRequiresIsolation() (bool, error) {
	exe, err := executablePath()
	if err != nil {
		// Without the executable path the bundle cannot be inspected. Only a
		// bundled build can carry the key, so fail closed here too.
		return true, errors.New("cannot locate the app bundle to check its isolation requirement: " + err.Error())
	}
	paths := []string{exe}
	resolved, err := evalSymlinks(exe)
	if err != nil {
		return true, errors.New("cannot resolve the executable path to check its isolation requirement: " + err.Error())
	}
	if resolved != exe {
		paths = append(paths, resolved)
	}
	for _, p := range paths {
		required, err := plistRequiresIsolation(filepath.Join(filepath.Dir(p), "..", "Info.plist"))
		if err != nil || required {
			return true, err
		}
	}
	return false, nil
}

func plistRequiresIsolation(path string) (bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, errors.New("cannot read the app bundle Info.plist: " + err.Error())
	}
	if !bytes.Contains(data, []byte(requireKey)) {
		return false, nil
	}
	return !explicitlyFalse(data), nil
}

// explicitlyFalse is true only for a well-formed XML plist (a single <plist>
// holding a single <dict>) whose top-level dictionary holds JMRequireIsolation
// exactly once with the value <false/> and nothing inside it. Anything else,
// including a repeated key, an array at the top, or the key nested deeper, is
// not accepted.
func explicitlyFalse(data []byte) bool {
	dec := xml.NewDecoder(bytes.NewReader(data))
	var stack []string
	roots, dicts, found := 0, 0, false
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return found && len(stack) == 0
		}
		if err != nil {
			return false
		}
		switch t := tok.(type) {
		case xml.StartElement:
			name := t.Name.Local
			switch len(stack) {
			case 0:
				if name != "plist" || roots > 0 {
					return false
				}
				roots++
			case 1:
				if name != "dict" || dicts > 0 {
					return false
				}
				dicts++
			case 2:
				if name == "key" {
					var key string
					if dec.DecodeElement(&key, &t) != nil {
						return false
					}
					if key != requireKey {
						continue
					}
					if found || !falseValue(dec) {
						return false
					}
					found = true
					continue
				}
			}
			stack = append(stack, name)
		case xml.EndElement:
			if len(stack) == 0 {
				return false
			}
			stack = stack[:len(stack)-1]
		}
	}
}

// falseValue consumes exactly `<false/>` (an empty element), allowing only
// whitespace and comments before it.
func falseValue(dec *xml.Decoder) bool {
	for {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		switch t := tok.(type) {
		case xml.Comment:
			continue
		case xml.CharData:
			if len(bytes.TrimSpace(t)) != 0 {
				return false
			}
		case xml.StartElement:
			if t.Name.Local != "false" {
				return false
			}
			end, err := dec.Token()
			if err != nil {
				return false
			}
			_, ok := end.(xml.EndElement)
			return ok
		default:
			return false
		}
	}
}
