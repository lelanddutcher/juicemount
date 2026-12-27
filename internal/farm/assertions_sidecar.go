package farm

// JM-ASSERT (#51) — the portable `<media>.loupe.json` assertion sidecar
// (ASSERTIONS_SIDECAR.md). This file IS the source of truth for an asset's human
// metadata (ratings, person names, a deliberate log-profile pick): an ordinary
// JSON file next to the media (same dir, name = media basename + `.loupe.json`),
// so the truth travels with the bytes on any cross-volume / SMB / USB copy and is
// readable by a second client with no JuiceMount in the path. JuiceMount's Tier-B
// `assertions` table is a REBUILDABLE INDEX over these sidecars, never the silo.
//
// The writer here is LWW + merge-not-clobber: it reads the existing sidecar,
// applies one incoming triple under last-writer-wins per (namespace,key), and
// writes the result atomically (temp + fsync + rename) so a concurrent reader
// never sees a torn file. JuiceMount is not the only writer of this file: other
// programs keep their own keys in it. So the writer changes the text of the one
// triple and copies every other byte (assertions_edit.go). A retract
// (value:null) is recorded (the triple is kept with value null + the newer
// asserted_at) rather than deleting the line, so the un-assert is itself durable.
// An asset whose only assertion is retracted still has a sidecar (the contract's
// retract fixture); an asset with NO assertions ever has NO sidecar.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"regexp"
	"strings"
	"sync"
)

// The versioned shape tag inside every assertion sidecar. Mirrors the `schema`
// enum in assertions-sidecar.schema.json.
//
// WIRE-TERM CUTOVER, phase 2 (2026-08-03). The consumer initially advised
// AGAINST renaming this const (high blast radius, no user-visible value), then
// reversed once contract_version moved to 2: the v2 bump IS the migration
// window, and doing it in any other release would buy a second one. The schema
// const was therefore widened to an enum accepting both spellings, and both
// sides move in lockstep with the legacy tag readable indefinitely.
//
// WRITE RULE — deliberately conservative, and NOT simply "always stamp the new
// tag". An existing sidecar KEEPS whatever tag it already carries; only a
// freshly-created sidecar gets the new one. Flipping the tag inside a file that
// a shipped reader is already reading is exactly the failure we hit hours
// earlier with `logger_version` in a legacy-named blob: the file name stayed
// familiar, the contents stopped parsing, and the consumer's `try?` swallowed
// it. Renaming a file and rewriting a tag inside it are two different
// migrations; this one only ever applies to new files.
const (
	AssertionSidecarSchema       = "logger.assertions/1"
	AssertionSidecarSchemaLegacy = "loupe.assertions/1"
)

// SidecarAssertion is one triple in the sidecar — the verbatim JM-ASSERT wire
// shape (assertions-sidecar.schema.json#/$defs/assertion). Value is `any` so it
// round-trips string|number|bool|null (null == retract). A caller that has the
// value as JSON text passes json.RawMessage: a number of more than 15 digits does
// not survive a trip through float64.
type SidecarAssertion struct {
	Namespace  string `json:"namespace"`
	Key        string `json:"key"`
	Value      any    `json:"value"`
	AssertedBy string `json:"asserted_by"`
	AssertedAt string `json:"asserted_at"`
}

// AssertionSidecar is what JuiceMount knows of the on-disk document. The file can
// hold more (the schema allows other keys), so this struct is for a READER and for
// a new file. Never write it over an existing file: that drops every other key.
type AssertionSidecar struct {
	Schema        string             `json:"schema"`
	AssetKey      string             `json:"asset_key"`
	MediaFilename string             `json:"media_filename"`
	Assertions    []SidecarAssertion `json:"assertions"`
}

// ReadAssertionSidecar loads + parses a sidecar. (false, nil) when no sidecar
// exists (the normal "asset has no assertions" case); an error only on a present
// but unreadable/corrupt file.
func ReadAssertionSidecar(path string) (*AssertionSidecar, bool, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var sc AssertionSidecar
	if err := json.Unmarshal(raw, &sc); err != nil {
		return nil, false, err
	}
	return &sc, true, nil
}

// ApplyAssertionResult reports what an ApplyAssertion did, so the index write and
// the HTTP response stay consistent with the sidecar.
type ApplyAssertionResult struct {
	Accepted          bool   // true when the incoming triple won LWW + the sidecar was (re)written
	WinningAssertedAt string // asserted_at of whoever now holds the (namespace,key) slot
}

// errSidecarChanged: another program wrote the sidecar between our look and our
// rename.
var errSidecarChanged = errors.New("the sidecar changed while it was updated")

// sidecarLocks lets one change of a sidecar finish before the next one looks at
// the same file. Without it two requests at one moment both start from the old
// text, and the second rename removes the first change.
var sidecarLocks [64]sync.Mutex

func sidecarLock(path string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(path))
	return &sidecarLocks[h.Sum32()%uint32(len(sidecarLocks))]
}

// beforeSidecarCommit is a test hook: it runs when the new text is on disk and the
// last look has not happened yet.
var beforeSidecarCommit = func(path string) {}

// ApplyAssertion applies one incoming triple to the sidecar at sidecarPath under
// last-writer-wins, writing the result atomically on accept. Everything else in
// the file stays as it is, byte for byte, also what JuiceMount does not know.
// assetKey + mediaFilename seed a freshly-created sidecar. On a reject-stale
// (incoming asserted_at <= the stored winner for the same namespace,key) the file
// is left byte-unchanged and Accepted=false is returned with the stored winner's
// asserted_at. A file that this code cannot read as a sidecar is an error and
// stays as it is.
func ApplyAssertion(sidecarPath, assetKey, mediaFilename string, incoming SidecarAssertion) (ApplyAssertionResult, error) {
	lock := sidecarLock(sidecarPath)
	lock.Lock()
	defer lock.Unlock()
	var res ApplyAssertionResult
	var err error
	for try := 0; try < 5; try++ {
		res, err = applyAssertionOnce(sidecarPath, assetKey, mediaFilename, incoming)
		if !errors.Is(err, errSidecarChanged) {
			break
		}
	}
	return res, err
}

func applyAssertionOnce(sidecarPath, assetKey, mediaFilename string, incoming SidecarAssertion) (ApplyAssertionResult, error) {
	perm := os.FileMode(0o644)
	old, err := os.ReadFile(sidecarPath)
	exists := err == nil
	var text []byte
	switch {
	case exists:
		fi, serr := os.Stat(sidecarPath)
		if serr != nil {
			return ApplyAssertionResult{}, serr
		}
		perm = fi.Mode().Perm()
		var winner string
		text, winner, err = editAssertion(old, assetKey, mediaFilename, incoming)
		if err != nil {
			return ApplyAssertionResult{}, fmt.Errorf("%s stays as it is: %w", sidecarPath, err)
		}
		if text == nil {
			return ApplyAssertionResult{Accepted: false, WinningAssertedAt: winner}, nil
		}
	case errors.Is(err, os.ErrNotExist):
		text, err = json.MarshalIndent(AssertionSidecar{
			Schema:        AssertionSidecarSchema,
			AssetKey:      assetKey,
			MediaFilename: mediaFilename,
			Assertions:    []SidecarAssertion{incoming},
		}, "", "  ")
		if err != nil {
			return ApplyAssertionResult{}, err
		}
		text = append(text, '\n')
	default:
		return ApplyAssertionResult{}, err
	}

	// The write to a NAS takes many milliseconds. Another program can save the
	// same file in that time, so look again just before the rename.
	unchanged := func() error {
		beforeSidecarCommit(sidecarPath)
		now, err := os.ReadFile(sidecarPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if (err == nil) != exists || !bytes.Equal(now, old) {
			return errSidecarChanged
		}
		return nil
	}
	if err := atomicWriteFileIf(sidecarPath, text, perm, unchanged); err != nil {
		return ApplyAssertionResult{}, err
	}
	return ApplyAssertionResult{Accepted: true, WinningAssertedAt: incoming.AssertedAt}, nil
}

// Portable per-file assertion sidecar suffixes.
//
// WIRE-TERM CUTOVER (2026-08-03). The consumer renamed the on-share per-file
// sidecar to `<media>.logger.json` on 2026-07-14 (CONSUMER_STATUS 07-18 §1) and
// stopped reading `.loupe.json`; the shared spec was not updated at the time, so
// the farm kept writing the old name and the two sides silently diverged. The
// founder's 2026-08-03 ruling is to unify on `logger`: we now WRITE
// AssertionSidecarSuffix and READ BOTH.
const (
	AssertionSidecarSuffix       = ".logger.json"
	AssertionSidecarSuffixLegacy = ".loupe.json"
)

// AssertionSidecarPath returns the sidecar path to USE for a media file.
//
// Dual-read: if a legacy `<media>.loupe.json` exists and the post-cutover
// `<media>.logger.json` does not, the legacy path is returned so a read-merge-
// write updates the file that is actually there instead of silently starting an
// empty one beside it and stranding the user's existing ratings/names. Once the
// new name exists it always wins. A media file with no sidecar yet gets the new
// name.
func AssertionSidecarPath(mediaPath string) string {
	newPath := mediaPath + AssertionSidecarSuffix
	if _, err := os.Stat(newPath); err == nil {
		return newPath
	}
	legacy := mediaPath + AssertionSidecarSuffixLegacy
	if _, err := os.Stat(legacy); err == nil {
		return legacy
	}
	return newPath
}

// IsAssertionSidecarName reports whether name is a portable assertion sidecar,
// under either the post-cutover or the legacy suffix.
//
// FARM-1 (CONSUMER_STATUS 2026-08-03): sub-clip children are named
// `<parent>.v-<8hex>.logger.json` and MUST classify as sidecars. Suffix matching
// handles that natively — there is no assumption about how many `.` precede
// `logger`. A child is NEVER the parent's whole-clip sidecar: its fields
// describe a range, so callers pairing a sidecar to media must use
// AssertionSidecarMedia, which strips the `.v-<hex>` infix.
func IsAssertionSidecarName(name string) bool {
	return strings.HasSuffix(name, AssertionSidecarSuffix) ||
		strings.HasSuffix(name, AssertionSidecarSuffixLegacy)
}

// subClipInfix matches the sub-clip child marker `.v-<8hex>` immediately before
// the sidecar suffix.
var subClipInfix = regexp.MustCompile(`\.v-[0-9a-fA-F]{8}$`)

// AssertionSidecarMedia maps a sidecar filename back to the media filename it
// belongs to, and reports whether it is a sub-clip child.
//
// `C0012.MXF.logger.json`             -> ("C0012.MXF", false)
// `C0012.MXF.v-a1b2c3d4.logger.json`  -> ("C0012.MXF", true)
// `C0012.MXF.loupe.json`  (legacy)    -> ("C0012.MXF", false)
//
// This is the name-keyed join DB-4 asks for: a `.v-` child belongs to the same
// media as its parent's sidecar. ok=false when name is not a sidecar at all.
func AssertionSidecarMedia(name string) (media string, isSubClip, ok bool) {
	switch {
	case strings.HasSuffix(name, AssertionSidecarSuffix):
		media = strings.TrimSuffix(name, AssertionSidecarSuffix)
	case strings.HasSuffix(name, AssertionSidecarSuffixLegacy):
		media = strings.TrimSuffix(name, AssertionSidecarSuffixLegacy)
	default:
		return "", false, false
	}
	if trimmed := subClipInfix.ReplaceAllString(media, ""); trimmed != media {
		return trimmed, true, true
	}
	return media, false, true
}
