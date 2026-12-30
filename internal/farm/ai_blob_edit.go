package farm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/lelanddutcher/juicemount/internal/derivatives"
)

// ai.logger.json / ai.loupe.json can carry keys from newer versions or other
// tools (and in the transitional state both files can coexist). Reading into a
// fixed Go struct and marshaling back strips every unknown key and alters
// numbers that float64 cannot hold; silently swallowing a read or parse error
// replaces a corrupt or unreadable bundle with an empty one.
//
// Following assertions_edit.go (SAVE-73), this file edits existing JSON text in
// place, splicing only the fields the transcript pass owns while leaving every
// other key and raw JSON value untouched, and fails closed on corrupt/unparsed
// inputs instead of clobbering the existing blob.

// ErrNotAIBlob reports that an existing AI blob is not a valid JSON document
// with the expected object structure.
var ErrNotAIBlob = errors.New("not a valid AI JSON document")

// ErrAIBlobCutOff reports that an existing AI blob is empty or truncated.
var ErrAIBlobCutOff = errors.New("AI JSON document is not whole")

func classifyJSONErr(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %w", ErrAIBlobCutOff, err)
	}
	return fmt.Errorf("%w: %w", ErrNotAIBlob, err)
}

func quoteJSONString(s string) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// setMemberRaw sets key name in JSON object text to the already-encoded JSON
// value raw. Existing occurrences are replaced in place; an absent key is
// appended matching the surrounding whitespace style.
func setMemberRaw(text []byte, name string, raw []byte) ([]byte, error) {
	items, closeAt, err := jsonItems(text, '{')
	if err != nil {
		return nil, err
	}
	found := false
	for _, it := range slices.Backward(items) {
		if it.name != name {
			continue
		}
		text, found = splice(text, it.value, it.end, raw), true
	}
	if found {
		return text, nil
	}
	quoted, err := quoteJSONString(name)
	if err != nil {
		return nil, err
	}
	at, lead, comma := closeAt, "", ""
	if n := len(items); n > 0 {
		at, lead, comma = items[n-1].end, items[n-1].lead, ","
	}
	colon := ":"
	if lead != "" {
		colon = ": "
	}
	ins := make([]byte, 0, len(comma)+len(lead)+len(quoted)+len(colon)+len(raw))
	ins = append(ins, comma...)
	ins = append(ins, lead...)
	ins = append(ins, quoted...)
	ins = append(ins, colon...)
	ins = append(ins, raw...)
	return splice(text, at, at, ins), nil
}

// deleteMember removes every occurrence of key name from JSON object text,
// keeping surrounding formatting and commas valid.
func deleteMember(text []byte, name string) ([]byte, error) {
	for {
		items, closeAt, err := jsonItems(text, '{')
		if err != nil {
			return nil, err
		}
		idx := -1
		for i := len(items) - 1; i >= 0; i-- {
			if items[i].name == name {
				idx = i
				break
			}
		}
		if idx < 0 {
			return text, nil
		}
		if len(items) == 1 {
			openAt := bytes.IndexByte(text, '{')
			text = splice(text, openAt+1, closeAt, nil)
			continue
		}
		if idx > 0 {
			text = splice(text, items[idx-1].end, items[idx].end, nil)
			continue
		}
		openAt := bytes.IndexByte(text, '{')
		relComma := bytes.IndexByte(text[items[0].end:], ',')
		if openAt < 0 || relComma < 0 {
			return nil, errors.New("malformed JSON object while removing key")
		}
		text = splice(text, openAt+1, items[0].end+relComma+1, nil)
	}
}

type parsedAIBlob struct {
	raw        []byte
	members    []jsonItem
	byName     map[string]jsonItem
	version    int
	hasSchema  bool
	mediaRaw   []byte // nil if absent or null
	mediaItems []jsonItem
	mediaMap   map[string]jsonItem
	aiRaw      []byte // nil if absent or null
	aiItems    []jsonItem
	aiMap      map[string]jsonItem
	sumRaw     []byte // nil if absent or null
	sumItems   []jsonItem
	sumMap     map[string]jsonItem
}

func isNullRaw(b []byte) bool {
	return string(bytes.TrimSpace(b)) == "null"
}

func parseAIBlob(raw []byte) (*parsedAIBlob, error) {
	members, _, err := jsonItems(raw, '{')
	if err != nil {
		return nil, classifyJSONErr(err)
	}
	p := &parsedAIBlob{
		raw:     raw,
		members: members,
		byName:  make(map[string]jsonItem, len(members)),
	}
	var loggerVer, legacyVer int
	for _, m := range members {
		if _, dup := p.byName[m.name]; dup {
			return nil, fmt.Errorf("%w: duplicate key %q", ErrNotAIBlob, m.name)
		}
		val := raw[m.value:m.end]
		switch m.name {
		case "logger_version":
			if !isNullRaw(val) {
				var v int
				if err := json.Unmarshal(val, &v); err != nil {
					return nil, fmt.Errorf("%w: invalid logger_version: %w", ErrNotAIBlob, err)
				}
				loggerVer = v
			}
		case "loupe_version":
			if !isNullRaw(val) {
				var v int
				if err := json.Unmarshal(val, &v); err != nil {
					return nil, fmt.Errorf("%w: invalid loupe_version: %w", ErrNotAIBlob, err)
				}
				legacyVer = v
			}
		case "schema_version":
			if !isNullRaw(val) {
				var s string
				if err := json.Unmarshal(val, &s); err != nil {
					return nil, fmt.Errorf("%w: invalid schema_version: %w", ErrNotAIBlob, err)
				}
				if s != "" {
					p.hasSchema = true
				}
			}
		case "indexed_at":
			if !isNullRaw(val) {
				var s string
				if err := json.Unmarshal(val, &s); err != nil {
					return nil, fmt.Errorf("%w: invalid indexed_at: %w", ErrNotAIBlob, err)
				}
			}
		case "media":
			if !isNullRaw(val) {
				items, _, err := jsonItems(val, '{')
				if err != nil {
					return nil, fmt.Errorf("%w: \"media\" must be an object: %w", ErrNotAIBlob, err)
				}
				p.mediaRaw = val
				p.mediaItems = items
				p.mediaMap = make(map[string]jsonItem, len(items))
				for _, mi := range items {
					if _, dup := p.mediaMap[mi.name]; dup {
						return nil, fmt.Errorf("%w: duplicate \"media\" key %q", ErrNotAIBlob, mi.name)
					}
					p.mediaMap[mi.name] = mi
				}
			}
		case "ai":
			if !isNullRaw(val) {
				items, _, err := jsonItems(val, '{')
				if err != nil {
					return nil, fmt.Errorf("%w: \"ai\" must be an object: %w", ErrNotAIBlob, err)
				}
				p.aiRaw = val
				p.aiItems = items
				p.aiMap = make(map[string]jsonItem, len(items))
				for _, ai := range items {
					if _, dup := p.aiMap[ai.name]; dup {
						return nil, fmt.Errorf("%w: duplicate \"ai\" key %q", ErrNotAIBlob, ai.name)
					}
					aval := val[ai.value:ai.end]
					switch ai.name {
					case "image_embedding_global":
						if !isNullRaw(aval) {
							var s string
							if err := json.Unmarshal(aval, &s); err != nil {
								return nil, fmt.Errorf("%w: invalid \"image_embedding_global\": %w", ErrNotAIBlob, err)
							}
						}
					case "ai_provider_summary":
						if !isNullRaw(aval) {
							sitems, _, err := jsonItems(aval, '{')
							if err != nil {
								return nil, fmt.Errorf("%w: \"ai_provider_summary\" must be an object: %w", ErrNotAIBlob, err)
							}
							p.sumRaw = aval
							p.sumItems = sitems
							p.sumMap = make(map[string]jsonItem, len(sitems))
							for _, si := range sitems {
								if _, dup := p.sumMap[si.name]; dup {
									return nil, fmt.Errorf("%w: duplicate \"ai_provider_summary\" key %q", ErrNotAIBlob, si.name)
								}
								sval := aval[si.value:si.end]
								if !isNullRaw(sval) {
									var s string
									if err := json.Unmarshal(sval, &s); err != nil {
										return nil, fmt.Errorf("%w: invalid ai_provider_summary[%q]: %w", ErrNotAIBlob, si.name, err)
									}
								}
								p.sumMap[si.name] = si
							}
						}
					case "faces":
						if !isNullRaw(aval) {
							if _, _, err := jsonItems(aval, '['); err != nil {
								return nil, fmt.Errorf("%w: \"faces\" must be an array: %w", ErrNotAIBlob, err)
							}
							var faces []LoupeFace
							if err := json.Unmarshal(aval, &faces); err != nil {
								return nil, fmt.Errorf("%w: invalid \"faces\": %w", ErrNotAIBlob, err)
							}
						}
					case "scene_embeddings":
						if !isNullRaw(aval) {
							if _, _, err := jsonItems(aval, '['); err != nil {
								return nil, fmt.Errorf("%w: \"scene_embeddings\" must be an array: %w", ErrNotAIBlob, err)
							}
							var scenes []LoupeScene
							if err := json.Unmarshal(aval, &scenes); err != nil {
								return nil, fmt.Errorf("%w: invalid \"scene_embeddings\": %w", ErrNotAIBlob, err)
							}
						}
					}
					p.aiMap[ai.name] = ai
				}
			}
		}
		p.byName[m.name] = m
	}
	p.version = loggerVer
	if p.version == 0 {
		p.version = legacyVer
	}
	return p, nil
}

func isEmptyArrayRaw(raw []byte) bool {
	if isNullRaw(raw) {
		return true
	}
	items, _, err := jsonItems(raw, '[')
	return err == nil && len(items) == 0
}

func isKnownEnvelopeKey(k string) bool {
	switch k {
	case "logger_version", "loupe_version", "schema_version", "indexed_at", "media", "ai":
		return true
	}
	return false
}

func isKnownMediaKey(k string) bool {
	switch k {
	case "filename", "type", "codec", "duration_ms", "width", "height", "fps", "color_space", "log_format", "hash_xxh3":
		return true
	}
	return false
}

// editAIBlob produces the updated AI blob JSON for targetName (either
// derivatives.AIBlobName or derivatives.AIBlobNameLegacy) by merging any
// existing legacy/current blobs in place without dropping unknown keys,
// high-precision numbers, or other AI sub-kinds.
//
// When both legacyRaw and currentRaw are nil, a fresh LoupeJSON document is
// emitted. When either exists, it MUST parse cleanly as a JSON object with
// valid media/ai shapes; corrupt or truncated input returns an error instead of
// clobbering the existing blob with an empty bundle.
func editAIBlob(legacyRaw, currentRaw []byte, targetName string, media LoupeMedia, tr *LoupeTranscript, indexedAt string) ([]byte, error) {
	if legacyRaw == nil && currentRaw == nil {
		doc := &LoupeJSON{
			LoggerVersion: 1,
			SchemaVersion: "1.0",
			IndexedAt:     indexedAt,
			Media:         media,
			AI: &LoupeAI{
				Transcript:        tr,
				AIProviderSummary: map[string]string{"transcript": tr.Model},
			},
		}
		doc.SetVersionKeyForBlob(targetName)
		var b bytes.Buffer
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		if err := enc.Encode(doc); err != nil {
			return nil, err
		}
		return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
	}

	var legacyParsed, currentParsed *parsedAIBlob
	var err error
	if legacyRaw != nil {
		if legacyParsed, err = parseAIBlob(legacyRaw); err != nil {
			return nil, fmt.Errorf("%s: %w", derivatives.AIBlobNameLegacy, err)
		}
	}
	if currentRaw != nil {
		if currentParsed, err = parseAIBlob(currentRaw); err != nil {
			return nil, fmt.Errorf("%s: %w", derivatives.AIBlobName, err)
		}
	}

	// Pick the primary document to edit in place (matching targetName), and the
	// optional secondary document whose non-conflicting fields merge in.
	var primary, secondary *parsedAIBlob
	if targetName == derivatives.AIBlobNameLegacy {
		primary, secondary = legacyParsed, currentParsed
	} else {
		primary, secondary = currentParsed, legacyParsed
	}
	if primary == nil {
		primary, secondary = secondary, nil
	}

	out := append([]byte(nil), primary.raw...)

	// 1. Merge top-level unknown keys from secondary (if both files existed).
	if secondary != nil {
		for _, m := range secondary.members {
			if isKnownEnvelopeKey(m.name) {
				continue
			}
			if _, exists := primary.byName[m.name]; !exists {
				out, err = setMemberRaw(out, m.name, secondary.raw[m.value:m.end])
				if err != nil {
					return nil, err
				}
			}
		}
	}

	// 2. Keep envelope version key consistent with targetName (legacy filename
	// => loupe_version; current filename => logger_version), preserving an
	// existing positive version number.
	ver := primary.version
	if ver == 0 && secondary != nil {
		ver = secondary.version
	}
	if ver <= 0 {
		ver = 1
	}
	wantVerKey, dropVerKey := "logger_version", "loupe_version"
	if targetName == derivatives.AIBlobNameLegacy {
		wantVerKey, dropVerKey = "loupe_version", "logger_version"
	}
	if out, err = deleteMember(out, dropVerKey); err != nil {
		return nil, err
	}
	if out, err = setMember(out, wantVerKey, ver); err != nil {
		return nil, err
	}

	// 3. Preserve existing non-empty schema_version; seed "1.0" only when absent.
	if !primary.hasSchema {
		if secondary != nil && secondary.hasSchema {
			m := secondary.byName["schema_version"]
			if out, err = setMemberRaw(out, "schema_version", secondary.raw[m.value:m.end]); err != nil {
				return nil, err
			}
		} else {
			if out, err = setMember(out, "schema_version", "1.0"); err != nil {
				return nil, err
			}
		}
	}

	// 4. Update indexed_at.
	if out, err = setMember(out, "indexed_at", indexedAt); err != nil {
		return nil, err
	}

	// 5. Update media block (Rule B: every known field emitted, explicit null
	// when absent), preserving any unknown extension keys inside media.
	mediaText, err := buildUpdatedMediaJSON(primary, secondary, media)
	if err != nil {
		return nil, err
	}
	if mediaText != nil {
		if out, err = setMemberRaw(out, "media", mediaText); err != nil {
			return nil, err
		}
	} else {
		if out, err = setMember(out, "media", media); err != nil {
			return nil, err
		}
	}

	// 6. Merge & update ai block, preserving existing sub-kinds and unknown keys.
	aiText, err := buildUpdatedAIJSON(primary, secondary, tr)
	if err != nil {
		return nil, err
	}
	if aiText != nil {
		if out, err = setMemberRaw(out, "ai", aiText); err != nil {
			return nil, err
		}
	} else {
		freshAI := &LoupeAI{
			Transcript:        tr,
			AIProviderSummary: map[string]string{"transcript": tr.Model},
		}
		if out, err = setMember(out, "ai", freshAI); err != nil {
			return nil, err
		}
	}

	if !json.Valid(out) {
		return nil, fmt.Errorf("%w: edited output is not valid JSON", ErrNotAIBlob)
	}
	var check LoupeJSON
	if err := json.Unmarshal(out, &check); err != nil {
		return nil, fmt.Errorf("%w: edited output is not a valid LoupeJSON: %w", ErrNotAIBlob, err)
	}
	return out, nil
}

// buildUpdatedMediaJSON returns edited raw JSON for the media object when an
// existing media object is present in primary or secondary (so unknown keys
// inside media survive byte-for-byte), or nil when neither had a media object.
func buildUpdatedMediaJSON(primary, secondary *parsedAIBlob, media LoupeMedia) ([]byte, error) {
	var base []byte
	var existing map[string]jsonItem
	switch {
	case primary.mediaRaw != nil:
		base = append([]byte(nil), primary.mediaRaw...)
		existing = primary.mediaMap
	case secondary != nil && secondary.mediaRaw != nil:
		base = append([]byte(nil), secondary.mediaRaw...)
		existing = secondary.mediaMap
	default:
		return nil, nil
	}

	// Carry over unknown media keys from secondary if primary had a media object.
	if primary.mediaRaw != nil && secondary != nil && secondary.mediaRaw != nil {
		for _, m := range secondary.mediaItems {
			if isKnownMediaKey(m.name) {
				continue
			}
			if _, ok := existing[m.name]; !ok {
				var err error
				base, err = setMemberRaw(base, m.name, secondary.mediaRaw[m.value:m.end])
				if err != nil {
					return nil, err
				}
			}
		}
	}

	fields := []struct {
		name  string
		value any
	}{
		{"filename", media.Filename},
		{"type", media.Type},
		{"codec", media.Codec},
		{"duration_ms", media.DurationMs},
		{"width", media.Width},
		{"height", media.Height},
		{"fps", media.FPS},
		{"color_space", media.ColorSpace},
		{"log_format", media.LogFormat},
		{"hash_xxh3", media.HashXXH3},
	}
	var err error
	for _, f := range fields {
		if base, err = setMember(base, f.name, f.value); err != nil {
			return nil, err
		}
	}
	return base, nil
}

// buildUpdatedAIJSON returns edited raw JSON for the ai object when primary or
// secondary already has an ai object, merging non-conflicting sub-kinds,
// provider summaries, and unknown keys from secondary into primary before
// setting the new transcript. Returns nil when neither has an ai object.
func buildUpdatedAIJSON(primary, secondary *parsedAIBlob, tr *LoupeTranscript) ([]byte, error) {
	var base []byte
	var pMap map[string]jsonItem
	var pSumRaw []byte
	var pSumMap map[string]jsonItem
	var mergeFrom *parsedAIBlob

	switch {
	case primary.aiRaw != nil:
		base = append([]byte(nil), primary.aiRaw...)
		pMap = primary.aiMap
		pSumRaw = primary.sumRaw
		pSumMap = primary.sumMap
		if secondary != nil && secondary.aiRaw != nil {
			mergeFrom = secondary
		}
	case secondary != nil && secondary.aiRaw != nil:
		base = append([]byte(nil), secondary.aiRaw...)
		pMap = secondary.aiMap
		pSumRaw = secondary.sumRaw
		pSumMap = secondary.sumMap
	default:
		return nil, nil
	}

	var err error
	// Merge sub-kinds and unknown keys from secondary into primary's ai object.
	if mergeFrom != nil {
		for _, m := range mergeFrom.aiItems {
			if m.name == "transcript" || m.name == "ai_provider_summary" {
				continue
			}
			secVal := mergeFrom.aiRaw[m.value:m.end]
			if isNullRaw(secVal) {
				continue
			}
			cur, hasCur := pMap[m.name]
			var curVal []byte
			if hasCur {
				curVal = primary.aiRaw[cur.value:cur.end]
			}
			shouldTake := false
			switch m.name {
			case "scene_embeddings", "faces":
				shouldTake = !isEmptyArrayRaw(secVal) && (!hasCur || isEmptyArrayRaw(curVal))
			default:
				shouldTake = !hasCur || isNullRaw(curVal)
			}
			if shouldTake {
				if base, err = setMemberRaw(base, m.name, secVal); err != nil {
					return nil, err
				}
			}
		}
	}

	// Ensure Path-A completeness: emit explicit null for absent standard keys
	// without overwriting any existing value.
	itemsNow, _, err := jsonItems(base, '{')
	if err != nil {
		return nil, err
	}
	present := make(map[string]bool, len(itemsNow))
	for _, it := range itemsNow {
		present[it.name] = true
	}
	for _, stdKey := range []string{"image_embedding_global", "scene_embeddings", "faces"} {
		if !present[stdKey] {
			if base, err = setMember(base, stdKey, nil); err != nil {
				return nil, err
			}
		}
	}

	// Set the newly generated transcript.
	if base, err = setMember(base, "transcript", tr); err != nil {
		return nil, err
	}

	// Merge and update ai_provider_summary, preserving all other entries.
	var sumText []byte
	switch {
	case pSumRaw != nil:
		sumText = append([]byte(nil), pSumRaw...)
		if mergeFrom != nil && mergeFrom.sumRaw != nil {
			for _, sm := range mergeFrom.sumItems {
				if sm.name == "transcript" {
					continue
				}
				secVal := mergeFrom.sumRaw[sm.value:sm.end]
				if cur, ok := pSumMap[sm.name]; !ok || isNullRaw(pSumRaw[cur.value:cur.end]) {
					if sumText, err = setMemberRaw(sumText, sm.name, secVal); err != nil {
						return nil, err
					}
				}
			}
		}
		if sumText, err = setMember(sumText, "transcript", tr.Model); err != nil {
			return nil, err
		}
		if base, err = setMemberRaw(base, "ai_provider_summary", sumText); err != nil {
			return nil, err
		}
	case mergeFrom != nil && mergeFrom.sumRaw != nil:
		sumText = append([]byte(nil), mergeFrom.sumRaw...)
		if sumText, err = setMember(sumText, "transcript", tr.Model); err != nil {
			return nil, err
		}
		if base, err = setMemberRaw(base, "ai_provider_summary", sumText); err != nil {
			return nil, err
		}
	default:
		if base, err = setMember(base, "ai_provider_summary", map[string]string{"transcript": tr.Model}); err != nil {
			return nil, err
		}
	}

	return base, nil
}

// readExistingAIBlobAt reads name through the verified derivative directory
// descriptor. It returns (nil, false, nil) ONLY when the file does not exist;
// symlinks, non-regular files, permission/IO errors, and oversize blobs return
// an error so callers never silently overwrite an existing file.
func readExistingAIBlobAt(dir *os.File, name string) ([]byte, bool, error) {
	fh, err := derivatives.OpenRegularAt(dir, name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(fh, maxAIBlobBytes+1))
	closeErr := fh.Close()
	if readErr != nil {
		return nil, true, readErr
	}
	if closeErr != nil {
		return nil, true, closeErr
	}
	if len(raw) > maxAIBlobBytes {
		return nil, true, fmt.Errorf("AI blob %q exceeds maximum size (%d bytes)", name, maxAIBlobBytes)
	}
	return raw, true, nil
}

// readExistingAIBlobUnder is the mount-anchored counterpart for callers that do
// not already hold an open derivative directory descriptor.
func readExistingAIBlobUnder(mount, blobRel string) ([]byte, bool, error) {
	fh, err := derivatives.OpenRegularUnder(mount, blobRel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(fh, maxAIBlobBytes+1))
	closeErr := fh.Close()
	if readErr != nil {
		return nil, true, readErr
	}
	if closeErr != nil {
		return nil, true, closeErr
	}
	if len(raw) > maxAIBlobBytes {
		return nil, true, fmt.Errorf("AI blob %q exceeds maximum size (%d bytes)", blobRel, maxAIBlobBytes)
	}
	return raw, true, nil
}
