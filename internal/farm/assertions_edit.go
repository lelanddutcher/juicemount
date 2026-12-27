package farm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// The sidecar belongs to more than one program. A program that reads it into its
// own struct and writes the struct back removes every key that the struct does not
// have, and changes every number that float64 cannot hold. So this file never
// writes the document again: it finds the place of one value in the text and
// changes the bytes there.

// jsonItem is one member of an object or one element of a list, by its place in
// the text.
type jsonItem struct {
	name  string // the member's name; empty in a list
	lead  string // the white space before it
	value int    // offset of the first byte of the value
	end   int    // offset after the last byte of the value
}

// jsonItems finds the members of the object (open '{') or the elements of the list
// (open '[') that text holds. closeAt is the offset of the closing bracket.
func jsonItems(text []byte, open json.Delim) (items []jsonItem, closeAt int, err error) {
	dec := json.NewDecoder(bytes.NewReader(text))
	first, err := dec.Token()
	if err != nil {
		return nil, 0, err
	}
	if first != open {
		return nil, 0, fmt.Errorf("expected %v, found %v", open, first)
	}
	from := int(dec.InputOffset()) // after the bracket or the value before; More skips white space
	for dec.More() {
		var it jsonItem
		if open == '{' {
			name, err := dec.Token()
			if err != nil {
				return nil, 0, err
			}
			it.name = name.(string)
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, 0, err
		}
		it.end = int(dec.InputOffset())
		it.value = it.end - len(raw)
		gap := string(text[from:it.value])
		if len(items) > 0 {
			_, gap, _ = strings.Cut(gap, ",")
		}
		it.lead = gap[:len(gap)-len(strings.TrimLeft(gap, " \t\r\n"))]
		items = append(items, it)
		from = it.end
	}
	if _, err := dec.Token(); err != nil {
		return nil, 0, err
	}
	closeAt = int(dec.InputOffset()) - 1
	if _, err := dec.Token(); err != io.EOF {
		return nil, 0, errors.New("there is more text after the document")
	}
	return items, closeAt, nil
}

// splice returns text with the bytes [from,to) replaced.
func splice(text []byte, from, to int, with []byte) []byte {
	out := make([]byte, 0, len(text)-(to-from)+len(with))
	out = append(out, text[:from]...)
	out = append(out, with...)
	return append(out, text[to:]...)
}

// likeNeighbour writes v in the style of an item that has this white space before
// it: over several lines when the items are on their own lines, else on one line.
func likeNeighbour(v any, lead string) ([]byte, error) {
	if nl := strings.LastIndexByte(lead, '\n'); nl >= 0 {
		return json.MarshalIndent(v, lead[nl+1:], "  ")
	}
	return json.Marshal(v)
}

// setMember gives the object in text the member name. A member that is there gets
// the new value in its place; a new one goes to the end.
func setMember(text []byte, name string, v any) ([]byte, error) {
	items, closeAt, err := jsonItems(text, '{')
	if err != nil {
		return nil, err
	}
	for _, it := range items {
		if it.name == name {
			b, err := likeNeighbour(v, it.lead)
			if err != nil {
				return nil, err
			}
			return splice(text, it.value, it.end, b), nil
		}
	}
	at, lead, comma := closeAt, "", ""
	if n := len(items); n > 0 {
		at, lead, comma = items[n-1].end, items[n-1].lead, ","
	}
	b, err := likeNeighbour(v, lead)
	if err != nil {
		return nil, err
	}
	colon := ":"
	if lead != "" {
		colon = ": "
	}
	return splice(text, at, at, []byte(comma+lead+`"`+name+`"`+colon+string(b))), nil
}

// editAssertion returns the document old with the triple in applied. A nil text
// means that the stored triple is as new or newer; winner is its asserted_at.
// Only the text of that one triple changes. A document that is JuiceMount's own
// also gets the identity fields that it lacks.
func editAssertion(old []byte, assetKey, mediaFilename string, in SidecarAssertion) (text []byte, winner string, err error) {
	members, _, err := jsonItems(old, '{')
	if err != nil {
		return nil, "", err
	}
	var list *jsonItem
	fields := map[string]string{} // the text members that we know; "" when absent
	ours := true
	for i, m := range members {
		switch m.name {
		case "assertions":
			if list != nil {
				return nil, "", errors.New(`the document has "assertions" two times`)
			}
			list = &members[i]
		case "schema", "asset_key", "media_filename":
			var s string
			if json.Unmarshal(old[m.value:m.end], &s) != nil {
				ours = false
			}
			fields[m.name] = s
		default:
			ours = false
		}
	}
	// The tag says that the document is ours, also when it has keys that a later
	// version added.
	switch fields["schema"] {
	case AssertionSidecarSchema, AssertionSidecarSchemaLegacy:
		ours = true
	case "":
	default:
		ours = false
	}

	if list == nil || string(old[list.value:list.end]) == "null" {
		text, err = setMember(old, "assertions", []SidecarAssertion{in})
	} else {
		var edited []byte
		edited, winner, err = editList(old[list.value:list.end], list.lead, in)
		if err == nil && edited == nil {
			return nil, winner, nil
		}
		text = splice(old, list.value, list.end, edited)
	}
	if err != nil {
		return nil, "", err
	}
	if ours {
		// Fill ONLY when absent. This is load-bearing since the tag was unified
		// (2026-08-03): an existing sidecar carrying the legacy
		// "loupe.assertions/1" keeps it, because rewriting the tag inside a file a
		// shipped reader already parses is a silent break, not a migration.
		for _, f := range []struct{ name, value string }{
			{"schema", AssertionSidecarSchema},
			{"asset_key", assetKey}, // path fallback → content hash
			{"media_filename", mediaFilename},
		} {
			if fields[f.name] == "" {
				if text, err = setMember(text, f.name, f.value); err != nil {
					return nil, "", err
				}
			}
		}
	}
	if !json.Valid(text) {
		return nil, "", errors.New("the edit did not give valid JSON")
	}
	return text, in.AssertedAt, nil
}

// editList applies in to the text of the assertions list. A nil result means that
// the stored triple is as new or newer. lead is the white space before the list's
// own member.
func editList(list []byte, lead string, in SidecarAssertion) (text []byte, winner string, err error) {
	items, _, err := jsonItems(list, '[')
	if err != nil {
		return nil, "", fmt.Errorf(`"assertions" is not a list: %w`, err)
	}
	for _, it := range items {
		var have struct {
			Namespace  string `json:"namespace"`
			Key        string `json:"key"`
			AssertedAt string `json:"asserted_at"`
		}
		if json.Unmarshal(list[it.value:it.end], &have) != nil ||
			have.Namespace != in.Namespace || have.Key != in.Key {
			continue
		}
		if in.AssertedAt <= have.AssertedAt {
			return nil, have.AssertedAt, nil
		}
		b, err := likeNeighbour(in, it.lead)
		if err != nil {
			return nil, "", err
		}
		return splice(list, it.value, it.end, b), in.AssertedAt, nil // a retract stays as value:null
	}
	if len(items) == 0 {
		b, err := likeNeighbour([]SidecarAssertion{in}, lead)
		return b, in.AssertedAt, err
	}
	last := items[len(items)-1]
	b, err := likeNeighbour(in, last.lead)
	if err != nil {
		return nil, "", err
	}
	return splice(list, last.end, last.end, []byte(","+last.lead+string(b))), in.AssertedAt, nil
}
