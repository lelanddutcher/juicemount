package farm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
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
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false) // "a<b" stays as it was sent
	if nl := strings.LastIndexByte(lead, '\n'); nl >= 0 {
		enc.SetIndent(lead[nl+1:], "  ")
	}
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// setMember gives the object in text the member name. A member that is there gets
// the new value in its place, each one when the name is there more than once; a new
// one goes to the end.
func setMember(text []byte, name string, v any) ([]byte, error) {
	items, closeAt, err := jsonItems(text, '{')
	if err != nil {
		return nil, err
	}
	found := false
	for _, it := range slices.Backward(items) { // from the end: the offsets before it stay true
		if it.name != name {
			continue
		}
		b, err := likeNeighbour(v, it.lead)
		if err != nil {
			return nil, err
		}
		text, found = splice(text, it.value, it.end, b), true
	}
	if found {
		return text, nil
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

// errSameAgain: the list has this very triple already. A client repeats a request when it
// did not hear the answer.
var errSameAgain = errors.New("the triple is there already")

// editAssertion returns the document old with the triple in applied. A nil text
// means that the stored triple is as new or newer; winner is its asserted_at.
// Only the text of that one triple changes. A document with JuiceMount's own tag also
// gets the identity that it lacks; any other document belongs to another program.
func editAssertion(old []byte, assetKey, mediaFilename string, in SidecarAssertion) (text []byte, winner string, err error) {
	members, _, err := jsonItems(old, '{')
	if err != nil {
		return nil, "", err
	}
	var list *jsonItem
	ours := false
	has := map[string]bool{}
	for i, m := range members {
		value := string(old[m.value:m.end])
		switch m.name {
		case "assertions":
			if list != nil {
				return nil, "", errors.New(`the document has "assertions" two times`)
			}
			list = &members[i]
		case "schema":
			ours = value == `"`+AssertionSidecarSchema+`"` || value == `"`+AssertionSidecarSchemaLegacy+`"`
		}
		if value != `""` && value != "null" {
			has[m.name] = true
		}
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
		// The tag itself stays as it is, also the legacy "loupe.assertions/1":
		// rewriting the tag inside a file a shipped reader already parses is a silent
		// break, not a migration (2026-08-03).
		for _, f := range []struct{ name, value string }{
			{"asset_key", assetKey}, // path fallback → content hash
			{"media_filename", mediaFilename},
		} {
			if !has[f.name] && f.value != "" {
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
	// A list with two triples for one key is not ours, but it can be there. The newest counts.
	var it jsonItem
	var have *SidecarAssertion
	for _, x := range items {
		if t := tripleOf(list[x.value:x.end]); t != nil && t.Namespace == in.Namespace && t.Key == in.Key &&
			(have == nil || t.AssertedAt > have.AssertedAt) {
			it, have = x, t
		}
	}
	if have != nil {
		triple := list[it.value:it.end]
		if in.AssertedAt < have.AssertedAt {
			return nil, have.AssertedAt, nil
		}
		stored := triple
		// A retract stays as value:null. What else the triple has stays too.
		for _, m := range []struct {
			name  string
			value any
		}{{"value", in.Value}, {"asserted_by", in.AssertedBy}, {"asserted_at", in.AssertedAt}} {
			if triple, err = setMember(triple, m.name, m.value); err != nil {
				return nil, "", err
			}
		}
		if in.AssertedAt == have.AssertedAt {
			var was, now bytes.Buffer
			if json.Compact(&was, stored) == nil && json.Compact(&now, triple) == nil && bytes.Equal(was.Bytes(), now.Bytes()) {
				return nil, "", errSameAgain
			}
			return nil, have.AssertedAt, nil
		}
		return splice(list, it.value, it.end, triple), in.AssertedAt, nil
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

// tripleOf reads the members of a triple that we compare, by their exact names. nil:
// it is not a triple.
func tripleOf(text []byte) *SidecarAssertion {
	members, _, err := jsonItems(text, '{')
	if err != nil {
		return nil
	}
	var a SidecarAssertion
	for _, m := range members {
		to := map[string]*string{"namespace": &a.Namespace, "key": &a.Key, "asserted_at": &a.AssertedAt}[m.name]
		if to != nil && json.Unmarshal(text[m.value:m.end], to) != nil {
			return nil
		}
	}
	return &a
}
