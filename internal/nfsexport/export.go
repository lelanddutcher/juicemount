// Package nfsexport defines the canonical NFS export path syntax, single-segment
// Finder display-name sanitizer, and validator shared by nfs, mountbroker,
// bridge, and unmountd. It depends only on the Go standard library.
package nfsexport

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// Prefix begins every JuiceMount NFS export path.
	Prefix = "/jm-"
	// TokenLen is the lowercase hex length of the 128-bit generation token.
	TokenLen = 32
	// MaxSegmentBytes caps the optional Finder display-name segment so mount
	// sources stay compact within kernel MAXPATHLEN and custody frame bounds.
	MaxSegmentBytes = 64
)

// ValidToken reports whether token is a canonical non-zero 32-character
// lowercase hex generation token.
func ValidToken(token string) bool {
	if len(token) != TokenLen {
		return false
	}
	nonzero := false
	for i := 0; i < TokenLen; i++ {
		b := token[i]
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
		if b != '0' {
			nonzero = true
		}
	}
	return nonzero
}

// ValidSegment reports whether seg is a safe single-segment Finder display name
// for an NFS export path.
//
// Only Unicode letters, Unicode digits, combining nonspacing marks (Mn)
// attached to a preceding letter/digit/mark (supporting macOS NFD filenames
// such as decomposed "Café"), ASCII space ' ', '.', '_', and '-' are permitted.
// Separators that mount_nfs or path parsers could split on (':', ',', ';', '@',
// '%', '/', '\'), control chars, bidi/format chars (Cf), and non-ASCII
// separators (Zl, Zp, Zs) are rejected.
func ValidSegment(seg string) bool {
	if seg == "" || len(seg) > MaxSegmentBytes || !utf8.ValidString(seg) {
		return false
	}
	if seg == "." || seg == ".." || seg[0] == ' ' || seg[len(seg)-1] == ' ' {
		return false
	}
	prevCanCombine := false
	for _, r := range seg {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			prevCanCombine = true
		case unicode.Is(unicode.Mn, r):
			if !prevCanCombine {
				return false
			}
		case r == ' ' || r == '.' || r == '_' || r == '-':
			prevCanCombine = false
		default:
			return false
		}
	}
	return true
}

// SanitizeName converts a raw display name into a valid single-segment export
// name, or "" when no valid name remains.
//
// Any rune outside the strict allow-list is replaced with '-', consecutive
// dashes are collapsed, leading/trailing spaces, dots, and dashes are trimmed,
// and the result is capped to MaxSegmentBytes on a UTF-8 grapheme boundary.
func SanitizeName(raw string) string {
	if raw == "" || !utf8.ValidString(raw) {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	prevDash := false
	prevCanCombine := false
	for _, r := range raw {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(r)
			prevDash = false
			prevCanCombine = true
		case unicode.Is(unicode.Mn, r) && prevCanCombine:
			b.WriteRune(r)
			prevDash = false
		case r == ' ' || r == '.' || r == '_':
			b.WriteRune(r)
			prevDash = false
			prevCanCombine = false
		case r == '-':
			if !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
			prevCanCombine = false
		default:
			if !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
			prevCanCombine = false
		}
	}
	s := trimSegmentEdges(b.String())
	if len(s) > MaxSegmentBytes {
		s = truncateSegmentUTF8(s, MaxSegmentBytes)
		s = trimSegmentEdges(s)
	}
	if !ValidSegment(s) {
		return ""
	}
	return s
}

func trimSegmentEdges(s string) string {
	return strings.Trim(s, " .-")
}

func truncateSegmentUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := 0
	lastBase := 0
	for i, r := range s {
		if i > maxBytes {
			break
		}
		cut = i
		if !unicode.Is(unicode.Mn, r) {
			lastBase = i
		}
	}
	// Avoid splitting a combining mark off its base character (e.g. NFD "e\u0301").
	if cut < len(s) {
		if nextRune, _ := utf8.DecodeRuneInString(s[cut:]); unicode.Is(unicode.Mn, nextRune) {
			cut = lastBase
		}
	}
	return s[:cut]
}

// ParseExportPath validates an NFS export path and extracts its 32-char hex
// generation token and optional display-name segment. Valid shapes are:
//   - "/jm-<32-hex>"              -> (token, "", true)
//   - "/jm-<32-hex>/<safeSegment>" -> (token, segment, true)
func ParseExportPath(exportPath string) (token, segment string, ok bool) {
	if !strings.HasPrefix(exportPath, Prefix) {
		return "", "", false
	}
	rest := exportPath[len(Prefix):]
	if len(rest) < TokenLen {
		return "", "", false
	}
	token = rest[:TokenLen]
	if !ValidToken(token) {
		return "", "", false
	}
	tail := rest[TokenLen:]
	if tail == "" {
		return token, "", true
	}
	if !strings.HasPrefix(tail, "/") {
		return "", "", false
	}
	segment = tail[1:]
	if !ValidSegment(segment) {
		return "", "", false
	}
	return token, segment, true
}
