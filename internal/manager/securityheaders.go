package manager

import (
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"regexp"
	"strings"
)

// Browser hardening for every Manager response (UI and API): no framing, no
// referrer, and a content policy that lets the page load only its own
// script, styles, fonts and images. The UI uses no inline event handlers,
// no eval, no external origin; style attributes and <style> blocks need
// 'unsafe-inline' for style only.
const managerCSP = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'"

func setSecurityHeaders(h http.Header) {
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Content-Security-Policy", managerCSP)
}

// withSecurityHeaders sets them before the handler runs, so an error reply
// or a handler that writes early still carries them.
func withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		setSecurityHeaders(w.Header())
		next.ServeHTTP(w, r)
	})
}

var inlineScriptRE = regexp.MustCompile(`(?s)<script>(.*?)</script>`)

// cspForHTML is managerCSP, plus the SHA-256 of each inline <script> block
// in an embedded page (people.html, principals.html keep their script inline).
// The hash allows exactly those bytes and nothing injected later; 'unsafe-inline'
// would allow any script.
func cspForHTML(page []byte) string {
	hashes := ""
	for _, m := range inlineScriptRE.FindAllSubmatch(page, -1) {
		sum := sha256.Sum256(m[1])
		hashes += " 'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"
	}
	if hashes == "" {
		return managerCSP
	}
	return strings.Replace(managerCSP, "script-src 'self'", "script-src 'self'"+hashes, 1)
}
