// Package historypath names the folder of the version history.
package historypath

// Dir holds every kept version, as
//
//	Dir/<number of the folder>/<file name>/<time it was replaced>-<file number>
//
// It is under /.juicemount because every client leaves that folder out of its
// list of the volume, and because the proxy keeps it in its place. A rule that
// keeps other logins out of the history needs this one path. Only the server's
// `bg` login writes there (internal/voltrash).
const Dir = "/.juicemount/history"
