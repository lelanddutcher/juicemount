// Package controlport decides who may use the local control port: the HTTP
// listener on 127.0.0.1 that the app, the Finder thumbnail extension, the
// command-line tools and the test scripts call. Every route needs the user's
// token (token.go) unless the table below says that it is open.
//
// The package has the two halves of that rule: Guard for the service and
// Transport for Go clients. Swift, shell and Python have one helper each; see
// docs/control-port.md.
package controlport

// Access says what a caller needs for a route.
type Access int

const (
	// NeedsToken: the route changes something, or it shows file names, paths,
	// addresses or settings.
	NeedsToken Access = iota
	// Open: the route changes nothing and shows none of those.
	Open
)

// Route is one row of the table: a ServeMux pattern, the decision and the
// reason for it.
type Route struct {
	Pattern string
	Access  Access
	Why     string
}

// Routes lists every route of the app's control port. A pattern that is not
// listed needs the token, so a forgotten row cannot open a route; the tests
// that compare this table with the registered routes make the author decide.
var Routes = []Route{
	{"/", Open, "fixed text with two route names; every unknown path gets 404 here"},
	{"/health", Open, "monitoring asks whether the service is alive; without the token the reasons carry no address or path"},
	{"/metrics", Open, "counters, timings and link class only: no names, paths, addresses or settings"},

	{"/pin", NeedsToken, "starts a download into the cache"},
	{"/unpin", NeedsToken, "removes a pin"},
	{"/cache-status", NeedsToken, "shows pinned folder and file names"},
	{"/offline", NeedsToken, "switches offline mode"},
	{"/sync", NeedsToken, "starts a metadata scan"},
	{"/whoami", NeedsToken, "shows the volume name, mount path, database path and install ID"},
	{"/residency", NeedsToken, "tells whether a path exists and what is cached of it"},
	{"/lookup", NeedsToken, "tells whether a path exists, with its file number"},
	{"/derivatives", NeedsToken, "shows a file's derivative list"},
	{"/derivatives/changes", NeedsToken, "shows which files changed"},
	{"/derivatives/batch", NeedsToken, "shows the derivative lists of many files"},
	{"/derivatives/register", NeedsToken, "adds a derivative for every client"},
	{"/metadata", NeedsToken, "shows a file's technical data"},
	{"/blob", NeedsToken, "sends file content"},
	{"/deriv-reads", NeedsToken, "shows which derivatives were read"},
	{"/thumbs", NeedsToken, "shows the state of the thumbnail cache"},
	{"/thumb-local", NeedsToken, "sends a picture of a file"},
	{"/ql-preview", NeedsToken, "sends a preview of a file"},
	{"/prewarm", NeedsToken, "starts a preview download and shows folder names"},
	{"/warmup", NeedsToken, "shows the start phase with the volume's size"},
	{"/assertions", NeedsToken, "reads and writes the user's notes on a file"},
	{"/reclaim", NeedsToken, "removes local snapshots"},
	{"/cache-clear", NeedsToken, "empties the cache"},
	{"/verify-pins", NeedsToken, "starts downloads again"},
	{"/force-eject", NeedsToken, "a command, although it only answers with a refusal"},
	{"/eject-now", NeedsToken, "ejects the volume"},
	{"/stop", NeedsToken, "stops the file server"},
	{"/self-test", NeedsToken, "runs a read test and shows the path it read"},
	{"/spool", NeedsToken, "shows the names of files that wait for upload"},
	{"/spool-recover", NeedsToken, "retries or deletes failed uploads"},
	{"/presence", NeedsToken, "shows open files and host names"},
	{"/activity", NeedsToken, "shows what the service works on, with folder names"},
	{"/diagnose", NeedsToken, "shows server addresses and the route to them"},
	{"/du", NeedsToken, "tells whether a folder exists and how large it is"},
	{"/project-leases", NeedsToken, "shows project and host names"},
	{"/project-leases/release", NeedsToken, "gives up a project"},
	{"/mount-now", NeedsToken, "mounts the volume"},
	{"/debug/pprof/", NeedsToken, "shows program internals and costs CPU time"},
	{"/debug/pprof/cmdline", NeedsToken, "shows the command line"},
	{"/debug/pprof/profile", NeedsToken, "costs CPU time for as long as the caller asks"},
	{"/debug/pprof/symbol", NeedsToken, "shows program internals"},
	{"/debug/pprof/trace", NeedsToken, "costs CPU time for as long as the caller asks"},
}

var openPatterns = func() map[string]bool {
	open := map[string]bool{}
	for _, r := range Routes {
		if r.Access == Open {
			open[r.Pattern] = true
		}
	}
	return open
}()
