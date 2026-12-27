//go:build freshlooklab

// Package nfs is laid over the product's nfs package by ../run.sh, for a build
// of the lab only. It tells the lab when an upload is about to look at the
// server's file, and lets the lab make its teammate's change just before that.
package nfs

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

var (
	labURL    = os.Getenv("JM_LAB_LOOK") // http://host:port of the lab
	labListen = os.Getenv("JM_LAB_LISTEN")
	labClient = &http.Client{Timeout: 2 * time.Minute}
	labRefuse sync.Map // names whose next upload step is refused
)

func init() {
	if os.Getenv("JM_LAB_OFFLINE") == "1" {
		pin.SetOffline(true) // a start without a link
	}
	if labListen != "" {
		http.HandleFunc("/offline", func(w http.ResponseWriter, r *http.Request) {
			pin.SetOffline(r.URL.Query().Get("on") == "1")
			fmt.Fprintln(w, pin.IsOffline())
		})
		go func() { _ = http.ListenAndServe(labListen, nil) }()
	}
	if labURL == "" {
		return
	}
	drainPreOpenHook = func(row *metadata.SpoolRow) { labTell("open", row.NFSPath) }
	drainPreReplaceHook = func(dest string) { labTell("replace", dest) }
}

// labLeases offers the menu's "Done editing" (project_lease.go) to the lab.
func labLeases(c *ProjectLeaseClient) {
	if labListen != "" && c != nil {
		http.Handle("/project-leases", c.HTTPHandler())
		http.Handle("/project-leases/release", c.HTTPHandler())
	}
}

// labTell waits for the lab's answer. "refuse" makes the next step of this
// upload that asks for the name fail, as an application that uses it does.
func labTell(at, name string) {
	if !strings.Contains(name, "/fl-") && !strings.HasPrefix(name, "fl-") {
		return
	}
	resp, err := labClient.Get(labURL + "/look?at=" + at + "&path=" + url.QueryEscape(name))
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if b, _ := io.ReadAll(resp.Body); string(b) == "refuse" {
		labRefuse.Store(name[strings.Index(name, "fl-"):], true)
	}
}

// labAdmission wraps the drainer's request for a name.
func labAdmission(ask func(string) *namespaceOperation) func(string) *namespaceOperation {
	if labURL == "" || ask == nil {
		return ask
	}
	return func(name string) *namespaceOperation {
		if i := strings.Index(name, "fl-"); i >= 0 {
			if _, ok := labRefuse.LoadAndDelete(name[i:]); ok {
				return nil
			}
		}
		return ask(name)
	}
}
