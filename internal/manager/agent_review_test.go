package manager

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/auditlog"
	"github.com/lelanddutcher/juicemount/internal/continuity/binder"
	"github.com/lelanddutcher/juicemount/internal/continuity/catalog"
)

// A revoke that lands while an agent's edit is in flight (after its
// authentication and grant check, before the write) stops the edit: 401,
// nothing changes, and the audit log holds no intent for it.
func TestAgentRevokeStopsInFlightEdit(t *testing.T) {
	e := newAgentEnv(t)
	m := e.mint("Ann", map[string]any{"name": "agent"})
	col := string(e.write("Ann", "/api/collections", map[string]any{"name": "Picks"}, 200).Collection.ID)
	revoked := false
	collectionBeforeApply = func() {
		if _, err := e.people.revokeAgentToken(m.AgentToken.ID, ""); err != nil {
			t.Errorf("revoke: %v", err)
		}
		revoked = true
	}
	defer func() { collectionBeforeApply = nil }()
	rec := e.do(m.Token, http.MethodPost, "/api/collections/"+col+"/members/add", map[string]any{"members": pathRefs("Clients/A/one.mov")})
	collectionBeforeApply = nil
	if !revoked {
		t.Fatal("hook did not run")
	}
	if rec.Code != 401 {
		t.Fatalf("edit after its token was revoked: %d %s", rec.Code, rec.Body)
	}
	if n := len(e.members(catalog.CollectionID(col), "").Members); n != 0 {
		t.Fatalf("members after the refused edit: %d", n)
	}
	for _, r := range e.auditRecords() {
		if r.Type == auditlog.TypeIntent && r.Action == "collection-add-members" {
			t.Fatalf("intent recorded for a refused edit: %+v", r)
		}
	}
}

// asset/{id} shows a path hint (and a first name) only inside the
// caller's grants: a file moved into Ann's grants from outside, with no
// per-file event, keeps a hint naming its old folder.
func TestAgentAssetHidesStaleHint(t *testing.T) {
	e := newAgentEnv(t)
	e.vol.set(func(f map[string]uint64) { f["Secret/Q3-layoffs-list.mov"] = 900 })
	e.offer(binder.Event{Op: "create", Path: "Secret/Q3-layoffs-list.mov", Inode: 900})
	e.vol.set(func(f map[string]uint64) {
		delete(f, "Secret/Q3-layoffs-list.mov")
		f["Clients/A/inbox/renamed.mov"] = 900
	})
	tok := e.mint("Ann", map[string]any{"name": "agent"}).Token
	id := string(binder.AssetID(e.vol.VolumeUUID(), 900))
	rec := e.do(tok, http.MethodGet, "/api/continuity/asset/"+id, nil)
	var v FileView
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &v) != nil {
		t.Fatalf("asset: %d %s", rec.Code, rec.Body)
	}
	if v.Path != "/Clients/A/inbox/renamed.mov" || v.PathHint != "" || v.Label != "" || strings.Contains(rec.Body.String(), "Secret") || strings.Contains(rec.Body.String(), "layoffs") {
		t.Fatalf("Ann's agent sees outside her grants: %s", rec.Body)
	}
	// The admin sees all of it.
	if rec := e.do("admin", http.MethodGet, "/api/continuity/asset/"+id, nil); !strings.Contains(rec.Body.String(), "Secret/Q3-layoffs-list.mov") {
		t.Fatalf("admin: %s", rec.Body)
	}
	// A file outside the grants whose path cannot be read is 404, not 503:
	// the answer does not say it exists.
	three := string(binder.AssetID(e.vol.VolumeUUID(), 44))
	e.vol.setFail(true)
	defer e.vol.setFail(false)
	if rec := e.do(tok, http.MethodGet, "/api/continuity/asset/"+three, nil); rec.Code != 404 {
		t.Fatalf("unreadable file outside the grants: %d %s", rec.Code, rec.Body)
	}
	if rec := e.do(tok, http.MethodGet, "/api/continuity/asset/"+string(binder.AssetID(e.vol.VolumeUUID(), 42)), nil); rec.Code != 503 {
		t.Fatalf("unreadable file inside the grants: %d %s", rec.Code, rec.Body)
	}
}

type agentMembersReply struct {
	Collection CollectionView `json:"collection"`
	Members    []MemberView   `json:"members"`
	Next       string         `json:"next"`
	Withheld   int            `json:"withheld"`
}

// An agent reads collection members and saved-query results only inside
// its person's grants; what it may not see is withheld, counted without
// names. Macs and the admin read as before.
func TestAgentReadsWithinGrants(t *testing.T) {
	e := newAgentEnv(t)
	col := string(e.write("admin", "/api/collections", map[string]any{"name": "Mixed", "members": pathRefs("Clients/A/one.mov", "Clients/B/three.mov", "Clients/A/two.mov")}, 200).Collection.ID)
	qry := string(e.queryWrite("admin", "/api/queries", map[string]any{"name": "All", "folders": []string{"Clients"}}, 200).Query.ID)
	ann := e.mint("Ann", map[string]any{"name": "agent"}).Token
	nia := e.mint("Nia", map[string]any{"name": "agent"}).Token
	members := func(who, query string) agentMembersReply {
		t.Helper()
		rec := e.do(who, http.MethodGet, "/api/collections/"+col+"/members"+query, nil)
		var out agentMembersReply
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &out) != nil {
			t.Fatalf("%.8s members: %d %s", who, rec.Code, rec.Body)
		}
		return out
	}
	for _, c := range []struct {
		who      string
		visible  int
		withheld int
	}{{ann, 2, 1}, {nia, 0, 3}, {"Ann", 3, 0}, {"Nia", 3, 0}, {"admin", 3, 0}} {
		r := members(c.who, "")
		if len(r.Members) != c.visible || r.Withheld != c.withheld {
			t.Errorf("%.8s: %d members, %d withheld: %+v", c.who, len(r.Members), r.Withheld, r)
		}
		for _, m := range r.Members {
			if strings.HasPrefix(c.who, "jma_") && !strings.HasPrefix(m.Path, "Clients/A/") {
				t.Errorf("%.8s sees %s", c.who, m.Path)
			}
		}
	}
	// Paging an agent: a page of one, never a hidden member's name.
	var seen []string
	withheld := 0
	for q := "?limit=1"; ; {
		r := members(ann, q)
		withheld += r.Withheld
		for _, m := range r.Members {
			seen = append(seen, m.Path)
		}
		if r.Next == "" {
			break
		}
		q = "?limit=1&after=" + r.Next
	}
	if len(seen) != 2 || withheld != 1 || !allUnder(seen, "Clients/A/") {
		t.Fatalf("paged: %v withheld %d", seen, withheld)
	}
	results := func(who string) (paths []string, withheld int) {
		t.Helper()
		rec := e.do(who, http.MethodGet, "/api/queries/"+qry+"/results", nil)
		var out struct {
			Results  []QueryResultView `json:"results"`
			Withheld int               `json:"withheld"`
		}
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &out) != nil {
			t.Fatalf("%.8s results: %d %s", who, rec.Code, rec.Body)
		}
		for _, r := range out.Results {
			paths = append(paths, r.Path)
		}
		return paths, out.Withheld
	}
	if p, w := results(ann); len(p) != 3 || w != 1 || !allUnder(p, "Clients/A/") {
		t.Errorf("Ann's agent results: %v withheld %d", p, w)
	}
	if p, w := results(nia); len(p) != 0 || w != 4 {
		t.Errorf("Nia's agent results: %v withheld %d", p, w)
	}
	if p, w := results("Ann"); len(p) != 4 || w != 0 {
		t.Errorf("Ann's Mac results: %v withheld %d", p, w)
	}
	// find?collection= stays filtered too.
	for _, f := range e.find(ann, url.Values{"collection": {col}}).Files {
		if strings.Contains(f.Path, "Clients/B") {
			t.Errorf("find leaked %s", f.Path)
		}
	}
	// A refusal never names a file the agent may not see.
	three := string(binder.AssetID(e.vol.VolumeUUID(), 44))
	mine := string(e.write(ann, "/api/collections", map[string]any{"name": "Mine"}, 200).Collection.ID)
	rec := e.do(ann, http.MethodPost, "/api/collections/"+mine+"/members/add", map[string]any{"members": assetRefs(binder.AssetID(e.vol.VolumeUUID(), 44))})
	if rec.Code != 403 || strings.Contains(rec.Body.String(), "three") || strings.Contains(rec.Body.String(), "Clients/B") {
		t.Fatalf("refusal by ID %s: %d %s", three, rec.Code, rec.Body)
	}
}

// Agents have their own small slot pool: two people's agents busy finding
// files never hold up a Mac's collection work.
func TestAgentsDoNotStarveMacs(t *testing.T) {
	e := newDiscoveryEnv(t)
	saved := collectionBusyWait
	collectionBusyWait = 50 * time.Millisecond
	defer func() { collectionBusyWait = saved }()
	release := make(chan struct{})
	var inside atomic.Int32
	findBeforeStat = func() {
		inside.Add(1)
		<-release
	}
	defer func() { findBeforeStat = nil }()
	ann := e.mint("Ann", map[string]any{"name": "agent"}).Token
	bob := e.mint("Bob", map[string]any{"name": "agent"}).Token
	var wg sync.WaitGroup
	codes := make([]int, 2)
	var answered atomic.Int32
	for i, tok := range []string{ann, bob} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i] = e.do(tok, http.MethodGet, "/api/continuity/find", nil).Code
			answered.Add(1)
		}()
		deadline := time.Now().Add(5 * time.Second)
		for int(inside.Load()) < 1 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
	}
	// The second agent is refused, or also inside.
	for end := time.Now().Add(10 * time.Second); answered.Load() == 0 && inside.Load() < 2 && time.Now().Before(end); {
		time.Sleep(5 * time.Millisecond)
	}
	rec := e.do("Al", http.MethodPost, "/api/collections", map[string]any{"name": "Mac work", "members": pathRefs("Clients/A/one.mov")})
	close(release)
	wg.Wait()
	if rec.Code != 200 {
		t.Fatalf("Mac blocked by agents: %d %s", rec.Code, rec.Body)
	}
	if !(codes[0] == 200 && codes[1] == 503 || codes[0] == 503 && codes[1] == 200) {
		t.Fatalf("agents: %v (one finds, one is told the pool is busy)", codes)
	}
}

// A refused token that the store still knows (revoked or expired) is in
// the catalog audit log, at most once a minute per token, never the token.
func TestAgentRefusedTokenAudited(t *testing.T) {
	e := newAgentEnv(t)
	m := e.mint("Ann", map[string]any{"name": "agent"})
	e.do("Ann", http.MethodDelete, "/api/agent-tokens/"+m.AgentToken.ID, nil)
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)
	for i := 0; i < 3; i++ {
		if rec := e.do(m.Token, http.MethodGet, "/api/collections", nil); rec.Code != 401 {
			t.Fatalf("revoked: %d", rec.Code)
		}
	}
	n := 0
	for _, r := range e.auditRecords() {
		if r.Type == auditlog.TypeRefused && r.Agent == m.AgentToken.ID && r.Action == "agent-token-refused" {
			n++
			if r.Person != e.ids["Ann"] || !strings.Contains(r.Detail, "revoked") {
				t.Errorf("refusal record: %+v", r)
			}
		}
	}
	if n != 1 {
		t.Fatalf("refusal records: %d, want 1", n)
	}
	if strings.Contains(buf.String(), m.Token[len("jma_")+17:]) {
		t.Fatal("the log holds the token")
	}
	// Still revoked after a store restart; never listed, never counted.
	again, err := NewPrincipalStore(e.people.opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := again.agentPerson(m.Token); err == nil {
		t.Fatal("revoked token works after a reload")
	}
	if got := e.tokenList("Ann"); len(got) != 0 {
		t.Fatalf("revoked token listed: %+v", got)
	}
}

// Revoked and expired tokens are kept as tombstones only up to
// agentTombstonesPerPerson per person and agentTombstonesTotal in all, the
// newest kept; a dropped tombstone's token stays refused, as unknown.
func TestAgentTokenTombstonesBounded(t *testing.T) {
	e := newAgentEnv(t)
	savedTotal := agentTombstonesTotal
	defer func() { agentTombstonesTotal = savedTotal }()
	var first mintReply
	for i := 0; i < 60; i++ {
		m := e.mint("Ann", map[string]any{"name": "churn"})
		if i == 0 {
			first = m
		}
		if rec := e.do("Ann", http.MethodDelete, "/api/agent-tokens/"+m.AgentToken.ID, nil); rec.Code != 200 {
			t.Fatalf("revoke %d: %d", i, rec.Code)
		}
	}
	stored := func() map[string]int {
		t.Helper()
		disk, err := os.ReadFile(e.people.opts.StatePath)
		if err != nil {
			t.Fatal(err)
		}
		var f struct {
			AgentTokens []AgentToken `json:"agent_tokens"`
		}
		if err := json.Unmarshal(disk, &f); err != nil {
			t.Fatal(err)
		}
		out := map[string]int{}
		for _, tk := range f.AgentTokens {
			out[tk.Person]++
		}
		return out
	}
	if n := stored()[e.ids["Ann"]]; n != agentTombstonesPerPerson {
		t.Fatalf("Ann's tombstones: %d, want %d", n, agentTombstonesPerPerson)
	}
	// The oldest was dropped: its token is unknown now, still refused, and
	// the refusal names no token.
	rec := e.do(first.Token, http.MethodGet, "/api/collections", nil)
	if rec.Code != 401 || !strings.Contains(rec.Body.String(), "unknown or revoked") {
		t.Fatalf("dropped tombstone's token: %d %s", rec.Code, rec.Body)
	}
	for _, r := range e.auditRecords() {
		if r.Type == auditlog.TypeRefused && r.Agent == first.AgentToken.ID {
			t.Fatalf("refusal recorded for an unknown token: %+v", r)
		}
	}
	// The bound across everyone: Bob's newer tombstones push out Ann's.
	agentTombstonesTotal = 25
	for i := 0; i < 10; i++ {
		m := e.mint("Bob", map[string]any{"name": "churn"})
		e.do("Bob", http.MethodDelete, "/api/agent-tokens/"+m.AgentToken.ID, nil)
	}
	got := stored()
	if got[e.ids["Bob"]] != 10 || got[e.ids["Ann"]] != 15 {
		t.Fatalf("after Bob's churn: %v", got)
	}
	// A live token is never dropped for a tombstone.
	live := e.mint("Ann", map[string]any{"name": "live"})
	if rec := e.do(live.Token, http.MethodGet, "/api/collections", nil); rec.Code != 200 {
		t.Fatalf("live token: %d", rec.Code)
	}
}

// A revoke that lands while the edit's intent is being written stops the
// edit: refused outcome, 401, nothing changed.
func TestAgentRevokeDuringIntentStopsEdit(t *testing.T) {
	e := newAgentEnv(t)
	m := e.mint("Ann", map[string]any{"name": "agent"})
	col := string(e.write("Ann", "/api/collections", map[string]any{"name": "Picks"}, 200).Collection.ID)
	e.h.audit.Close()
	var armed atomic.Bool
	dir := t.TempDir()
	w, err := auditlog.Open(dir, auditlog.Options{BeforeWrite: func() error {
		if armed.CompareAndSwap(true, false) {
			if _, err := e.people.revokeAgentToken(m.AgentToken.ID, ""); err != nil {
				t.Errorf("revoke: %v", err)
			}
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	e.h.audit.mu.Lock()
	e.h.audit.w = w
	e.h.audit.mu.Unlock()
	armed.Store(true)
	rec := e.do(m.Token, http.MethodPost, "/api/collections/"+col+"/members/add", map[string]any{"members": pathRefs("Clients/A/one.mov")})
	if armed.Load() {
		t.Fatal("the revoke did not run")
	}
	if rec.Code != 401 {
		t.Fatalf("edit revoked during its intent: %d %s", rec.Code, rec.Body)
	}
	if n := len(e.members(catalog.CollectionID(col), "").Members); n != 0 {
		t.Fatalf("members: %d", n)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	page, err := auditlog.Query(dir, auditlog.Filter{}, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	outcomes := map[uint64]string{}
	for _, r := range page.Records {
		if r.Type == auditlog.TypeOutcome {
			outcomes[r.Unit] = r.Outcome
		}
	}
	intents := 0
	for _, r := range page.Records {
		if r.Type == auditlog.TypeIntent && r.Action == "collection-add-members" {
			intents++
			if outcomes[r.Seq] != auditlog.OutcomeRefused {
				t.Fatalf("outcome of the revoked edit: %q", outcomes[r.Seq])
			}
		}
	}
	if intents != 1 {
		t.Fatalf("intents: %d", intents)
	}
}

// Agents' finds are cut to an agent-sized budget and deadline, so two agents
// alternating long finds through the one agent slot both make progress, and
// neither is ever turned away for a busy pool.
func TestAgentFindsShareTheAgentSlot(t *testing.T) {
	e := newDiscoveryEnv(t)
	savedWait, savedResolve := collectionBusyWait, agentFindResolveBudget
	collectionBusyWait, agentFindResolveBudget = 300*time.Millisecond, 4
	defer func() { collectionBusyWait, agentFindResolveBudget = savedWait, savedResolve }()
	findBeforeStat = func() { time.Sleep(15 * time.Millisecond) }
	defer func() { findBeforeStat = nil }()
	toks := []string{e.mint("Ann", map[string]any{"name": "a"}).Token, e.mint("Al", map[string]any{"name": "b"}).Token}
	found := make([]int, 2)
	busy := make([]int, 2)
	var wg sync.WaitGroup
	for i, tok := range toks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cursor := ""
			for n := 0; n < 200; n++ {
				q := url.Values{"limit": {"200"}}
				if cursor != "" {
					q.Set("cursor", cursor)
				}
				rec := e.do(tok, http.MethodGet, "/api/continuity/find?"+q.Encode(), nil)
				if rec.Code == 503 {
					busy[i]++
					continue
				}
				var r findReply
				if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &r) != nil {
					t.Errorf("agent %d: %d %s", i, rec.Code, rec.Body)
					return
				}
				found[i] += len(r.Files)
				if cursor = r.Next; cursor == "" {
					return
				}
			}
			t.Errorf("agent %d made no end", i)
		}()
	}
	wg.Wait()
	if found[0] != 24 || found[1] != 35 || busy[0]+busy[1] != 0 {
		t.Fatalf("found %v, turned away %v", found, busy)
	}
}

// An agent's request has its own, shorter deadline: a find that would run
// past it stops early with a cursor.
func TestAgentFindStopsAtItsDeadline(t *testing.T) {
	e := newDiscoveryEnv(t)
	saved := agentRequestTimeout
	// Long enough for a first file on a busy machine, far too short for all.
	agentRequestTimeout = time.Second
	defer func() { agentRequestTimeout = saved }()
	findBeforeStat = func() { time.Sleep(50 * time.Millisecond) }
	defer func() { findBeforeStat = nil }()
	tok := e.mint("Al", map[string]any{"name": "a"}).Token
	start := time.Now()
	r := e.find(tok, url.Values{"limit": {"200"}})
	if took := time.Since(start); took > 5*time.Second || !r.Budget || r.Next == "" || len(r.Files) == 0 || len(r.Files) >= 35 {
		t.Fatalf("agent find took %v: %d files, budget %v, next %q", took, len(r.Files), r.Budget, r.Next)
	}
	// A Mac's request is not cut by the agent deadline.
	if r := e.find("Al", url.Values{"limit": {"200"}}); len(r.Files) != 35 || r.Budget {
		t.Fatalf("Mac find: %d files, budget %v", len(r.Files), r.Budget)
	}
}
