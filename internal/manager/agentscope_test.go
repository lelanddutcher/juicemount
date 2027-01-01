package manager

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/continuity/binder"
)

// A token of a person who may write everywhere, limited to /Clients/A:
// nothing outside the project is found, read or changed.
func TestAgentProjectScope(t *testing.T) {
	e := newAgentEnv(t)
	for _, bad := range []map[string]any{
		{"projects": []string{}}, {"projects": nil}, {"projects": []string{"Clients/A"}}, {"projects": []string{"/Clients/A/../B"}},
		{"write_budget_bytes": 0}, {"write_budget_bytes": -1},
	} {
		bad["name"] = "agent"
		if rec := e.do("Al", http.MethodPost, "/api/agent-tokens", bad); rec.Code != 400 {
			t.Errorf("mint %v: %d %s", bad, rec.Code, rec.Body)
		}
	}
	e.write("Ann", "/api/agent-tokens", map[string]any{"name": "x", "projects": []string{"/Clients/B"}}, 403) // outside her grants
	m := e.mint("Al", map[string]any{"name": "agent", "projects": []string{"/Clients/A", "/Clients/B"}, "write_budget_bytes": 1000})
	if v := m.AgentToken; !v.Scoped || v.WriteBudgetBytes != 1000 || v.WriteBudgetEnforced == nil || *v.WriteBudgetEnforced {
		t.Fatalf("%+v", v)
	}
	// Narrowing: only down, and only by its person or the admin.
	scope := "/api/agent-tokens/" + m.AgentToken.ID + "/scope"
	for who, want := range map[string]int{"Bob": 404, m.Token: 403} {
		e.write(who, scope, map[string]any{"write_budget_bytes": 1}, want)
	}
	e.write("Al", scope, map[string]any{"write_budget_bytes": 2000}, 409)
	e.write("Al", scope, map[string]any{}, 400)
	e.write("admin", scope, map[string]any{"projects": []string{"/Clients/A"}}, 200)
	e.write("Al", scope, map[string]any{"projects": []string{"/Clients/A", "/Clients/B"}}, 409)
	tok := m.Token

	col := func(name string, refs ...string) string {
		return string(e.write("admin", "/api/collections", map[string]any{"name": name, "members": pathRefs(refs...)}, 200).Collection.ID)
	}
	inside, mixed, empty := col("Inside", "Clients/A/one.mov"), col("Mixed", "Clients/A/one.mov", "Clients/B/three.mov"), col("Empty")
	query := func(name string, folders ...string) string {
		return string(e.queryWrite("admin", "/api/queries", map[string]any{"name": name, "folders": folders}, 200).Query.ID)
	}
	wide, narrow := query("Wide", "Clients/A", "Clients/B"), query("Narrow", "Clients/A")
	asset := func(ino uint64) string {
		return "/api/continuity/asset/" + string(binder.AssetID(e.vol.VolumeUUID(), ino))
	}

	for path, want := range map[string]int{
		"/api/collections/" + inside:               200,
		"/api/collections/" + mixed:                404,
		"/api/collections/" + mixed + "/members":   404,
		"/api/collections/" + empty:                404,
		"/api/continuity/find?collection=" + mixed: 404,
		"/api/queries/" + narrow + "/results":      200,
		"/api/queries/" + wide:                     404,
		"/api/queries/" + wide + "/results":        404,
		asset(42):                                  200,
		asset(44):                                  404,
	} {
		if rec := e.do(tok, http.MethodGet, path, nil); rec.Code != want {
			t.Errorf("GET %s: %d %s, want %d", path, rec.Code, rec.Body, want)
		}
	}
	for path, want := range map[string]string{"/api/collections": "Inside", "/api/queries": "Narrow", "/api/continuity/find": "Inside"} {
		body := e.do(tok, http.MethodGet, path, nil).Body.String()
		for _, h := range []string{"Mixed", "Empty", "Wide", "three.mov"} {
			if strings.Contains(body, h) {
				t.Errorf("GET %s shows %s: %s", path, h, body)
			}
		}
		if !strings.Contains(body, want) {
			t.Errorf("GET %s lost what is inside: %s", path, body)
		}
	}
	members := func(refs ...string) map[string]any { return map[string]any{"members": pathRefs(refs...)} }
	e.write(tok, "/api/collections", map[string]any{"name": "none"}, 403)
	e.write(tok, "/api/collections", map[string]any{"name": "out", "members": pathRefs("Clients/B/three.mov")}, 403)
	e.write(tok, "/api/collections/"+inside+"/members/add", members("Clients/B/three.mov"), 403)
	// Outside the projects a path is not looked up: there or not, 403.
	e.write(tok, "/api/collections/"+inside+"/members/add", members("Clients/B/nothing.mov"), 403)
	e.write(tok, "/api/collections/"+inside+"/members/add", members("Clients/A/../B/three.mov"), 403)
	for _, id := range []string{mixed, empty} {
		e.write(tok, "/api/collections/"+id+"/members/add", members("Clients/A/two.mov"), 403)
		e.write(tok, "/api/collections/"+id+"/rename", map[string]any{"name": "x"}, 403)
	}
	e.write(tok, "/api/collections/"+mixed+"/members/remove", members("Clients/A/one.mov"), 403)
	e.write(tok, "/api/collections/"+inside+"/rename", map[string]any{"name": "Still inside"}, 200)
	e.write(tok, "/api/collections", map[string]any{"name": "own", "members": pathRefs("Clients/A/two.mov")}, 200)
	// The person's own Mac is not limited.
	e.write("Al", "/api/collections/"+mixed+"/rename", map[string]any{"name": "By hand"}, 200)

	// The scope changes between the request and its edit: nothing is done.
	collectionBeforeApply = func() {
		collectionBeforeApply = nil
		e.h.people.mu.Lock()
		next := *e.h.people.agentTokens[m.AgentToken.ID]
		next.Projects = []string{"/Clients/N"}
		e.h.people.agentTokens[next.ID] = &next
		e.h.people.mu.Unlock()
	}
	defer func() { collectionBeforeApply = nil }()
	e.write(tok, "/api/collections/"+inside+"/rename", map[string]any{"name": "Late"}, 401)
}

// A store that lost the scope fields (an older Manager wrote it) refuses the
// token; a scoped token with no usable project covers nothing.
func TestAgentScopeFailsClosed(t *testing.T) {
	e := newAgentEnv(t)
	m := e.mint("Ann", map[string]any{"name": "agent", "projects": []string{"/Clients/A"}})
	raw, err := os.ReadFile(e.people.opts.StatePath)
	if err != nil || bytes.Contains(raw, []byte(agentTokenHash(m.Token))) {
		t.Fatal("the store holds the hash that a Manager without scopes accepts", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	tok := doc["agent_tokens"].([]any)[0].(map[string]any)
	delete(tok, "scoped")
	delete(tok, "projects")
	stripped, _ := json.Marshal(doc)
	if err := os.WriteFile(e.people.opts.StatePath, stripped, 0o600); err != nil {
		t.Fatal(err)
	}
	again, err := NewPrincipalStore(e.people.opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := again.agentPerson(m.Token); err == nil {
		t.Fatal("a token that lost its scope still works")
	}
	for _, bad := range []*AgentToken{{Scoped: true}, {Projects: []string{""}}, {Projects: []string{"/"}}, {Projects: []string{"/Clients/A/"}}} {
		if !bad.scoped() || bad.inScope("Clients/A/one.mov") {
			t.Errorf("%+v covers a file", bad)
		}
	}
}
