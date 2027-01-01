package manager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	// Projects are looked up on the volume, as grants are.
	e.people.SetGrantForm(func(_ context.Context, p string) (string, bool, error) {
		switch p {
		case "Clients/Both":
			return "", false, fmt.Errorf("%w: /%s", errFolderFormAmbiguous, p)
		case "Clients/Down":
			return "", false, errors.New("dial tcp 10.1.2.3:6379: refused")
		case "Clients/a":
			return "Clients/A", true, nil
		}
		return p, true, nil
	})
	for project, want := range map[string]int{"/Clients/Both": 400, "/Clients/Down": 503} {
		rec := e.do("Al", http.MethodPost, "/api/agent-tokens", map[string]any{"name": "x", "projects": []string{project}})
		if rec.Code != want || strings.Contains(rec.Body.String(), "10.1.2.3") {
			t.Errorf("mint in %s: %d %s", project, rec.Code, rec.Body)
		}
	}
	m := e.mint("Al", map[string]any{"name": "agent", "projects": []string{"/Clients/A", "/Clients/a", "/Clients/B"}, "write_budget_bytes": 1000})
	if v := m.AgentToken; !v.Scoped || len(v.Projects) != 2 || v.WriteBudgetBytes != 1000 || v.WriteBudgetEnforced == nil || *v.WriteBudgetEnforced {
		t.Fatalf("%+v", v)
	}
	// A Manager without scopes compares the plain hash, so it refuses this token.
	// Below: a scoped token with no usable project covers nothing.
	if raw, err := os.ReadFile(e.people.opts.StatePath); err != nil || bytes.Contains(raw, []byte(agentTokenHash(m.Token))) {
		t.Fatal("the store holds the hash that a Manager without scopes accepts", err)
	}
	for _, bad := range []*AgentToken{{Scoped: true}, {Projects: []string{""}}, {Projects: []string{"/"}}, {Projects: []string{"/Clients/A/"}}} {
		if !bad.scoped() || bad.inScope("Clients/A/one.mov") {
			t.Errorf("%+v covers a file", bad)
		}
	}
	// Narrowing: only down, and only by its person or the admin.
	scope := "/api/agent-tokens/" + m.AgentToken.ID + "/scope"
	e.write("Bob", scope, map[string]any{"write_budget_bytes": 1}, 404)
	e.write(m.Token, scope, map[string]any{"write_budget_bytes": 1}, 403)
	e.write("Al", scope, map[string]any{"write_budget_bytes": 2000}, 409)
	e.write("Al", scope, map[string]any{}, 400)
	tok := m.Token
	aid := func(ino uint64) string { return string(binder.AssetID(e.vol.VolumeUUID(), ino)) }
	byID := func(n uint64) []map[string]any { return []map[string]any{{"asset_id": aid(n)}} }
	// Writes that are retried once the token no longer covers Clients/B.
	inB := map[string]any{"name": "In B", "members": byID(44), "operation_id": "c1"}
	was := string(e.write(tok, "/api/collections", inB, 200).Collection.ID)
	renameB := map[string]any{"name": "In B still", "operation_id": "r1"}
	e.write(tok, "/api/collections/"+was+"/rename", renameB, 200)
	e.write("admin", scope, map[string]any{"projects": []string{"/Clients/A"}}, 200)
	e.write("Al", scope, map[string]any{"projects": []string{"/Clients/A", "/Clients/B"}}, 409)

	col := func(name string, refs ...string) string {
		return string(e.write("admin", "/api/collections", map[string]any{"name": name, "members": pathRefs(refs...)}, 200).Collection.ID)
	}
	inside, mixed, empty := col("Inside", "Clients/A/one.mov"), col("Mixed", "Clients/A/one.mov", "Clients/B/three.mov"), col("Empty")
	query := func(name string, folders ...string) string {
		return string(e.queryWrite("admin", "/api/queries", map[string]any{"name": name, "folders": folders}, 200).Query.ID)
	}
	wide, narrow := query("Wide", "Clients/A", "Clients/B"), query("Narrow", "Clients/A")

	for want, paths := range map[int][]string{
		200: {"/api/collections/" + inside, "/api/queries/" + narrow + "/results", "/api/continuity/asset/" + aid(42)},
		404: {"/api/collections/" + mixed, "/api/collections/" + mixed + "/members", "/api/collections/" + empty,
			"/api/continuity/find?collection=" + mixed, "/api/queries/" + wide, "/api/queries/" + wide + "/results", "/api/continuity/asset/" + aid(44)},
	} {
		for _, path := range paths {
			if rec := e.do(tok, http.MethodGet, path, nil); rec.Code != want {
				t.Errorf("GET %s: %d %s, want %d", path, rec.Code, rec.Body, want)
			}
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
	// A refusal names no file and does not say whether anything is there.
	refused := func(path string, body any, want int) {
		t.Helper()
		rec := e.do(tok, http.MethodPost, path, body)
		for _, n := range []uint64{42, 43, 44, 999} {
			if strings.Contains(rec.Body.String(), aid(n)) {
				t.Errorf("POST %s names a file: %s", path, rec.Body)
			}
		}
		if rec.Code != want {
			t.Errorf("POST %s %v: %d %s, want %d", path, body, rec.Code, rec.Body, want)
		}
	}
	refused("/api/collections", map[string]any{"name": "none"}, 403)
	refused("/api/collections", map[string]any{"name": "out", "members": pathRefs("Clients/B/three.mov")}, 403)
	add := "/api/collections/" + inside + "/members/add"
	for _, body := range []any{members("Clients/B/three.mov"), members("Clients/B/nothing.mov"), members("Clients/A/../B/three.mov"),
		map[string]any{"members": byID(44)}, map[string]any{"members": byID(999)}} {
		refused(add, body, 403)
	}
	// Hidden collections, empty ones and none at all answer alike.
	for _, id := range []string{mixed, empty, was, "col_0123456789abcdef0123456789abcdef"} {
		refused("/api/collections/"+id+"/members/add", members("Clients/A/two.mov"), 404)
		refused("/api/collections/"+id+"/members/remove", members("Clients/A/one.mov"), 404)
		refused("/api/collections/"+id+"/rename", map[string]any{"name": "x"}, 404)
	}
	refused("/api/collections", inB, 404)
	refused("/api/collections/"+was+"/rename", renameB, 404)
	// A retry does not look up a path outside the projects either.
	two := map[string]any{"members": pathRefs("Clients/A/two.mov"), "operation_id": "a1"}
	e.write(tok, add, two, 200)
	for _, p := range []string{"Clients/B/three.mov", "Clients/B/nothing.mov"} {
		refused(add, map[string]any{"members": pathRefs(p), "operation_id": "a1"}, 403)
	}
	e.write(tok, "/api/collections/"+inside+"/rename", map[string]any{"name": "Still inside"}, 200)
	own := string(e.write(tok, "/api/collections", map[string]any{"name": "own", "members": pathRefs("Clients/A/two.mov")}, 200).Collection.ID)
	e.write("Al", "/api/collections/"+mixed+"/rename", map[string]any{"name": "By hand"}, 200) // the person is not limited
	// A file moved out with no event yet: the check on the volume refuses.
	e.vol.set(func(files map[string]uint64) { files["Clients/B/two.mov"] = 43; delete(files, "Clients/A/two.mov") })
	refused("/api/collections/"+own+"/rename", map[string]any{"name": "x"}, 404)
	e.vol.set(func(files map[string]uint64) { files["Clients/A/two.mov"] = 43; delete(files, "Clients/B/two.mov") })
	// A file from outside added between the check and the edit: 409.
	collectionBeforeApply = func() {
		collectionBeforeApply = nil
		e.write("admin", add, members("Clients/B/three.mov"), 200)
	}
	refused(add, members("Clients/A/sub/four.mov"), 409)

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
	e.write(tok, "/api/collections/"+own+"/rename", map[string]any{"name": "Late"}, 401)
}
