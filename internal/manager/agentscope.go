package manager

// agentscope.go: M5, what narrows an agent token below its person.
//
// Projects. A token may name the folders it works in ("/Clients" or
// "/Clients/A", the form of a grant). It then acts only where BOTH its
// person's grants and one of its projects cover a file, on every Manager
// route an agent may use: find, asset by ID, collection and query reads, and
// collection edits. It fails closed: a scoped token with no usable project
// covers nothing, a file with no visible name is outside every project, and a
// collection or query counts as inside only when all of it is.
//
// A scoped token's stored hash is hashed once more (scopedSecretHash), so a
// Manager from before scopes, which drops the projects from the store, refuses
// the token instead of honoring it without them.
//
// The limit of this: it is the Manager's API. An agent reads and writes file
// contents through the mount of the Mac it runs on, with that Mac's login, and
// jm-respproxy knows nothing of agent tokens. Until it does, a project scope
// does not limit what the agent does to files, and a write budget is recorded
// but not enforced (nothing in the Manager sees a byte written).
//
// Narrowing. POST /api/agent-tokens/{id}/scope {projects?, write_budget_bytes?}
// by the person (from a Mac) or the admin takes rights away, never adds any:
// the new projects lie inside the present ones and a budget only goes down.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"strings"

	"github.com/lelanddutcher/juicemount/internal/continuity"
	"github.com/lelanddutcher/juicemount/internal/continuity/catalog"
)

const agentProjectsPerToken = 16

// agentScope is what a token is limited to; the zero value does not limit it.
type agentScope struct {
	Projects         []string // nil: not named
	WriteBudgetBytes int64    // 0: not named
}

func (t *AgentToken) scoped() bool { return t.Scoped || len(t.Projects) > 0 }

// inProject: path (a clean absolute folder path) is the folder or below it.
func inProject(path, project string) bool {
	return path == project || strings.HasPrefix(path, project+"/")
}

// inScope: the token's projects cover volumePath (volume-relative).
func (t *AgentToken) inScope(volumePath string) bool {
	if !t.scoped() {
		return true
	}
	full := "/" + strings.TrimPrefix(volumePath, "/")
	return slices.ContainsFunc(t.Projects, func(p string) bool {
		// A stored project in no valid form covers nothing.
		c, err := cleanGrantPath(p)
		return err == nil && c == p && inProject(full, p)
	})
}

func scopedSecretHash(hash string) string {
	return sha256Hex("juicemount.agent-token-scoped\x00" + hash)
}

// secretHash is what the store keeps for a token of t's kind.
func (t *AgentToken) secretHash(token string) string {
	if t.scoped() {
		return scopedSecretHash(agentTokenHash(token))
	}
	return agentTokenHash(token)
}

// scopeInput reads the two scope fields of a request. A field that is there
// must say something: an empty or null one never means "no limit".
func scopeInput(projects, budget json.RawMessage) (agentScope, error) {
	var s agentScope
	if projects != nil {
		var in []string
		if err := json.Unmarshal(projects, &in); err != nil || len(in) == 0 || len(in) > agentProjectsPerToken {
			return s, fmt.Errorf("%w: projects is a list of 1-%d folders; leave it out for a token that is not limited to projects", errCollectionInput, agentProjectsPerToken)
		}
		for _, p := range in {
			c, err := cleanGrantPath(p)
			if err != nil {
				return s, fmt.Errorf("%w: project %q is a client folder (/Clients) or a project (/Clients/Project)", errCollectionInput, p)
			}
			if !slices.Contains(s.Projects, c) {
				s.Projects = append(s.Projects, c)
			}
		}
	}
	if budget != nil {
		if err := json.Unmarshal(budget, &s.WriteBudgetBytes); err != nil || s.WriteBudgetBytes <= 0 {
			return s, fmt.Errorf("%w: write_budget_bytes is a number of bytes above 0; leave it out for none", errCollectionInput)
		}
	}
	return s, nil
}

// projectForms gives each project in the form the volume holds, as AddGrant
// does for a grant.
func (s *PrincipalStore) projectForms(r *http.Request, projects []string) ([]string, error) {
	s.mu.Lock()
	form := s.grantForm
	s.mu.Unlock()
	if form == nil {
		return projects, nil
	}
	ctx, cancel := context.WithTimeout(r.Context(), grantLookupTimeout)
	defer cancel()
	out := []string{}
	for _, p := range projects {
		f, found, err := form(ctx, strings.TrimPrefix(p, "/"))
		switch {
		case errors.Is(err, errFolderFormAmbiguous):
			return nil, fmt.Errorf("%w: %w", errCollectionInput, err)
		case err != nil:
			// The caller is a Mac: the server's addresses stay in the log.
			log.Printf("manager: agent token: finding project %s on the volume: %v", p, err)
			return nil, failf(http.StatusServiceUnavailable, "cannot find folder %s on the volume; try again", p)
		case found:
			p = "/" + f
		}
		// Two spellings of one folder are one project.
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

// checkProjectsLocked: the person's own grants cover every project.
func checkProjectsLocked(p *Person, projects []string) error {
	for _, project := range projects {
		if p.Access != personAccessAll && !slices.ContainsFunc(p.Grants, func(g string) bool { return inProject(project, g) }) {
			return failf(http.StatusForbidden, "%s has no write grant for %s", p.Name, project)
		}
	}
	return nil
}

// narrowAgentToken limits the token id further: any (personID "") or one of
// personID's.
func (s *PrincipalStore) narrowAgentToken(id, personID string, in agentScope) (AgentToken, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.agentTokens[id]
	if t == nil || personID != "" && t.Person != personID || s.agentTokenProblemLocked(t, s.opts.Now()) != nil {
		return AgentToken{}, errAgentTokenNotFound
	}
	next := *t
	if in.Projects != nil {
		if err := checkProjectsLocked(s.people[t.Person], in.Projects); err != nil {
			return AgentToken{}, err
		}
		for _, p := range in.Projects {
			if !t.inScope(p) {
				return AgentToken{}, failf(http.StatusConflict, "%s is outside this token's projects; a scope is only narrowed (mint a new token for more)", p)
			}
		}
		if !t.scoped() {
			next.SecretSHA256 = scopedSecretHash(t.SecretSHA256)
		}
		next.Scoped, next.Projects = true, in.Projects
	}
	if b := in.WriteBudgetBytes; b != 0 {
		if t.WriteBudgetBytes != 0 && b > t.WriteBudgetBytes {
			return AgentToken{}, failf(http.StatusConflict, "a write budget is only lowered (it is %d bytes)", t.WriteBudgetBytes)
		}
		next.WriteBudgetBytes = b
	}
	s.agentTokens[id] = &next
	if err := s.saveStoreLocked(); err != nil {
		s.agentTokens[id] = t
		return AgentToken{}, err
	}
	return next, nil
}

// describe words a scope for the audit log.
func (s agentScope) describe() string {
	out := ""
	if s.Projects != nil {
		out += ", projects " + strings.Join(s.Projects, " ")
	}
	if s.WriteBudgetBytes != 0 {
		out += fmt.Sprintf(", write budget %d bytes (not enforced)", s.WriteBudgetBytes)
	}
	return out
}

func (h *collectionsAPI) narrowAgentToken(w http.ResponseWriter, r *http.Request, actor collectionActor, id string) error {
	var b struct {
		Projects json.RawMessage `json:"projects"`
		Budget   json.RawMessage `json:"write_budget_bytes"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&b); err != nil {
		return fmt.Errorf("%w: invalid JSON", errCollectionInput)
	}
	in, err := scopeInput(b.Projects, b.Budget)
	if err == nil && in.Projects == nil && in.WriteBudgetBytes == 0 {
		err = fmt.Errorf("%w: give projects or write_budget_bytes", errCollectionInput)
	}
	if err == nil && in.Projects != nil {
		in.Projects, err = h.people.projectForms(r, in.Projects)
	}
	if err != nil {
		return err
	}
	personID := ""
	if actor.person != nil {
		personID = actor.person.ID
	}
	who := actor.auditWho()
	rec := who
	rec.Action, rec.Detail = "agent-token-narrow", "agent token "+id+in.describe()
	// Taking rights away goes ahead even when the log cannot record it.
	unit, aerr := h.audit.intent(rec)
	t, err := h.people.narrowAgentToken(id, personID, in)
	if aerr == nil {
		h.audit.outcome(unit, who, err)
	}
	if errors.Is(err, errAgentTokenNotFound) {
		return failf(http.StatusNotFound, "no such agent token")
	}
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"agent_token": h.people.viewOf(t)})
	return nil
}

// ---- what a scoped agent sees and changes ----------------------------------

// scoped: an agent limited to projects.
func (c collectionActor) scoped() bool { return c.agent != nil && c.agent.scoped() }

// limited: some files of the volume are outside what this actor may see by
// discovery.
func (c collectionActor) limited() bool {
	return c.scoped() || c.person != nil && c.person.Access != personAccessAll
}

// A scoped agent's refusals name nothing outside its projects: not a file,
// and not whether a collection it may not know of exists.
var (
	errOutsideProjects = &httpError{http.StatusForbidden, "this agent may not change a file outside its projects"}
	errNoCollection    = &httpError{http.StatusNotFound, "no such collection"}
)

// seesCollection: whether a scoped agent may know of this collection: it has
// members and the recorded path of each is inside the projects. It reads the
// catalog only, at most *budget members of this request; past that the answer
// is no. Everyone else sees every collection.
func (c *collectionCall) seesCollection(id catalog.CollectionID, budget *int) (bool, error) {
	if !c.actor.scoped() {
		return true, nil
	}
	if seen, ok := c.seen[id]; ok {
		return seen, nil
	}
	ok, err := c.readSeen(id, budget)
	if err == nil {
		if c.seen == nil {
			c.seen = map[catalog.CollectionID]bool{}
		}
		c.seen[id] = ok
	}
	return ok, err
}

func (c *collectionCall) readSeen(id catalog.CollectionID, budget *int) (bool, error) {
	var after continuity.AssetID
	seen := false
	for {
		page, err := c.svc.store.ListCollectionMembers(c.ctx(), c.library, id, after, catalog.MaxPageSize)
		if errors.Is(err, catalog.ErrNotFound) {
			return false, nil
		}
		if err != nil || len(page) == 0 {
			return seen && err == nil, err
		}
		for _, m := range page {
			if *budget--; *budget < 0 {
				return false, nil
			}
			hint, err := c.svc.binder.AssetHint(c.ctx(), m.AssetID)
			switch {
			case errors.Is(err, catalog.ErrNotFound):
				return false, nil
			case err != nil:
				return false, err
			case !c.actor.covers(hint.Path):
				return false, nil
			}
			seen, after = true, m.AssetID
		}
	}
}

// requireSeen is 404 for a collection a scoped agent may not know of.
func (c *collectionCall) requireSeen(id catalog.CollectionID) error {
	budget := agentFindScanBudget
	ok, err := c.seesCollection(id, &budget)
	if err == nil && !ok {
		err = errNoCollection
	}
	return err
}
