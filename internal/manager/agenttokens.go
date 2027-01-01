package manager

// agenttokens.go: continuity slice 6a, agent tokens (experimental, behind
// JM_CONTINUITY like collections; with it off every route is 404).
//
// An agent token lets a program a person runs (an AI agent, through the
// JuiceMount MCP server on their Mac) find files and edit collections as
// that person: the same grant checks, request budget and volume-read slot as
// the person's own Mac, on an allowlist of routes (agentguard.go). It never
// reaches file contents; agents read bytes through the mount.
//
// Minting. A person mints a token from one of their own approved Macs, with
// the Mac authentication collections use: POST /api/agent-tokens {name,
// expires_in_days? or expires_at? (RFC3339), projects?, write_budget_bytes?}.
// A token lives 90 days at most (the default). A person
// holds at most agentTokensPerPerson live tokens. The answer carries the
// token once: "jma_", its ID (16 hex), "_" and 32 random bytes in hex. The
// store keeps a Manager verifier and an Argon2id proxy verifier. For a
// project-scoped token, AUTH <proxy_login> <token> uses that same one-time
// secret. Older tokens without a proxy verifier remain Manager-only.
//
// Binding. A token belongs to its person and to the Mac that minted it, as
// that Mac was enrolled and approved then (its request and decision times).
// It works only while it has not expired or been revoked, its person exists,
// and that Mac is still approved, not flagged as cloned, assigned to that
// person and in the same approval. Every request checks this under the
// store lock when it starts, and an agent's catalog edit checks it again
// just before it is recorded (collectionCall.apply), so from the moment of
// the change no new request and no edit not yet recorded goes through; a
// read already running finishes. Every store write drops the tokens whose
// Mac or person no longer fits, so revoking a Mac and approving it again, or
// reassigning it away and back, does not bring a token back. A revoked or
// expired token stays in the store as a tombstone until 30 days after its
// expiry (the newest 20 a person and 2,000 in all), so its use is refused
// by name and recorded in the audit log (at most once a minute per token);
// a token whose tombstone is gone is unknown, refused without a name.
//
// Scope. A token may be limited to projects and carry a write budget
// (agentscope.go); what it did, and undoing that, is agentactivity.go.
//
// Lists and revokes. GET /api/agent-tokens: a person (from a Mac) lists
// their own tokens, the admin every token (?ended=1: also the revoked and
// expired ones still kept). POST /api/agent-tokens/{id}/revoke
// or DELETE /api/agent-tokens/{id}: a person revokes their own, the admin
// any. No agent may use these routes.
//
// Audit. The Manager keeps a catalog audit log (internal/auditlog format) in
// a directory of its own beside the principal store, opened on first use:
// a mint, a revoke and every catalog edit an agent makes is an intent record
// (who: the person, the minting Mac as principal, the token's ID and name;
// what: Action and Detail) and an outcome record. A mint and an agent's edit
// are refused (503) unless their intent is on disk first; a revoke goes
// ahead even when the log cannot record it. GET /api/audit?log=catalog reads
// it.

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lelanddutcher/juicemount/internal/auditlog"
)

const (
	agentTokenMaxDays    = 90
	agentTokensPerPerson = 10
	agentTokenNameBytes  = 64
	// agentAuditDirName: the catalog audit log, beside the principal store.
	agentAuditDirName = "catalog-audit"
	// agentTokenTombstone: how long past its expiry a revoked or expired
	// token is kept, to name it in refusals.
	agentTokenTombstone = 30 * 24 * time.Hour
)

var (
	agentTokenRe   = regexp.MustCompile(`^jma_([0-9a-f]{16})_[0-9a-f]{64}$`)
	agentTokenIDRe = regexp.MustCompile(`^[0-9a-f]{16}$`)

	errAgentTokenInvalid  = errors.New("unknown or revoked agent token")
	errAgentTokenExpired  = errors.New("this agent token has expired; mint a new one on your Mac")
	errAgentTokenRevoked  = errors.New("this agent token was revoked")
	errAgentTokenUnbound  = errors.New("this agent token no longer works: its Mac or its person changed")
	errAgentTokenNotFound = errors.New("no such agent token")

	// agentAuditTimeout bounds the wait for an intent record to reach the
	// disk (a variable for tests).
	agentAuditTimeout = 5 * time.Second

	// Tombstones kept: per person and in all (variables for tests).
	agentTombstonesPerPerson = 20
	agentTombstonesTotal     = 2000
)

// AgentToken is one agent token as the principal store keeps it.
type AgentToken struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Person string `json:"person"`
	// Mac: the principal that minted it, and that Mac's enrollment request
	// and approval times then (its approval epoch).
	Mac            string `json:"mac"`
	MacRequestedAt int64  `json:"mac_requested_at_ms"`
	MacDecidedAt   int64  `json:"mac_decided_at_ms"`
	ProxyArgon2id  string `json:"proxy_argon2id,omitempty"`
	SecretSHA256   string `json:"secret_sha256"`
	CreatedAt      int64  `json:"created_at_ms"`
	ExpiresAt      int64  `json:"expires_at_ms"`
	// RevokedAt: when it was revoked (0: it was not); kept as a tombstone.
	RevokedAt int64 `json:"revoked_at_ms,omitempty"`
	// Scoped, Projects, WriteBudgetBytes: agentscope.go.
	Scoped           bool     `json:"scoped,omitempty"`
	Projects         []string `json:"projects,omitempty"`
	WriteBudgetBytes int64    `json:"write_budget_bytes,omitempty"`
}

// AgentTokenView is a token as the API lists it (no hash).
type AgentTokenView struct {
	ProxyLogin string `json:"proxy_login,omitempty"`
	ID         string `json:"id"`
	Name       string `json:"name"`
	Person     string `json:"person"`
	PersonName string `json:"person_name,omitempty"`
	Mac        string `json:"mac"`
	CreatedAt  int64  `json:"created_at_ms"`
	ExpiresAt  int64  `json:"expires_at_ms"`
	// Scoped: limited to Projects (none: it may touch nothing).
	Scoped   bool     `json:"scoped,omitempty"`
	Projects []string `json:"projects,omitempty"`
	// WriteBudgetEnforced applies only to writes using ProxyLogin.
	WriteBudgetBytes    int64 `json:"write_budget_bytes,omitempty"`
	WriteBudgetEnforced *bool `json:"write_budget_enforced,omitempty"`
	// Ended: "revoked" or "expired", in a list that asked for those.
	Ended string `json:"ended,omitempty"`
}

func agentTokenHash(token string) string {
	return sha256Hex("juicemount.agent-token\x00" + token)
}

// newAgentToken returns a fresh token and its ID.
func newAgentToken() (id, token string, err error) {
	b := make([]byte, 8+32)
	if _, err := rand.Read(b); err != nil {
		return "", "", err
	}
	id = hex.EncodeToString(b[:8])
	return id, "jma_" + id + "_" + hex.EncodeToString(b[8:]), nil
}

// loadAgentTokens installs the tokens of a store file; a malformed entry is
// dropped (it can only fail closed).
func (s *PrincipalStore) loadAgentTokens(tokens []AgentToken) {
	s.agentTokens = map[string]*AgentToken{}
	for i := range tokens {
		t := tokens[i]
		if !agentTokenIDRe.MatchString(t.ID) || len(t.SecretSHA256) != 64 || s.agentTokens[t.ID] != nil || t.Person == "" || t.Mac == "" {
			log.Printf("manager: principal store: dropping a malformed agent token entry")
			continue
		}
		s.agentTokens[t.ID] = &t
	}
}

// agentTokenProblemLocked says why t no longer works (nil: it works).
func (s *PrincipalStore) agentTokenProblemLocked(t *AgentToken, now time.Time) error {
	if t.RevokedAt != 0 {
		return errAgentTokenRevoked
	}
	if now.UnixMilli() >= t.ExpiresAt {
		return errAgentTokenExpired
	}
	mac := s.recs[t.Mac]
	if mac == nil || mac.Status != PrincipalApproved || mac.DeviceMismatch || mac.Person != t.Person ||
		mac.RequestedAt != t.MacRequestedAt || mac.DecidedAt != t.MacDecidedAt || s.people[t.Person] == nil {
		return errAgentTokenUnbound
	}
	return nil
}

// agentTokensToKeepLocked drops the tokens that no longer work (keeping
// revoked and expired ones as tombstones for agentTokenTombstone past their
// expiry) and returns the rest, by ID, for the store file.
func (s *PrincipalStore) agentTokensToKeepLocked() []AgentToken {
	now := s.opts.Now()
	var out, tombs []AgentToken
	for id, t := range s.agentTokens {
		err := s.agentTokenProblemLocked(t, now)
		tomb := (errors.Is(err, errAgentTokenRevoked) || errors.Is(err, errAgentTokenExpired)) &&
			now.Before(time.UnixMilli(t.ExpiresAt).Add(agentTokenTombstone))
		switch {
		case err == nil:
			out = append(out, *t)
		case tomb:
			tombs = append(tombs, *t)
		default:
			log.Printf("manager: agent token %s (%q) of person %s from %s dropped: %v", t.ID, t.Name, t.Person, t.Mac, err)
			delete(s.agentTokens, id)
		}
	}
	// The newest tombstones (by when the token stopped), at most
	// agentTombstonesPerPerson a person and agentTombstonesTotal in all. A
	// dropped one's token is unknown from then on: still refused.
	ended := func(t AgentToken) int64 {
		if t.RevokedAt != 0 && t.RevokedAt < t.ExpiresAt {
			return t.RevokedAt
		}
		return t.ExpiresAt
	}
	sort.Slice(tombs, func(i, j int) bool {
		if a, b := ended(tombs[i]), ended(tombs[j]); a != b {
			return a > b
		}
		return tombs[i].ID > tombs[j].ID
	})
	perPerson := map[string]int{}
	kept := 0
	for _, t := range tombs {
		if perPerson[t.Person] >= agentTombstonesPerPerson || kept >= agentTombstonesTotal {
			delete(s.agentTokens, t.ID)
			continue
		}
		perPerson[t.Person]++
		kept++
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Check before reserving a hash slot and again before committing, since
// Mac approval and the live token count can change during Argon2id.
func (s *PrincipalStore) checkAgentMintLocked(mac, personID string, now time.Time) error {
	rec := s.recs[mac]
	if rec == nil || rec.Status != PrincipalApproved || rec.DeviceMismatch || rec.Person != personID || s.people[personID] == nil {
		return failf(http.StatusForbidden, "this Mac no longer belongs to that person")
	}
	n := 0
	for _, t := range s.agentTokens {
		if t.Person == personID && s.agentTokenProblemLocked(t, now) == nil {
			n++
		}
	}
	if n >= agentTokensPerPerson {
		return failf(http.StatusConflict, "%s already has %d agent tokens, the most one person may have; revoke one first", s.people[personID].Name, n)
	}
	return nil
}

// mintAgentToken records a token the Mac mac of person personID mints.
func (s *PrincipalStore) mintAgentToken(mac, personID, id, token, name string, days int, until time.Time, scope agentScope) (AgentToken, error) {
	s.mu.Lock()
	err := s.checkAgentMintLocked(mac, personID, s.opts.Now())
	s.mu.Unlock()
	if err != nil {
		return AgentToken{}, err
	}
	// Prepare a verifier even for an unscoped token so a later narrowing
	// can provision it without asking for the plaintext again.
	select {
	case s.hashSem <- struct{}{}:
	default:
		return AgentToken{}, failf(http.StatusServiceUnavailable, "credential hashing busy; retry")
	}
	hash, err := hashSecretPHC(token)
	<-s.hashSem
	if err != nil {
		return AgentToken{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.opts.Now()
	if err := s.checkAgentMintLocked(mac, personID, now); err != nil {
		return AgentToken{}, err
	}
	rec := s.recs[mac]
	if s.agentTokens[id] != nil {
		return AgentToken{}, errors.New("agent token ID collision")
	}
	t := &AgentToken{ID: id, Name: name, Person: personID, Mac: mac, MacRequestedAt: rec.RequestedAt, MacDecidedAt: rec.DecidedAt,
		CreatedAt: now.UnixMilli(), ExpiresAt: now.Add(time.Duration(days) * 24 * time.Hour).UnixMilli(),
		Scoped: scope.Projects != nil, Projects: scope.Projects, WriteBudgetBytes: scope.WriteBudgetBytes}
	if err := checkProjectsLocked(s.people[personID], t.Projects); err != nil {
		return AgentToken{}, err
	}
	if !until.IsZero() {
		if until.UnixMilli() <= now.UnixMilli() || until.After(now.Add(agentTokenMaxDays*24*time.Hour)) {
			return AgentToken{}, fmt.Errorf("%w: expires_at must be in the next %d days", errCollectionInput, agentTokenMaxDays)
		}
		t.ExpiresAt = until.UnixMilli()
	}
	t.ProxyArgon2id = hash
	t.SecretSHA256 = t.secretHash(token)
	s.agentTokens[id] = t
	if err := s.commitLocked(t.scoped()); err != nil {
		delete(s.agentTokens, id)
		return AgentToken{}, err
	}
	return *t, nil
}

// agentTokenWorks checks again that the token still works, with the scope
// the request was authorized under (an agent's edit, just before it is
// recorded).
func (s *PrincipalStore) agentTokenWorks(was *AgentToken) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.agentTokens[was.ID]
	if t == nil {
		return errAgentTokenInvalid
	}
	if t.Scoped != was.Scoped || !slices.Equal(t.Projects, was.Projects) {
		return errors.New("this agent token's projects changed during the request; try again")
	}
	return s.agentTokenProblemLocked(t, s.opts.Now())
}

// agentPerson authenticates an agent token: the Mac that minted it, a copy
// of its person and the token. The secret is compared in constant time. A
// token that no longer works is returned with its error (the secret
// matched), so the refusal can name it.
func (s *PrincipalStore) agentPerson(token string) (string, Person, AgentToken, error) {
	m := agentTokenRe.FindStringSubmatch(token)
	if m == nil {
		return "", Person{}, AgentToken{}, errAgentTokenInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.agentTokens[m[1]]
	if t == nil || subtle.ConstantTimeCompare([]byte(t.secretHash(token)), []byte(t.SecretSHA256)) != 1 {
		return "", Person{}, AgentToken{}, errAgentTokenInvalid
	}
	if err := s.agentTokenProblemLocked(t, s.opts.Now()); err != nil {
		return "", Person{}, *t, err
	}
	p := *s.people[t.Person]
	p.Grants = append([]string(nil), p.Grants...)
	return t.Mac, p, *t, nil
}

// viewLocked is a token as the API lists it.
func (s *PrincipalStore) viewLocked(t *AgentToken) AgentTokenView {
	v := AgentTokenView{ID: t.ID, Name: t.Name, Person: t.Person, Mac: t.Mac, CreatedAt: t.CreatedAt, ExpiresAt: t.ExpiresAt,
		Scoped: t.scoped(), Projects: slices.Clone(t.Projects), WriteBudgetBytes: t.WriteBudgetBytes}
	if t.ProxyArgon2id != "" && len(t.Projects) > 0 && s.agentProxyWritten && s.agentTokenProblemLocked(t, s.opts.Now()) == nil {
		v.ProxyLogin = t.proxyLogin()
	}
	if v.WriteBudgetBytes != 0 {
		v.WriteBudgetEnforced = new(bool)
		*v.WriteBudgetEnforced = v.ProxyLogin != "" && s.agentReloadAppliedLocked()
	}
	if p := s.people[t.Person]; p != nil {
		v.PersonName = p.Name
	}
	return v
}

func (s *PrincipalStore) viewOf(t AgentToken) AgentTokenView {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.viewLocked(&t)
}

// agentTokenViews lists the working tokens of a person ("" = everyone's),
// by person, then creation; with ended also the revoked and expired ones.
func (s *PrincipalStore) agentTokenViews(personID string, ended bool) []AgentTokenView {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.opts.Now()
	out := []AgentTokenView{}
	for _, t := range s.agentTokens {
		err := s.agentTokenProblemLocked(t, now)
		revoked, expired := errors.Is(err, errAgentTokenRevoked), errors.Is(err, errAgentTokenExpired)
		if personID != "" && t.Person != personID || err != nil && !(ended && (revoked || expired)) {
			continue
		}
		v := s.viewLocked(t)
		switch {
		case revoked:
			v.Ended = "revoked"
		case expired:
			v.Ended = "expired"
		}
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Person != out[j].Person {
			return out[i].Person < out[j].Person
		}
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt < out[j].CreatedAt
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// revokeAgentToken deletes a token: any (personID "") or one of personID's.
func (s *PrincipalStore) revokeAgentToken(id, personID string) (AgentToken, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.agentTokens[id]
	if t == nil || t.RevokedAt != 0 || personID != "" && t.Person != personID {
		return AgentToken{}, errAgentTokenNotFound
	}
	next := *t
	next.RevokedAt = s.opts.Now().UnixMilli()
	s.agentTokens[id] = &next
	if err := s.commitLocked(t.scoped()); err != nil {
		s.agentTokens[id] = t
		return AgentToken{}, err
	}
	return next, nil
}

// ---- the catalog audit log -------------------------------------------------

// catalogAuditDir is the catalog audit log's directory for a principal
// store ("" without one).
func catalogAuditDir(people *PrincipalStore) string {
	if people == nil || people.opts.StatePath == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(people.opts.StatePath), agentAuditDirName)
}

// agentAudit is the Manager's catalog audit log, opened on first use (so a
// Manager that never sees an agent creates nothing).
type agentAudit struct {
	dir string
	mu  sync.Mutex
	w   *auditlog.Writer
	// refusedAt: when each known token's refused use was last recorded.
	refusedAt map[string]time.Time
}

func (a *agentAudit) writer() *auditlog.Writer {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.w == nil && a.dir != "" {
		w, err := auditlog.Open(a.dir, auditlog.Options{})
		if err != nil {
			// w starts failed and retries; intents are refused meanwhile.
			log.Printf("manager: catalog audit log %s: %v", a.dir, err)
		}
		a.w = w
	}
	return a.w
}

// catalogAudit is the Manager's one catalog audit log (it has a single
// writer).
func (a *API) catalogAudit(people *PrincipalStore) *agentAudit {
	if a.agentAudit == nil {
		a.agentAudit = &agentAudit{dir: catalogAuditDir(people)}
	}
	return a.agentAudit
}

// Close flushes and closes the log, if it was opened.
func (a *agentAudit) Close() {
	a.mu.Lock()
	w := a.w
	a.mu.Unlock()
	if w != nil {
		_ = w.Close()
	}
}

// intent records what is about to happen and waits until it is on disk;
// otherwise the change must not happen (503).
func (a *agentAudit) intent(r auditlog.Record) (uint64, error) {
	w := a.writer()
	if w == nil {
		return 0, failf(http.StatusServiceUnavailable, "the catalog audit log is not configured; nothing was changed")
	}
	r.Type = auditlog.TypeIntent
	seq, err := w.AppendDurable(&r, agentAuditTimeout)
	if err != nil {
		return 0, failf(http.StatusServiceUnavailable, "the catalog audit log cannot record this (%v); nothing was changed, try again", err)
	}
	return seq, nil
}

// outcome records how the intent unit ended (best effort: logged when it
// cannot be written).
func (a *agentAudit) outcome(unit uint64, who auditlog.Record, err error) {
	w := a.writer()
	if w == nil {
		return
	}
	rec := auditlog.Record{Type: auditlog.TypeOutcome, Unit: unit, Outcome: auditlog.OutcomeCommitted,
		Principal: who.Principal, Kind: who.Kind, Person: who.Person, PersonName: who.PersonName, Agent: who.Agent, AgentName: who.AgentName}
	if err != nil {
		rec.Outcome, rec.Reason = auditlog.OutcomeRefused, auditReason(err)
	}
	if _, aerr := w.Append(&rec); aerr != nil {
		log.Printf("manager: catalog audit log: outcome of record %d not written: %v", unit, aerr)
	}
}

// refusedToken records a refused use of a token the store knows (revoked,
// expired or unbound), at most once a minute per token (best effort).
func (a *agentAudit) refusedToken(t AgentToken, mac string, detail string) {
	now := time.Now()
	a.mu.Lock()
	if a.refusedAt == nil || len(a.refusedAt) > 4096 {
		a.refusedAt = map[string]time.Time{}
	}
	last, seen := a.refusedAt[t.ID]
	if seen && now.Sub(last) < collectionRefusalLogEvery {
		a.mu.Unlock()
		return
	}
	a.refusedAt[t.ID] = now
	a.mu.Unlock()
	a.refused(auditlog.Record{Principal: mac, Kind: "agent", Person: t.Person, Agent: t.ID, AgentName: t.Name}, "agent-token-refused", detail)
}

// refused records a refused agent write (best effort).
func (a *agentAudit) refused(who auditlog.Record, action, detail string) {
	w := a.writer()
	if w == nil {
		return
	}
	who.Type, who.Action, who.Detail = auditlog.TypeRefused, action, detail
	if _, err := w.Append(&who); err != nil {
		log.Printf("manager: catalog audit log: refusal not written: %v", err)
	}
}

func auditReason(err error) string {
	var he *httpError
	if errors.As(err, &he) {
		return he.msg
	}
	return err.Error()
}

// auditWho is the actor as an audit record names it.
func (c collectionActor) auditWho() auditlog.Record {
	switch {
	case c.person == nil:
		return auditlog.Record{Principal: collectionAdminActor, Kind: "admin"}
	case c.agent != nil:
		return auditlog.Record{Principal: c.mac, Kind: "agent", Person: c.person.ID, PersonName: c.person.Name,
			Agent: c.agent.ID, AgentName: c.agent.Name}
	default:
		return auditlog.Record{Principal: c.mac, Kind: "mac", Person: c.person.ID, PersonName: c.person.Name}
	}
}

// ---- HTTP -----------------------------------------------------------------

func (h *collectionsAPI) serveAgentTokens(w http.ResponseWriter, r *http.Request) {
	h.serveWith(w, r, "/api/agent-tokens", func(string, []string) bool { return false }, h.routeAgentTokens)
}

// routeAgentTokens dispatches
//
//	GET    /api/agent-tokens              list (a person: theirs; the admin: all)
//	POST   /api/agent-tokens              mint {name, expires_in_days?, projects?,
//	                                      write_budget_bytes?} (a person's Mac only)
//	PATCH  /api/agent-tokens/{id}/scope   narrow it (POST also accepted)
//	POST   /api/agent-tokens/{id}/revoke  revoke
//	DELETE /api/agent-tokens/{id}         revoke
func (h *collectionsAPI) routeAgentTokens(w http.ResponseWriter, r *http.Request, _ *continuityService, actor collectionActor, parts []string) error {
	if h.people == nil {
		return failf(http.StatusServiceUnavailable, "agent tokens need Mac enrollment (the principal store), which is not configured")
	}
	if r.Method != http.MethodGet && actor.open && h.people.grantsInForce() {
		return failf(http.StatusForbidden, "no admin key is configured while people's grants are in force; set an admin key to revoke agent tokens as the admin")
	}
	w.Header().Set("Cache-Control", "no-store")
	switch {
	case len(parts) == 0 && r.Method == http.MethodGet:
		personID := ""
		if actor.person != nil {
			personID = actor.person.ID
		}
		writeJSON(w, http.StatusOK, map[string]any{"agent_tokens": h.people.agentTokenViews(personID, r.URL.Query().Get("ended") == "1")})
		return nil
	case len(parts) == 0 && r.Method == http.MethodPost:
		return h.mintAgentToken(w, r, actor)
	case len(parts) == 0:
		return failf(http.StatusMethodNotAllowed, "GET or POST only")
	case !agentTokenIDRe.MatchString(parts[0]):
		return failf(http.StatusNotFound, "no such agent token")
	case len(parts) == 1 && r.Method == http.MethodDelete,
		len(parts) == 2 && parts[1] == "revoke" && r.Method == http.MethodPost:
		return h.revokeAgentToken(w, r, actor, parts[0])
	case len(parts) == 2 && parts[1] == "scope" && (r.Method == http.MethodPost || r.Method == http.MethodPatch):
		return h.narrowAgentToken(w, r, actor, parts[0])
	case len(parts) <= 2:
		return failf(http.StatusMethodNotAllowed, "POST .../revoke or DELETE only")
	}
	return failf(http.StatusNotFound, "no such route")
}

func (h *collectionsAPI) mintAgentToken(w http.ResponseWriter, r *http.Request, actor collectionActor) error {
	if actor.person == nil || actor.mac == "" {
		return failf(http.StatusForbidden, "an agent token is minted by its person, from one of their own Macs")
	}
	var b struct {
		Name          string          `json:"name"`
		ExpiresAt     json.RawMessage `json:"expires_at"`
		ExpiresInDays int             `json:"expires_in_days"`
		Projects      json.RawMessage `json:"projects"`
		Budget        json.RawMessage `json:"write_budget_bytes"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&b); err != nil {
		return fmt.Errorf("%w: invalid JSON", errCollectionInput)
	}
	name := strings.ToValidUTF8(cleanText(b.Name, agentTokenNameBytes), "")
	if name == "" || !utf8.ValidString(name) {
		return fmt.Errorf("%w: name the token (1-%d bytes), e.g. the agent that will use it", errCollectionInput, agentTokenNameBytes)
	}
	var until time.Time
	if b.ExpiresAt != nil && (b.ExpiresInDays != 0 || json.Unmarshal(b.ExpiresAt, &until) != nil || until.IsZero()) {
		return fmt.Errorf("%w: use RFC3339 expires_at or expires_in_days", errCollectionInput)
	}
	days := b.ExpiresInDays
	if days == 0 {
		days = agentTokenMaxDays
	}
	if days < 1 || days > agentTokenMaxDays {
		return fmt.Errorf("%w: expires_in_days is 1-%d (default %d)", errCollectionInput, agentTokenMaxDays, agentTokenMaxDays)
	}
	scope, err := scopeInput(b.Projects, b.Budget)
	if err == nil && scope.Projects != nil {
		scope.Projects, err = h.people.projectForms(r, scope.Projects)
	}
	if err != nil {
		return err
	}
	id, token, err := newAgentToken()
	if err != nil {
		return err
	}
	who := actor.auditWho()
	rec := who
	rec.Action, rec.Detail = "agent-token-mint", fmt.Sprintf("agent token %s %q, expires in %d days", id, name, days)+scope.describe()
	if !until.IsZero() {
		rec.Detail = fmt.Sprintf("agent token %s %q, expires at %s", id, name, until.Format(time.RFC3339Nano)) + scope.describe()
	}
	unit, err := h.audit.intent(rec)
	if err != nil {
		return err
	}
	t, err := h.people.mintAgentToken(actor.mac, actor.person.ID, id, token, name, days, until, scope)
	h.audit.outcome(unit, who, err)
	if err != nil {
		return err
	}
	log.Printf("manager: agent token %s (%q) minted by %s (%s) from %s", t.ID, t.Name, actor.person.ID, actor.person.Name, actor.mac)
	// Always deliver the one-time secret, including during a proxy outage.
	reply := map[string]any{"token": token}
	if !h.people.awaitAgentReload(r, t) {
		reply["proxy_pending"] = true
	}
	reply["agent_token"] = h.people.viewOf(t)
	writeJSON(w, http.StatusOK, reply)
	return nil
}

func (h *collectionsAPI) revokeAgentToken(w http.ResponseWriter, r *http.Request, actor collectionActor, id string) error {
	personID := ""
	if actor.person != nil {
		personID = actor.person.ID
	}
	who := actor.auditWho()
	rec := who
	rec.Action, rec.Detail = "agent-token-revoke", "agent token "+id
	// A revoke goes ahead even when the log cannot record it.
	unit, aerr := h.audit.intent(rec)
	t, err := h.people.revokeAgentToken(id, personID)
	if aerr == nil {
		h.audit.outcome(unit, who, err)
	} else {
		log.Printf("manager: agent token %s: revoke not audited: %v", id, aerr)
	}
	if errors.Is(err, errAgentTokenNotFound) {
		return failf(http.StatusNotFound, "no such agent token")
	}
	if err != nil {
		return err
	}
	log.Printf("manager: agent token %s (%q) of person %s revoked by %s", t.ID, t.Name, t.Person, actor.id())
	if !h.people.awaitAgentReload(r, t) {
		return failf(http.StatusServiceUnavailable, "token revoked in Manager, proxy reload still pending")
	}
	writeJSON(w, http.StatusOK, map[string]any{"revoked": t.ID})
	return nil
}

func (t AgentToken) proxyLogin() string { return "agent-" + t.ID }

// appendAgentsLocked mirrors only live project tokens. The proxy checks the
// deadline independently, even when Manager is offline between syncs.
func (s *PrincipalStore) appendAgentsLocked(file *proxyPrincipalsFile) int64 {
	now := s.opts.Now()
	var ids []string
	for id, t := range s.agentTokens {
		if t.ProxyArgon2id != "" && len(t.Projects) > 0 && s.agentTokenProblemLocked(t, now) == nil {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	var first int64
	for _, id := range ids {
		t := s.agentTokens[id]
		if first == 0 || t.ExpiresAt < first {
			first = t.ExpiresAt
		}
		expires, err := time.UnixMilli(t.ExpiresAt).UTC().MarshalJSON()
		if err != nil {
			continue
		} // a malformed store row must never become a perpetual login
		file.Principals = append(file.Principals, proxyPrincipalEntry{
			Name: t.proxyLogin(), Kind: "agent", Agent: t.ID, AgentName: t.Name, Person: t.Person,
			Projects: t.Projects, WriteBudgetBytes: t.WriteBudgetBytes, ExpiresAt: expires, Argon2id: t.ProxyArgon2id,
		})
	}
	return first
}

// The proxy ticks every two seconds. Do not acknowledge a restriction while
// the previous table can still authorize commands. A newer applied snapshot
// also contains the change, since tokens can only narrow or be revoked.
func (s *PrincipalStore) awaitAgentReload(r *http.Request, t AgentToken) bool {
	if !t.scoped() || t.ProxyArgon2id == "" {
		return true
	}
	if _, ok := s.opts.Signal.(fileSignaler); !ok {
		return true
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		s.mu.Lock()
		applied := !s.agentProxyWritten || s.agentReloadAppliedLocked()
		s.mu.Unlock()
		if applied {
			return true
		}
		select {
		case <-r.Context().Done():
			return false
		case <-deadline.C:
			return false
		case <-tick.C:
		}
	}
}

func (s *PrincipalStore) agentReloadAppliedLocked() bool {
	if s.proxyDirty || len(s.issued) == 0 {
		return false
	}
	ack := requestLine(filepath.Join(s.opts.ProxyDir, reloadAckName))
	return ack == s.issued[len(s.issued)-1].line && ack == requestLine(filepath.Join(s.opts.ProxyDir, reloadRequestName))
}
