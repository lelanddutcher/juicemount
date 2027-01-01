package respproxy

import (
	"log"
	"sort"
	"strconv"
	"strings"
)

// Rebuild the intersection on every principals reload. Two folder trees
// overlap only when one is rooted inside the other; keep the narrower root.
func (ps *Principals) bindAgents(entries []PrincipalEntry, owners map[string]*Person) {
	names, ids := map[string]int{}, map[string]int{}
	for _, a := range entries {
		names[a.Name]++
		if a.Kind == KindAgent {
			ids[a.Agent]++
		}
	}
agents:
	for i, a := range entries {
		if a.Kind != KindAgent || a.Disabled {
			continue
		}
		expiry, valid := a.expiry()
		owner := owners[a.Person]
		if !valid || owner == nil || names[a.Name] != 1 || a.Name == "" || strings.ContainsAny(a.Name, " \t\r\n@") ||
			ps.people[a.Name] != nil || !personIDRe.MatchString(a.Agent) || ids[a.Agent] != 1 ||
			strings.TrimSpace(a.AgentName) == "" || len(a.AgentName) > 256 || strings.ContainsAny(a.AgentName, "\r\n\x00") ||
			a.WriteBudgetBytes < 0 || len(a.Projects) == 0 || len(a.Projects) > 16 {
			log.Printf("respproxy: skipping agent principals[%d]: invalid or duplicate identity, owner, scope or budget", i)
			continue
		}
		hash, err := parseArgon2id(a.Argon2id)
		if err != nil {
			log.Printf("respproxy: skipping agent principals[%d]: invalid password hash", i)
			continue
		}
		p := &Person{ID: owner.ID, Name: owner.Name, Scoped: true}
		covered := map[string]bool{}
		for _, project := range a.Projects {
			path, err := CleanGrantPath(project)
			if err != nil {
				log.Printf("respproxy: skipping agent principals[%d]: invalid project", i)
				continue agents
			}
			if !owner.Scoped {
				covered[path] = true
				continue
			}
			for _, g := range owner.Grants {
				switch {
				case g == path || strings.HasPrefix(g, path+"/"):
					covered[g] = true
				case strings.HasPrefix(path, g+"/"):
					covered[path] = true
				}
			}
		}
		for path := range covered {
			p.Grants = append(p.Grants, path)
		}
		sort.Strings(p.Grants)
		if ps.people == nil {
			ps.people = map[string]*Person{}
		}
		ps.people[a.Name] = p
		ps.byName[a.Name] = principalRec{expires: expiry, p: Principal{Name: a.Name, Kind: KindAgent, Host: a.Host, Agent: a.Agent, AgentName: a.AgentName, WriteBudgetBytes: a.WriteBudgetBytes}, hash: hash}
	}
}

// Compare canonical decimal strings so limits above Lua's exact integer
// range stay exact. Redis performs the increment as a signed 64-bit integer.
const agentReserveLua = `
local used = redis.call('GET',KEYS[1]) or '0'
local max = ARGV[1]
if not string.match(used,'^%d+$') or #used > #max or (#used == #max and used > max) then return 0 end
redis.call('INCRBY',KEYS[1],ARGV[2])
return 1`

// Charge a new allocation once, then only the bytes mapped by each reuse.
// Holes allocate nothing. Zero means no limit was configured. Reservations
// survive reconnects and uncertain outcomes; only definite aborts refund.
func (proxy *Proxy) reserveAgentBytes(p Principal, u *Unit, effects []guardEffect, v *Verdict) *Denial {
	limit := p.WriteBudgetBytes
	if limit == 0 {
		return nil
	}
	first := map[uint64]bool{}
	for _, effect := range effects {
		for _, id := range effect.sliceUsed {
			first[id] = true
		}
	}
	var n int64
	for _, w := range u.Writes {
		if w.Key.Shape != ShapeChunk {
			continue
		}
		c := u.Cmds[w.Cmd]
		switch c.Info.Name {
		case "RPUSH", "LPUSH", "RPUSHX", "LPUSHX":
			for _, raw := range c.Args[2:] {
				s, ok := chunkElem(raw)
				if !ok {
					return deny(ReasonWriteBudget, "invalid slice")
				}
				if s.id == 0 {
					continue
				}
				charge := int64(be32u(raw[20:]))
				if first[s.id] {
					charge = int64(s.size)
					delete(first, s.id)
				}
				if charge > limit-n {
					return deny(ReasonWriteBudget, "agent write budget exceeded")
				}
				n += charge
			}
		}
	}
	if n == 0 {
		return nil
	}
	key := "jmlease:v1:agentbytes:" + p.Agent
	amount := strconv.FormatInt(n, 10)
	adjust := func(args ...string) (Value, error) {
		return proxy.side.doWithRetry(proxy.cfg.VolumeDB, sideTimeout, nil, false, strArgs(args...)...)
	}
	result, err := adjust("EVAL", agentReserveLua, "1", key, strconv.FormatInt(limit-n, 10), amount)
	if err != nil || result.Type != ':' {
		return deny(ReasonWriteBudget, "agent write budget unavailable")
	}
	if result.Int != 1 {
		return deny(ReasonWriteBudget, "agent write budget exceeded")
	}
	next := v.Done
	v.Done = func(o Outcome) {
		if next != nil {
			next(o)
		} // release the topology and lease fences before the refund RPC
		if !o.Committed && !o.Lost {
			if reply, err := adjust("DECRBY", key, amount); err != nil || reply.Type != ':' {
				proxy.cfg.Logf("agent budget refund failed for %s", p.Agent)
			}
		}
	}
	return nil
}
