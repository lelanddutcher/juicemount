//go:build !redisoptionsacceptance

package nfs

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"
)

// standInRedis answers the few commands that the cache and pin tests need, so
// that the ordinary `go test` runs them. It knows the read-only scripts by
// their keys and does in Go what they do. The scripts themselves run against a
// real Redis in metadata and cache, and here with the tag
// redisoptionsacceptance.
type standInRedis struct {
	mu     sync.Mutex
	str    map[string]string
	hash   map[string]map[string]string
	list   map[string][]string
	loaded map[string]bool // a script was sent in full on some connection
}

func startBoundRedis(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &standInRedis{str: map[string]string{}, hash: map[string]map[string]string{}, list: map[string][]string{}, loaded: map[string]bool{}}
	var mu sync.Mutex
	conns := map[net.Conn]bool{}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns[c] = true
			mu.Unlock()
			wg.Add(1)
			go func() { defer wg.Done(); defer c.Close(); s.serve(c) }()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return "redis://" + ln.Addr().String() + "/3"
}

func (s *standInRedis) serve(c net.Conn) {
	r, w := bufio.NewReader(c), bufio.NewWriter(c)
	for {
		args, err := readRESPArray(r)
		if err != nil {
			return
		}
		s.mu.Lock()
		writeRESP(w, s.do(args))
		s.mu.Unlock()
		if r.Buffered() == 0 && w.Flush() != nil {
			return
		}
	}
}

func writeRESP(w *bufio.Writer, v any) {
	switch v := v.(type) {
	case nil:
		fmt.Fprint(w, "$-1\r\n")
	case error:
		fmt.Fprintf(w, "-%s\r\n", v)
	case int:
		fmt.Fprintf(w, ":%d\r\n", v)
	case string:
		fmt.Fprintf(w, "$%d\r\n%s\r\n", len(v), v)
	case []string:
		fmt.Fprintf(w, "*%d\r\n", len(v))
		for _, item := range v {
			writeRESP(w, item)
		}
	case []any:
		fmt.Fprintf(w, "*%d\r\n", len(v))
		for _, item := range v {
			writeRESP(w, item)
		}
	}
}

func (s *standInRedis) do(a []string) any {
	switch cmd := strings.ToUpper(a[0]); cmd {
	case "SELECT", "PING", "MULTI":
		return "OK"
	case "SET":
		s.str[a[1]] = a[2]
		return "OK"
	case "GET":
		if v, ok := s.str[a[1]]; ok {
			return v
		}
		return nil
	case "DEL":
		n := 0
		for _, k := range a[1:] {
			if _, ok := s.str[k]; ok || s.hash[k] != nil || s.list[k] != nil {
				n++
			}
			delete(s.str, k)
			delete(s.hash, k)
			delete(s.list, k)
		}
		return n
	case "RENAME":
		from, to := a[1], a[2]
		str, isStr := s.str[from]
		if !isStr && s.hash[from] == nil && s.list[from] == nil {
			return errors.New("ERR no such key")
		}
		hash, list := s.hash[from], s.list[from]
		s.do([]string{"DEL", from, to})
		if isStr {
			s.str[to] = str
		}
		if hash != nil {
			s.hash[to] = hash
		}
		if list != nil {
			s.list[to] = list
		}
		return "OK"
	case "HSET":
		if s.hash[a[1]] == nil {
			s.hash[a[1]] = map[string]string{}
		}
		s.hash[a[1]][a[2]] = a[3]
		return 1
	case "HGET":
		if v, ok := s.hash[a[1]][a[2]]; ok {
			return v
		}
		return nil
	case "HDEL":
		delete(s.hash[a[1]], a[2])
		return 1
	case "HGETALL":
		var out []string
		for k, v := range s.hash[a[1]] {
			out = append(out, k, v)
		}
		return out
	case "HSCAN":
		var out []string
		for k, v := range s.hash[a[1]] {
			out = append(out, k, v)
		}
		return []any{"0", out}
	case "RPUSH":
		s.list[a[1]] = append(s.list[a[1]], a[2:]...)
		return len(s.list[a[1]])
	case "LRANGE": // the tests ask for whole lists
		return append([]string{}, s.list[a[1]]...)
	case "EVAL", "EVALSHA":
		if cmd == "EVALSHA" && !s.loaded[a[1]] {
			return errors.New("NOSCRIPT No matching script. Please use EVAL.")
		}
		if cmd == "EVAL" {
			s.loaded[scriptSHA(a[1])] = true
		}
		n, _ := strconv.Atoi(a[2])
		return s.script(a[3:3+n], a[3+n:])
	}
	return fmt.Errorf("ERR unknown command '%s'", a[0])
}

func (s *standInRedis) script(keys, args []string) any {
	if len(keys) == 0 {
		return s.pathProof(args)
	}
	setting, ok := s.str["setting"]
	if !ok {
		return errors.New("JM_CACHE_FORMAT_INVALID")
	}
	if len(args) == 0 {
		return setting
	}
	if !settingIs(setting, args[0]) {
		return errors.New("JM_CACHE_VOLUME_MISMATCH")
	}
	switch len(keys) {
	case 1:
		return 1
	case 2:
		return append([]string{}, s.list[keys[1]]...)
	}
	return append([]string{s.str[keys[2]]}, s.list[keys[1]]...)
}

func settingIs(setting, uuid string) bool {
	var format struct{ UUID string }
	return json.Unmarshal([]byte(setting), &format) == nil && format.UUID == uuid
}

// pathProof is metadata/parent_read_proof.lua.
func (s *standInRedis) pathProof(args []string) any {
	if !settingIs(s.str["setting"], args[0]) {
		return errors.New("ERR read proof: format UUID mismatch")
	}
	out, parent := []string{"v1", strings.Repeat("0", 40), s.str["i1"]}, "1"
	for a := args[2:]; len(a) >= 3; a = a[3:] {
		edge := s.hash["d"+parent][a[0]]
		if len(edge) != 9 {
			return errors.New("ERR read proof: missing or oversized edge")
		}
		if edge != a[2] || strconv.FormatUint(binary.BigEndian.Uint64([]byte(edge[1:])), 10) != a[1] {
			return errors.New("ERR read proof: edge mismatch")
		}
		attr := s.str["i"+a[1]]
		if attr == "" {
			return errors.New("ERR read proof: missing child attr")
		}
		out, parent = append(out, edge, attr), a[1]
	}
	return out
}

func scriptSHA(body string) string { return redis.NewScript(body).Hash() }
