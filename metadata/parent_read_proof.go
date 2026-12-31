package metadata

import (
	"context"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/redis/go-redis/v9"
)

//go:embed parent_read_proof.lua
var parentReadProofLua string

// parentReadProofSHA is the name under which Redis keeps the script.
var parentReadProofSHA = redis.NewScript(parentReadProofLua).Hash()

const (
	maxReadProofDepth      = 32
	maxReadProofPathBytes  = 4096
	maxReadProofReplyBytes = 8192
	maxReadProofDuration   = 2 * time.Second
)

var ErrReadPathProof = errors.New("authoritative Redis path proof refused")

// ErrReadProofOtherFile is the server's own answer that the path does not lead
// to the expected inodes now. Every other refusal (no answer, a busy server, a
// reply that does not parse) says nothing about the file.
var ErrReadProofOtherFile = errors.New("the path leads to another file on the server")

// ErrReadProofVolume preserves a positive format refusal from the atomic
// proof even if the connection or setting changes before the caller returns.
var ErrReadProofVolume = errors.New("authoritative Redis format refused")

// ErrReadProofHardLink reports that the server answered cleanly, but the file
// has Parent=0 (a hard link) which single-parent path proofs cannot prove.
var ErrReadProofHardLink = errors.New("hardlinked file has no single parent for path proof")

// RedisPathNode is a full-width JuiceFS 1.3.1 dentry and inode-attr observation.
type RedisPathNode struct {
	Path                     string
	Inode, ParentInode, Size uint64
	Type                     uint8
	MtimeSec                 int64
	MtimeNsec                uint32
	RawEdge, RawAttr         []byte // exact Redis bytes for before/after comparison
}

// RedisPathProof is one atomic Redis observation. It is NOT a backing-FD,
// mount-generation, or dataset-incarnation proof and grants no serving right.
// The caller must separately bind Redis DB/prefix, dataset run, and mount;
// a same-UUID reset/restore can reproduce this exact tuple.
type RedisPathProof struct {
	FormatUUID, FormatSHA1, Path string
	Root                         RedisPathNode
	Nodes                        []RedisPathNode // full ancestry, leaf last
	RequestBytes, ResponseBytes  int
	RedisOps                     int // TYPE/STRLEN/GET setting and STRLEN/GET i1; HSTRLEN/HGET and STRLEN/GET per edge
	Elapsed                      time.Duration
}

func readProofParts(name string, ids []uint64) ([]string, error) {
	if name == "" || len(name) > maxReadProofPathBytes || path.IsAbs(name) || path.Clean(name) != name || name == "." || !utf8.ValidString(name) || strings.ContainsRune(name, 0) {
		return nil, ErrReadPathProof
	}
	parts := strings.Split(name, "/")
	if len(parts) == 0 || len(parts) > maxReadProofDepth || len(parts) != len(ids) {
		return nil, ErrReadPathProof
	}
	seen := map[uint64]struct{}{uint64(meta.RootInode): {}}
	for i, part := range parts {
		if part == "" || part == "." || part == ".." || len(part) > 255 || ids[i] <= uint64(meta.RootInode) || ids[i] >= uint64(meta.TrashInode) {
			return nil, ErrReadPathProof
		}
		if _, exists := seen[ids[i]]; exists {
			return nil, ErrReadPathProof
		}
		seen[ids[i]] = struct{}{}
	}
	return parts, nil
}

func decodeReadProofAttr(raw string, wantType uint8, wantParent uint64) (RedisPathNode, error) {
	b := []byte(raw)
	if len(b) != 72 && len(b) != 80 {
		return RedisPathNode{}, ErrReadPathProof
	}
	typ := uint8(binary.BigEndian.Uint16(b[1:3]) >> 12)
	if typ != wantType {
		return RedisPathNode{}, fmt.Errorf("%w: %w", ErrReadPathProof, ErrReadProofOtherFile)
	}
	sec := binary.BigEndian.Uint64(b[23:31])
	ns := binary.BigEndian.Uint32(b[31:35])
	if sec > math.MaxInt64 || ns >= 1e9 {
		return RedisPathNode{}, ErrReadPathProof
	}
	parent := binary.BigEndian.Uint64(b[63:71])
	// JuiceFS hardlinked regular files may carry Parent=0. Deliberately
	// refuse them here until a separate multi-parent read contract exists.
	// That is no proof, but it does not say that the file is another one.
	if parent == 0 {
		return RedisPathNode{}, fmt.Errorf("%w: %w", ErrReadPathProof, ErrReadProofHardLink)
	}
	if parent != wantParent {
		return RedisPathNode{}, fmt.Errorf("%w: %w", ErrReadPathProof, ErrReadProofOtherFile)
	}
	return RedisPathNode{ParentInode: parent, Size: binary.BigEndian.Uint64(b[51:59]), Type: typ,
		MtimeSec: int64(sec), MtimeNsec: ns, RawAttr: b}, nil
}

// readProofArgs is the script's argument list for one path, and its size.
func readProofArgs(formatUUID, name string, expectedInodes []uint64) (parts []string, args []any, size int, err error) {
	parts, err = readProofParts(name, expectedInodes)
	if err != nil || len(formatUUID) == 0 || len(formatUUID) > 128 || strings.ContainsRune(formatUUID, 0) {
		return nil, nil, 0, ErrReadPathProof
	}
	args = make([]any, 0, 2+3*len(parts))
	args = append(args, formatUUID, strconv.Itoa(len(parts)))
	size = len(formatUUID) + len(strconv.Itoa(len(parts)))
	for i, part := range parts {
		typ := byte(jfsTypeDir)
		if i == len(parts)-1 {
			typ = jfsTypeFile
		}
		var packed [9]byte
		packed[0] = typ
		binary.BigEndian.PutUint64(packed[1:], expectedInodes[i])
		decimal := strconv.FormatUint(expectedInodes[i], 10)
		args = append(args, part, decimal, string(packed[:]))
		size += len(part) + len(decimal) + len(packed)
	}
	return parts, args, size, nil
}

// ReadParentPathProof validates every expected root-to-leaf edge in ONE Redis
// EVAL. The caller must supply full uint64 inode IDs captured independently;
// it refuses a replaced parent even if the new leaf has equal size/mtime.
// A deadline is mandatory. The proof has no TTL and never consults SQLite.
func (rc *RedisClient) ReadParentPathProof(ctx context.Context, formatUUID, name string, expectedInodes []uint64) (RedisPathProof, error) {
	parts, args, requestBytes, err := readProofArgs(formatUUID, name, expectedInodes)
	if err != nil {
		return RedisPathProof{}, err
	}
	if _, ok := ctx.Deadline(); !ok || rc == nil || rc.redisDB() == nil {
		return RedisPathProof{}, ErrReadPathProof
	}
	ctx, cancel := context.WithTimeout(ctx, maxReadProofDuration)
	defer cancel()
	started := time.Now()
	rows, err := rc.redisDB().Eval(ctx, parentReadProofLua, nil, args...).Slice()
	return parseReadProof(formatUUID, name, parts, expectedInodes, rows, err, requestBytes, time.Since(started))
}

// PathProofRequest is one path of ReadParentPathProofs.
type PathProofRequest struct {
	Path           string
	ExpectedInodes []uint64
}

// PathProofResult is the answer for one PathProofRequest.
type PathProofResult struct {
	Proof RedisPathProof
	Err   error
}

// MaxPathProofs bounds one ReadParentPathProofs call.
const MaxPathProofs = 64

// ReadParentPathProofs asks ReadParentPathProof's question for up to
// MaxPathProofs paths in one round trip. Each answer is atomic by itself; the
// answers together are not. The first command carries the script, the others
// name it: about 200 bytes for each path instead of 2.5 KB. When no command got
// an answer, it returns an error.
func (rc *RedisClient) ReadParentPathProofs(ctx context.Context, formatUUID string, paths []PathProofRequest) ([]PathProofResult, error) {
	if _, ok := ctx.Deadline(); !ok || rc == nil || rc.redisDB() == nil || len(paths) > MaxPathProofs {
		return nil, ErrReadPathProof
	}
	out := make([]PathProofResult, len(paths))
	parts, sizes, cmds := make([][]string, len(paths)), make([]int, len(paths)), make([]*redis.Cmd, len(paths))
	pipe, loaded := rc.redisDB().Pipeline(), false
	for i, p := range paths {
		var args []any
		if parts[i], args, sizes[i], out[i].Err = readProofArgs(formatUUID, p.Path, p.ExpectedInodes); out[i].Err != nil {
			continue
		}
		if loaded {
			cmds[i] = pipe.EvalSha(ctx, parentReadProofSHA, nil, args...)
		} else {
			cmds[i], loaded = pipe.Eval(ctx, parentReadProofLua, nil, args...), true
		}
	}
	if !loaded {
		return out, nil
	}
	started := time.Now()
	_, execErr := pipe.Exec(ctx) // each command keeps its own error
	elapsed := time.Since(started)
	answered := false
	for i, cmd := range cmds {
		if cmd != nil {
			rows, err := cmd.Slice()
			var reply redis.Error
			answered = answered || err == nil || errors.As(err, &reply)
			out[i].Proof, out[i].Err = parseReadProof(formatUUID, paths[i].Path, parts[i], paths[i].ExpectedInodes, rows, err, sizes[i], elapsed)
		}
	}
	if !answered {
		return nil, fmt.Errorf("%w: no answer: %v", ErrReadPathProof, execErr)
	}
	return out, nil
}

func parseReadProof(formatUUID, name string, parts []string, expectedInodes []uint64, rows []any, err error, requestBytes int, elapsed time.Duration) (RedisPathProof, error) {
	if err != nil {
		var serverErr redis.Error
		if errors.As(err, &serverErr) {
			switch strings.TrimPrefix(serverErr.Error(), "ERR ") {
			case "read proof: format UUID mismatch", "read proof: missing or oversized format", "read proof: invalid format type":
				return RedisPathProof{}, fmt.Errorf("%w: %w: %v", ErrReadPathProof, ErrReadProofVolume, err)
			case "read proof: edge mismatch", "read proof: missing or oversized edge", "read proof: missing child attr":
				return RedisPathProof{}, fmt.Errorf("%w: %w: %v", ErrReadPathProof, ErrReadProofOtherFile, err)
			}
		}
		return RedisPathProof{}, fmt.Errorf("%w: %v", ErrReadPathProof, err)
	}
	if len(rows) != 3+2*len(parts) {
		return RedisPathProof{}, ErrReadPathProof
	}
	get := func(i int) (string, bool) { v, ok := rows[i].(string); return v, ok }
	responseBytes := 0
	for _, row := range rows {
		value, ok := row.(string)
		if !ok {
			return RedisPathProof{}, ErrReadPathProof
		}
		responseBytes += len(value)
		if responseBytes > maxReadProofReplyBytes {
			return RedisPathProof{}, ErrReadPathProof
		}
	}
	version, ok := get(0)
	if !ok || version != "v1" {
		return RedisPathProof{}, ErrReadPathProof
	}
	sha, ok := get(1)
	if !ok || len(sha) != 40 {
		return RedisPathProof{}, ErrReadPathProof
	}
	rootRaw, ok := get(2)
	if !ok {
		return RedisPathProof{}, ErrReadPathProof
	}
	root, err := decodeReadProofAttr(rootRaw, jfsTypeDir, uint64(meta.RootInode))
	if err != nil {
		return RedisPathProof{}, err
	}
	root.Path, root.Inode = ".", 1
	proof := RedisPathProof{FormatUUID: formatUUID, FormatSHA1: sha, Path: name, Root: root,
		Nodes: make([]RedisPathNode, 0, len(parts)), RequestBytes: requestBytes,
		ResponseBytes: responseBytes, RedisOps: 5 + 4*len(parts), Elapsed: elapsed}
	parent, prefix := uint64(1), ""
	for i, part := range parts {
		typ := byte(jfsTypeDir)
		if i == len(parts)-1 {
			typ = jfsTypeFile
		}
		edge, ok := get(3 + 2*i)
		if !ok || len(edge) != 9 || edge[0] != typ || binary.BigEndian.Uint64([]byte(edge)[1:]) != expectedInodes[i] {
			return RedisPathProof{}, ErrReadPathProof
		}
		attr, ok := get(4 + 2*i)
		if !ok {
			return RedisPathProof{}, ErrReadPathProof
		}
		node, err := decodeReadProofAttr(attr, typ, parent)
		if err != nil {
			return RedisPathProof{}, err
		}
		if prefix == "" {
			prefix = part
		} else {
			prefix += "/" + part
		}
		node.Path, node.Inode = prefix, expectedInodes[i]
		node.RawEdge = []byte(edge)
		proof.Nodes = append(proof.Nodes, node)
		parent = node.Inode
	}
	return proof, nil
}
