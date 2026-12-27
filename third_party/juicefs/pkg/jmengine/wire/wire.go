// Package wire is the message format of the JuiceMount engine socket: the
// private Unix socket between the JuiceMount app and its `juicefs jm-engine`
// helper (JuiceMount patch 0037). It has no JuiceFS dependencies, so the app
// imports it without pulling in the engine.
//
// One connection carries one request at a time: the client writes a request,
// then reads exactly one reply, then may send the next request. There is no
// multiplexing and no request ID. The first request on every connection is
// OpHello with the launch token; the helper closes a connection whose first
// request is anything else or carries the wrong token.
//
// Request header (16 bytes, big endian):
//
//	op u16 | class u8 | flags u8 | deadline_ms u32 | body_len u32 | reserved u32
//
// Reply header (12 bytes, big endian):
//
//	status u32 (0 or an errno of this host) | flags u16 | reserved u16 | body_len u32
//
// Bodies are JSON, except OpRead, OpPrefetch, OpControl, and OpWrite: OpRead
// and OpPrefetch request bodies are fixed-size binary (ReadArgs, PrefetchArgs),
// OpControl is [cmd u32 BE][payload], and OpWrite is [fh u64 BE][offset u64 BE][data]
// with a 4-byte [written u32 BE] reply (step 5, protocol 1.4). The OpRead reply
// body is the raw file bytes; OpPrefetch reply is empty (step 2, protocol 1.1);
// OpControl reply body is the raw control response bytes (step 3, protocol 1.2).
package wire

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
)

// Protocol version. A different major is refused by both sides.
const (
	ProtoMajor = 1
	// ProtoMinor 4 (step 5): write and namespace mutation RPCs (15..24).
	ProtoMinor = 4
)

const (
	RequestHeaderLen = 16
	ReplyHeaderLen   = 12
	// MaxRequestBody bounds a request body. Step 1 requests are tiny.
	MaxRequestBody = 64 << 10
	// MaxBulkControlBody bounds an OpControl request on ClassBulk (e.g., 1104 JMCreateFiles).
	MaxBulkControlBody = 4 << 20
	// MaxReplyBody bounds a reply body (stats carries the metrics text).
	MaxReplyBody = 8 << 20
	// MaxStartMessage bounds the start message on the private pipe.
	MaxStartMessage = 64 << 10
	// MaxReadLength bounds one OpRead (the reply must fit MaxReplyBody).
	MaxReadLength = 4 << 20
	// MaxPrefetchLength bounds one OpPrefetch range.
	MaxPrefetchLength = 64 << 20
	// WriteHeaderLen is the 16-byte binary header of OpWrite: [fh u64 BE][offset u64 BE].
	WriteHeaderLen = 16
	// MaxWriteChunk bounds the raw data payload of one OpWrite request (1 MiB).
	MaxWriteChunk = 1 << 20
	// WriteReplyLen is the 4-byte big-endian uint32 reply of OpWrite (bytes written).
	WriteReplyLen = 4
)

// Op is one engine operation.
type Op uint16

const (
	OpHello    Op = 1
	OpPing     Op = 2
	OpStats    Op = 3
	OpGetAttr  Op = 4
	OpShutdown Op = 5
	OpOpen     Op = 6  // step 2, ClassRead
	OpRead     Op = 7  // step 2, ClassRead
	OpRelease  Op = 8  // step 2, ClassRead
	OpPrefetch Op = 9  // step 2, ClassBulk
	OpControl  Op = 10 // step 3, ClassCtl
	OpLookup   Op = 11 // step 4, ClassMeta
	OpReadDir  Op = 12 // step 4, ClassMeta
	OpReadlink Op = 13 // step 4, ClassMeta
	OpStatFS   Op = 14 // step 4, ClassMeta
	OpMkdir    Op = 15 // step 5, ClassMeta
	OpUnlink   Op = 16 // step 5, ClassMeta
	OpRmdir    Op = 17 // step 5, ClassMeta
	OpRename   Op = 18 // step 5, ClassMeta
	OpSetAttr  Op = 19 // step 5, ClassMeta
	OpSymlink  Op = 20 // step 5, ClassMeta
	OpLink     Op = 21 // step 5, ClassMeta
	OpCreate   Op = 22 // step 5, ClassWrite
	OpWrite    Op = 23 // step 5, ClassWrite
	OpFsync    Op = 24 // step 5, ClassWrite
	OpResolve  Op = 25 // patch 0046, ClassMeta: a whole path in one metadata round trip
	OpSyncNow  Op = 26 // patch 0055, ClassWrite: an OpFsync of what is written so far, in two steps, that holds no later OpWrite
)

// String names an operation for logs and the hello's list.
func (o Op) String() string {
	switch o {
	case OpHello:
		return "hello"
	case OpPing:
		return "ping"
	case OpStats:
		return "stats"
	case OpGetAttr:
		return "getattr"
	case OpShutdown:
		return "shutdown"
	case OpOpen:
		return "open"
	case OpRead:
		return "read"
	case OpRelease:
		return "release"
	case OpPrefetch:
		return "prefetch"
	case OpControl:
		return "control"
	case OpLookup:
		return "lookup"
	case OpReadDir:
		return "readdir"
	case OpReadlink:
		return "readlink"
	case OpStatFS:
		return "statfs"
	case OpMkdir:
		return "mkdir"
	case OpUnlink:
		return "unlink"
	case OpRmdir:
		return "rmdir"
	case OpRename:
		return "rename"
	case OpSetAttr:
		return "setattr"
	case OpSymlink:
		return "symlink"
	case OpLink:
		return "link"
	case OpCreate:
		return "create"
	case OpWrite:
		return "write"
	case OpFsync:
		return "fsync"
	case OpResolve:
		return "resolve"
	case OpSyncNow:
		return "syncnow"
	}
	return fmt.Sprintf("op%d", uint16(o))
}

// Class is the connection lane a request belongs to. The app keeps a pool of
// connections per class so a request never waits behind another class.
type Class uint8

const (
	ClassCtl   Class = 0
	ClassRead  Class = 1
	ClassMeta  Class = 2
	ClassWrite Class = 3
	ClassBulk  Class = 4
)

// Request is one decoded request.
type Request struct {
	Op         Op
	Class      Class
	Flags      uint8
	DeadlineMs uint32 // 0 = the helper's default bound
	Body       []byte
}

// Reply is one decoded reply.
type Reply struct {
	Status uint32 // 0 = success; otherwise an errno of this host
	Flags  uint16
	Body   []byte
}

// ReplyFlagNoPlace is on the EBUSY of a server that has no place for one more request:
// nothing was done. Without it EBUSY is the engine's answer: a rename met another file
// than its caller expected (patch 0048).
const ReplyFlagNoPlace uint16 = 1

// ErrTooLarge is returned for a body over the bound.
var ErrTooLarge = errors.New("engine wire: body too large")

func maxRequestBodyForReq(op Op, class Class) int {
	if op == OpWrite {
		return WriteHeaderLen + MaxWriteChunk
	}
	if op == OpControl && class == ClassBulk {
		return MaxBulkControlBody
	}
	return MaxRequestBody
}

// WriteRequest writes one request. Large bodies (OpWrite, bulk OpControl) go
// out with the header in one vectored write, without copying the payload.
func WriteRequest(w io.Writer, r Request) error {
	if len(r.Body) > maxRequestBodyForReq(r.Op, r.Class) {
		return ErrTooLarge
	}
	if len(r.Body) > 64<<10 {
		var h [RequestHeaderLen]byte
		binary.BigEndian.PutUint16(h[0:], uint16(r.Op))
		h[2] = byte(r.Class)
		h[3] = r.Flags
		binary.BigEndian.PutUint32(h[4:], r.DeadlineMs)
		binary.BigEndian.PutUint32(h[8:], uint32(len(r.Body)))
		bufs := net.Buffers{h[:], r.Body}
		_, err := bufs.WriteTo(w)
		return err
	}
	buf := make([]byte, RequestHeaderLen+len(r.Body))
	binary.BigEndian.PutUint16(buf[0:], uint16(r.Op))
	buf[2] = byte(r.Class)
	buf[3] = r.Flags
	binary.BigEndian.PutUint32(buf[4:], r.DeadlineMs)
	binary.BigEndian.PutUint32(buf[8:], uint32(len(r.Body)))
	copy(buf[RequestHeaderLen:], r.Body)
	_, err := w.Write(buf)
	return err
}

// ReadRequest reads one request.
func ReadRequest(rd io.Reader) (Request, error) {
	var h [RequestHeaderLen]byte
	if _, err := io.ReadFull(rd, h[:]); err != nil {
		return Request{}, err
	}
	op := Op(binary.BigEndian.Uint16(h[0:]))
	class := Class(h[2])
	n := binary.BigEndian.Uint32(h[8:])
	maxLen := maxRequestBodyForReq(op, class)
	if int(n) > maxLen || n > uint32(maxLen) {
		return Request{}, ErrTooLarge
	}
	r := Request{
		Op:         op,
		Class:      class,
		Flags:      h[3],
		DeadlineMs: binary.BigEndian.Uint32(h[4:]),
	}
	if n > 0 {
		r.Body = make([]byte, n)
		if _, err := io.ReadFull(rd, r.Body); err != nil {
			return Request{}, err
		}
	}
	return r, nil
}

// WriteReply writes one reply. A large body (file bytes) goes out with the
// header in one vectored write, without a copy.
func WriteReply(w io.Writer, r Reply) error {
	if len(r.Body) > MaxReplyBody {
		return ErrTooLarge
	}
	if len(r.Body) > 64<<10 {
		var h [ReplyHeaderLen]byte
		binary.BigEndian.PutUint32(h[0:], r.Status)
		binary.BigEndian.PutUint16(h[4:], r.Flags)
		binary.BigEndian.PutUint32(h[8:], uint32(len(r.Body)))
		bufs := net.Buffers{h[:], r.Body}
		_, err := bufs.WriteTo(w)
		return err
	}
	buf := make([]byte, ReplyHeaderLen+len(r.Body))
	binary.BigEndian.PutUint32(buf[0:], r.Status)
	binary.BigEndian.PutUint16(buf[4:], r.Flags)
	binary.BigEndian.PutUint32(buf[8:], uint32(len(r.Body)))
	copy(buf[ReplyHeaderLen:], r.Body)
	_, err := w.Write(buf)
	return err
}

// ReadReply reads one reply.
func ReadReply(rd io.Reader) (Reply, error) {
	var h [ReplyHeaderLen]byte
	if _, err := io.ReadFull(rd, h[:]); err != nil {
		return Reply{}, err
	}
	n := binary.BigEndian.Uint32(h[8:])
	if n > MaxReplyBody {
		return Reply{}, ErrTooLarge
	}
	r := Reply{Status: binary.BigEndian.Uint32(h[0:]), Flags: binary.BigEndian.Uint16(h[4:])}
	if n > 0 {
		r.Body = make([]byte, n)
		if _, err := io.ReadFull(rd, r.Body); err != nil {
			return Reply{}, err
		}
	}
	return r, nil
}

// ReadReplyInto reads one reply whose body goes straight into dst (an
// OpRead answer). A body longer than dst is a protocol error: the
// connection must be closed.
func ReadReplyInto(rd io.Reader, dst []byte) (status uint32, n int, err error) {
	var h [ReplyHeaderLen]byte
	if _, err = io.ReadFull(rd, h[:]); err != nil {
		return 0, 0, err
	}
	status = binary.BigEndian.Uint32(h[0:])
	bl := binary.BigEndian.Uint32(h[8:])
	if int64(bl) > int64(len(dst)) {
		return status, 0, ErrTooLarge
	}
	if bl > 0 {
		if _, err = io.ReadFull(rd, dst[:bl]); err != nil {
			return status, 0, err
		}
	}
	return status, int(bl), nil
}

// StartMessage is the one message the app writes to the helper's private
// pipe at launch. Secrets travel here, never in argv or the environment.
type StartMessage struct {
	Token        string `json:"token"` // hex, 32 bytes
	MetaPassword string `json:"meta_password,omitempty"`
	AccessKey    string `json:"access_key,omitempty"`
	SecretKey    string `json:"secret_key,omitempty"`
}

// WriteStartMessage writes a length-prefixed JSON start message.
func WriteStartMessage(w io.Writer, m StartMessage) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(body) > MaxStartMessage {
		return ErrTooLarge
	}
	buf := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(buf, uint32(len(body)))
	copy(buf[4:], body)
	_, err = w.Write(buf)
	return err
}

// ReadStartMessage reads a length-prefixed JSON start message.
func ReadStartMessage(r io.Reader) (StartMessage, error) {
	var h [4]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return StartMessage{}, err
	}
	n := binary.BigEndian.Uint32(h[:])
	if n > MaxStartMessage {
		return StartMessage{}, ErrTooLarge
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return StartMessage{}, err
	}
	var m StartMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return StartMessage{}, fmt.Errorf("engine wire: start message: %w", err)
	}
	return m, nil
}

// HelloRequest is the body of OpHello from the app.
type HelloRequest struct {
	ProtoMajor int    `json:"proto_major"`
	ProtoMinor int    `json:"proto_minor"`
	Token      string `json:"token"` // hex
}

// HelloReply is the body of the helper's answer to OpHello. The helper sends
// it also when it refuses a protocol major, so the app can log what it met.
type HelloReply struct {
	ProtoMajor     int      `json:"proto_major"`
	ProtoMinor     int      `json:"proto_minor"`
	JuiceFSVersion string   `json:"juicefs_version"`
	Ops            []string `json:"ops"`
	Control        []int    `json:"control"` // control message numbers served (none in step 1)
	VolumeID       string   `json:"volume_id"`
	VolumeName     string   `json:"volume_name"`
	SessionID      uint64   `json:"session_id"` // 0 for a read-only engine (no session record)
	Epoch          uint64   `json:"epoch"`
	PID            int      `json:"pid"`
	ReadOnly       bool     `json:"read_only"`
}

// PingReply is the body of the answer to OpPing. Ping never touches the NAS
// or an engine lock. Ages are -1 when no such request has succeeded yet.
type PingReply struct {
	Epoch         uint64 `json:"epoch"`
	UptimeMs      int64  `json:"uptime_ms"`
	MetaOKAgeMs   int64  `json:"meta_ok_age_ms"`
	ObjectOKAgeMs int64  `json:"object_ok_age_ms"`
	InFlight      int64  `json:"in_flight"`
}

// StatsReply is the body of the answer to OpStats.
type StatsReply struct {
	Epoch       uint64            `json:"epoch"`
	UptimeMs    int64             `json:"uptime_ms"`
	Requests    map[string]uint64 `json:"requests"`
	Refused     map[string]uint64 `json:"refused"`
	Connections int64             `json:"connections"`
	Goroutines  int               `json:"goroutines"`
	Metrics     string            `json:"metrics,omitempty"` // Prometheus text of the engine registry
}

// GetAttrRequest is the body of OpGetAttr.
type GetAttrRequest struct {
	Inode uint64 `json:"inode"`
}

// OpenRequest is the body of OpOpen: open one file by inode. Flags uses portable
// wire OpenFlag* bits (0 = read-only O_RDONLY).
type OpenRequest struct {
	Inode uint64 `json:"inode"`
	Flags uint32 `json:"flags,omitempty"`
}

// OpenReply is the body of the answer to OpOpen. Handle is valid only on
// this helper (this epoch) until OpRelease.
type OpenReply struct {
	Handle uint64 `json:"handle"`
	Attr   Attr   `json:"attr"`
}

// ReleaseRequest is the body of OpRelease.
type ReleaseRequest struct {
	Inode  uint64 `json:"inode"`
	Handle uint64 `json:"handle"`
}

// ReadArgsLen is the exact length of an OpRead request body.
const ReadArgsLen = 28

// ReadArgs is the binary body of OpRead:
//
//	inode u64 | handle u64 | offset u64 | length u32
//
// The reply body is exactly the file's bytes from offset, up to length or
// the end of the file, whichever comes first.
type ReadArgs struct {
	Inode, Handle, Offset uint64
	Length                uint32
}

// Encode returns the request body.
func (r ReadArgs) Encode() []byte {
	b := make([]byte, ReadArgsLen)
	binary.BigEndian.PutUint64(b[0:], r.Inode)
	binary.BigEndian.PutUint64(b[8:], r.Handle)
	binary.BigEndian.PutUint64(b[16:], r.Offset)
	binary.BigEndian.PutUint32(b[24:], r.Length)
	return b
}

// ErrBadLength is returned for a binary body of the wrong size.
var ErrBadLength = errors.New("engine wire: binary body has the wrong length")

// DecodeReadArgs parses an OpRead body of exactly ReadArgsLen bytes.
func DecodeReadArgs(b []byte) (ReadArgs, error) {
	if len(b) != ReadArgsLen {
		return ReadArgs{}, ErrBadLength
	}
	return ReadArgs{
		Inode:  binary.BigEndian.Uint64(b[0:]),
		Handle: binary.BigEndian.Uint64(b[8:]),
		Offset: binary.BigEndian.Uint64(b[16:]),
		Length: binary.BigEndian.Uint32(b[24:]),
	}, nil
}

// PrefetchArgsLen is the exact length of an OpPrefetch request body.
const PrefetchArgsLen = 24

// PrefetchArgs is the binary body of OpPrefetch:
//
//	inode u64 | offset u64 | length u32 | reserved u32 (must be 0)
//
// The helper warms the blocks of [offset, offset+length) into its local
// cache. The reply is empty: no file bytes cross the socket.
type PrefetchArgs struct {
	Inode, Offset    uint64
	Length, Reserved uint32
}

// Encode returns the request body.
func (r PrefetchArgs) Encode() []byte {
	b := make([]byte, PrefetchArgsLen)
	binary.BigEndian.PutUint64(b[0:], r.Inode)
	binary.BigEndian.PutUint64(b[8:], r.Offset)
	binary.BigEndian.PutUint32(b[16:], r.Length)
	binary.BigEndian.PutUint32(b[20:], r.Reserved)
	return b
}

// DecodePrefetchArgs parses an OpPrefetch body of exactly PrefetchArgsLen bytes.
func DecodePrefetchArgs(b []byte) (PrefetchArgs, error) {
	if len(b) != PrefetchArgsLen {
		return PrefetchArgs{}, ErrBadLength
	}
	return PrefetchArgs{
		Inode:    binary.BigEndian.Uint64(b[0:]),
		Offset:   binary.BigEndian.Uint64(b[8:]),
		Length:   binary.BigEndian.Uint32(b[16:]),
		Reserved: binary.BigEndian.Uint32(b[20:]),
	}, nil
}

// ControlHeaderLen is the 4-byte command prefix of an OpControl request body.
const ControlHeaderLen = 4

// EncodeControl encodes an OpControl request body: [cmd u32 BE][payload].
func EncodeControl(cmd uint32, payload []byte) []byte {
	b := make([]byte, ControlHeaderLen+len(payload))
	binary.BigEndian.PutUint32(b[0:], cmd)
	copy(b[ControlHeaderLen:], payload)
	return b
}

// DecodeControl parses an OpControl request body into its command and payload.
func DecodeControl(b []byte) (cmd uint32, payload []byte, err error) {
	if len(b) < ControlHeaderLen {
		return 0, nil, ErrBadLength
	}
	return binary.BigEndian.Uint32(b[0:]), b[ControlHeaderLen:], nil
}

// Attr is the body of the answer to OpGetAttr. Times are Unix nanoseconds.
type Attr struct {
	Inode uint64 `json:"inode"`
	Type  uint8  `json:"type"`
	Mode  uint16 `json:"mode"`
	Uid   uint32 `json:"uid"`
	Gid   uint32 `json:"gid"`
	Nlink uint32 `json:"nlink"`
	Size  uint64 `json:"size"`
	Atime int64  `json:"atime_ns"`
	Mtime int64  `json:"mtime_ns"`
	Ctime int64  `json:"ctime_ns"`
}

// LookupRequest is the body of OpLookup. Name is raw bytes (base64 in JSON)
// so non-UTF-8 filenames round-trip losslessly.
type LookupRequest struct {
	Parent uint64 `json:"parent"`
	Name   []byte `json:"name"`
}

// LookupReply is the body of the answer to OpLookup.
type LookupReply struct {
	Attr Attr `json:"attr"`
}

// ReadDirRequest is the body of OpReadDir.
type ReadDirRequest struct {
	Ino        uint64 `json:"ino"`
	Plus       bool   `json:"plus,omitempty"`
	Offset     uint64 `json:"offset,omitempty"`
	MaxEntries uint32 `json:"max_entries,omitempty"`
	CookieVerf uint64 `json:"cookie_verf,omitempty"`
	AfterName  []byte `json:"after_name,omitempty"`
}

// ReadDirEntry is one directory entry in ReadDirReply. Name is raw bytes
// (base64 in JSON) so non-UTF-8 filenames round-trip losslessly.
type ReadDirEntry struct {
	Name []byte `json:"name"`
	Ino  uint64 `json:"ino"`
	Type uint8  `json:"type"`
	Attr *Attr  `json:"attr,omitempty"`
}

// ReadDirReply is the body of the answer to OpReadDir.
type ReadDirReply struct {
	Entries    []ReadDirEntry `json:"entries"`
	NextOffset uint64         `json:"next_offset"`
	CookieVerf uint64         `json:"cookie_verf,omitempty"`
	EOF        bool           `json:"eof"`
}

// ReadlinkRequest is the body of OpReadlink.
type ReadlinkRequest struct {
	Ino uint64 `json:"ino"`
}

// ReadlinkReply is the body of the answer to OpReadlink. Target is raw bytes
// (base64 in JSON) so non-UTF-8 symlink targets round-trip losslessly.
type ReadlinkReply struct {
	Target []byte `json:"target"`
}

// StatFSReply is the body of the answer to OpStatFS.
type StatFSReply struct {
	Total  uint64 `json:"total"`
	Avail  uint64 `json:"avail"`
	IUsed  uint64 `json:"iused"`
	IAvail uint64 `json:"iavail"`
}

// Portable open, create, rename, and setattr wire flags (OS-independent).
const (
	OpenFlagWrite uint32 = 1 << 0 // open existing file O_RDWR
	OpenFlagTrunc uint32 = 1 << 1 // O_TRUNC with OpenFlagWrite

	CreateFlagExcl  uint32 = 1 << 0 // O_EXCL
	CreateFlagTrunc uint32 = 1 << 1 // O_TRUNC

	RenameFlagNoReplace uint32 = 1 << 0 // maps to meta.RenameNoReplace
	RenameFlagExchange  uint32 = 1 << 1 // maps to meta.RenameExchange

	SetAttrMode     uint32 = 1 << 0
	SetAttrUid      uint32 = 1 << 1
	SetAttrGid      uint32 = 1 << 2
	SetAttrSize     uint32 = 1 << 3
	SetAttrAtime    uint32 = 1 << 4
	SetAttrMtime    uint32 = 1 << 5
	SetAttrAtimeNow uint32 = 1 << 7
	SetAttrMtimeNow uint32 = 1 << 8
)

// MkdirRequest is the body of OpMkdir. Name is raw bytes (base64 in JSON).
type MkdirRequest struct {
	Parent uint64 `json:"parent"`
	Name   []byte `json:"name"`
	Mode   uint16 `json:"mode"`
	Umask  uint16 `json:"umask,omitempty"`
}

// UnlinkRequest is the body of OpUnlink. Name is raw bytes (base64 in JSON).
type UnlinkRequest struct {
	Parent uint64 `json:"parent"`
	Name   []byte `json:"name"`
}

// RmdirRequest is the body of OpRmdir. Name is raw bytes (base64 in JSON).
type RmdirRequest struct {
	Parent uint64 `json:"parent"`
	Name   []byte `json:"name"`
}

// RenameRequest is the body of OpRename. Names are raw bytes (base64 in JSON).
//
// Guess (patch 0046) says that Src and Dst are the inodes the app has for the
// old and the new name (Dst 0: none; DstDir: Dst is a folder). The helper then
// reads everything the rename needs in one round trip. A wrong guess changes
// nothing but the number of round trips. A helper that does not know the
// fields ignores them.
type RenameRequest struct {
	Parent    uint64 `json:"parent"`
	Name      []byte `json:"name"`
	NewParent uint64 `json:"new_parent"`
	NewName   []byte `json:"new_name"`
	Flags     uint32 `json:"flags,omitempty"`
	Guess     bool   `json:"guess,omitempty"`
	Src       uint64 `json:"src,omitempty"`
	Dst       uint64 `json:"dst,omitempty"`
	DstDir    bool   `json:"dst_dir,omitempty"`
}

// ResolveRequest is the body of OpResolve (patch 0046): the names of Path,
// separated by "/", from the folder Parent. The answer is a LookupReply for
// the last name. ENOTSUP: the helper cannot do it in one round trip (a
// symbolic link on the way, for example), and the caller walks the path.
type ResolveRequest struct {
	Parent uint64 `json:"parent"`
	Path   []byte `json:"path"`
}

// SetAttrRequest is the body of OpSetAttr. Set uses portable wire SetAttr* bits.
type SetAttrRequest struct {
	Ino       uint64 `json:"ino"`
	Set       uint32 `json:"set"`
	Mode      uint16 `json:"mode,omitempty"`
	Uid       uint32 `json:"uid,omitempty"`
	Gid       uint32 `json:"gid,omitempty"`
	Size      uint64 `json:"size,omitempty"`
	Atime     int64  `json:"atime,omitempty"`
	Mtime     int64  `json:"mtime,omitempty"`
	Atimensec uint32 `json:"atimensec,omitempty"`
	Mtimensec uint32 `json:"mtimensec,omitempty"`
}

// SymlinkRequest is the body of OpSymlink. Name and Target are raw bytes.
type SymlinkRequest struct {
	Parent uint64 `json:"parent"`
	Name   []byte `json:"name"`
	Target []byte `json:"target"`
}

// LinkRequest is the body of OpLink. NewName is raw bytes.
type LinkRequest struct {
	Ino       uint64 `json:"ino"`
	NewParent uint64 `json:"new_parent"`
	NewName   []byte `json:"new_name"`
}

// CreateRequest is the body of OpCreate. Name is raw bytes; Flags uses CreateFlag*.
type CreateRequest struct {
	Parent uint64 `json:"parent"`
	Name   []byte `json:"name"`
	Mode   uint16 `json:"mode"`
	Umask  uint16 `json:"umask,omitempty"`
	Flags  uint32 `json:"flags,omitempty"`
}

// CreateReply is the body of the answer to OpCreate.
type CreateReply struct {
	FH   uint64 `json:"fh"`
	Attr Attr   `json:"attr"`
}

// SyncNowRequest is the body of OpSyncNow (patch 0055). Without Wait the helper
// closes what was written through FH up to now, starts its upload and answers at
// once with a mark. With SyncNowSent it answers when the object store has the
// blocks of all up to Mark, with SyncNowKept when the volume has all of it.
type SyncNowRequest struct {
	FH   uint64 `json:"fh"`
	Ino  uint64 `json:"ino"`
	Wait uint8  `json:"wait,omitempty"`
	Mark uint64 `json:"mark,omitempty"`
}

// The values of SyncNowRequest.Wait.
const (
	SyncNowMark uint8 = iota
	SyncNowSent
	SyncNowKept
)

// SyncNowReply is the answer to OpSyncNow.
type SyncNowReply struct {
	Mark uint64 `json:"mark"`
}

// FsyncRequest is the body of OpFsync.
type FsyncRequest struct {
	FH    uint64 `json:"fh"`
	Ino   uint64 `json:"ino"`
	Flush bool   `json:"flush,omitempty"`
}

// EncodeWrite encodes an OpWrite request body: [fh u64 BE][offset u64 BE][data].
func EncodeWrite(fh, offset uint64, data []byte) []byte {
	b := make([]byte, WriteHeaderLen+len(data))
	binary.BigEndian.PutUint64(b[0:], fh)
	binary.BigEndian.PutUint64(b[8:], offset)
	copy(b[WriteHeaderLen:], data)
	return b
}

// DecodeWrite parses an OpWrite request body into fh, offset, and raw data slice.
func DecodeWrite(b []byte) (fh, offset uint64, data []byte, err error) {
	if len(b) < WriteHeaderLen {
		return 0, 0, nil, ErrBadLength
	}
	return binary.BigEndian.Uint64(b[0:]), binary.BigEndian.Uint64(b[8:]), b[WriteHeaderLen:], nil
}

// EncodeWriteReply encodes an OpWrite reply body: [written u32 BE].
func EncodeWriteReply(written uint32) []byte {
	var b [WriteReplyLen]byte
	binary.BigEndian.PutUint32(b[:], written)
	return b[:]
}

// DecodeWriteReply parses an OpWrite 4-byte reply body into bytes written.
func DecodeWriteReply(b []byte) (uint32, error) {
	if len(b) != WriteReplyLen {
		return 0, ErrBadLength
	}
	return binary.BigEndian.Uint32(b), nil
}
