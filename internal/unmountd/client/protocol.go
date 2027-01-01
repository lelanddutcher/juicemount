// Package client is the unprivileged side of the JuiceMount unmount helper
// (juicemount-unmountd): the XPC wire protocol, the code-signing requirement
// strings, and a typed Go client for juicemount-service.
//
// The package is a leaf. It does not import internal/unmountd (the root
// daemon's core), so the service binary links none of the helper's
// privileged code. The daemon imports this package for the codec, so both
// ends share one definition of the wire.
//
// # Wire format
//
// Every message is an XPC dictionary with two keys:
//
//	"jm.v"    int64  ProtocolVersion
//	"jm.body" data   one JSON object (Request or Response), at most MaxBody bytes
//
// A request always expects a reply. Swift callers (the GUI's status reads)
// build the same dictionary with xpc_dictionary_set_int64/_set_data.
//
// # Two mach services, two roles
//
// The daemon listens on two names. Each listener sets its own peer
// code-signing requirement on every incoming connection, so the role is
// proven by which requirement the peer passed, never by a payload field:
//
//	MachService        com.juicemount.unmountd         service binary only  -> RoleService
//	StatusMachService  com.juicemount.unmountd.status  app or service       -> RoleGUI (status/ping only)
//
// # Leases
//
// A connection that sends "register" or "reclaim" successfully is bound to
// that op for its lifetime. When the last bound connection for an op closes
// (the owner exited or crashed), the daemon arms the core's orphan timer
// (Service.Disconnected). A reconnecting owner sends "reclaim" within the
// window to cancel it. Keep a Lease open for as long as the mount is yours.
package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ProtocolVersion is the "jm.v" value of every message.
const ProtocolVersion = 1

// XPC dictionary keys.
const (
	KeyVersion = "jm.v"
	KeyBody    = "jm.body"
)

// MaxBody bounds one JSON body in either direction.
const MaxBody = 64 << 10

// Mach service names (the LaunchDaemon plist's MachServices keys).
const (
	MachService       = "com.juicemount.unmountd"
	StatusMachService = "com.juicemount.unmountd.status"
)

// Op names.
const (
	OpPing     = "ping"
	OpRegister = "register"
	OpReclaim  = "reclaim"
	OpRetire   = "retire"
	OpStatus   = "status"
	OpCancel   = "cancel"
	// OpPrepareMountpoint (E-11) creates an empty /Volumes/<name> owned by the
	// caller's uid, so a standard user mounts without an administrator
	// prompt. Service listener only. A daemon older than this op answers
	// bad_request ("unknown op"); callers fall back to their old route.
	OpPrepareMountpoint = "prepare_mountpoint"
)

// Liveness strings (core Liveness).
const (
	LivenessUnknown = "unknown"
	LivenessAlive   = "alive"
	LivenessDead    = "dead"
	LivenessWedged  = "wedged"
)

// Response codes. CodeOK and CodePending are not errors.
const (
	CodeOK              = "ok"
	CodePending         = "pending" // retire: the job is still running; Outcome is progress
	CodeBadRequest      = "bad_request"
	CodeNotAuthorized   = "not_authorized"
	CodeReceiptLimit    = "receipt_limit"
	CodeReceiptExists   = "receipt_exists"
	CodeNoReceipt       = "no_receipt"
	CodeInvalidReceipt  = "invalid_receipt"
	CodeIdentityRefused = "identity_refused"
	CodeOpIDReused      = "op_id_reused"
	CodePostState       = "post_state"
	CodeAlreadyBound    = "already_bound"
	CodeBusy            = "busy"
	CodeInternal        = "internal"
	CodeNotCancellable  = "not_cancellable"
)

// MaxRetireWait is the longest a daemon holds one retire request open.
const MaxRetireWait = 60_000 // milliseconds

// opIDPattern mirrors the core's receipt op id rule.
var opIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// ValidOpID reports whether id is a well-formed op id.
func ValidOpID(id string) bool { return opIDPattern.MatchString(id) }

// Request is one call. Exactly the arguments for Op may be present.
type Request struct {
	Op         string          `json:"op"`
	OpID       string          `json:"op_id,omitempty"`
	Register   *RegisterArgs   `json:"register,omitempty"`
	Retire     *RetireArgs     `json:"retire,omitempty"`
	Mountpoint *MountpointArgs `json:"mountpoint,omitempty"`
	WaitMillis int64           `json:"wait_ms,omitempty"` // retire only, 0..MaxRetireWait
}

// RegisterArgs is the owner's claim about a mount it just observed. The
// daemon proves it against a fresh mount-table snapshot before storing it.
type RegisterArgs struct {
	Type        string   `json:"type"` // "nfs" or "macfuse"
	FSID        [2]int32 `json:"fsid"`
	Token       string   `json:"token"` // 32 lowercase hex chars
	MntOnName   string   `json:"mntonname"`
	MntFromName string   `json:"mntfromname"`
	Generation  uint64   `json:"generation,omitempty"`
}

// RetireArgs is what the owner proved when asking for retirement.
type RetireArgs struct {
	Liveness string `json:"liveness"`
	EjectNow bool   `json:"eject_now,omitempty"`
}

// Response is one reply.
type Response struct {
	Code      string    `json:"code"`
	Message   string    `json:"message,omitempty"`
	Receipt   *Receipt  `json:"receipt,omitempty"`
	Outcome   *Outcome  `json:"outcome,omitempty"`
	Reclaimed bool      `json:"reclaimed,omitempty"`
	Ping      *PingInfo `json:"ping,omitempty"`
	// Mountpoint is set only in a reply to OpPrepareMountpoint, so clients
	// that never send that op never see the field.
	Mountpoint *MountpointResult `json:"mountpoint,omitempty"`
}

// MountpointArgs asks for one empty mountpoint directory directly under the
// daemon's volumes directory (/Volumes). There is no uid field: the owner is
// always the connection's euid. Nonce and Operation correlate the reply;
// Boot and the expected parent identity bind it to what the caller saw.
type MountpointArgs struct {
	Name              string `json:"name"`
	Nonce             string `json:"nonce"`     // 32 lowercase hex chars
	Operation         string `json:"operation"` // 32 lowercase hex chars
	Boot              string `json:"boot"`
	GID               uint32 `json:"gid"` // must be the caller's primary group
	ExpectedParentDev uint64 `json:"expected_parent_dev"`
	ExpectedParentIno uint64 `json:"expected_parent_ino"`
}

// Mountpoint result states.
const (
	MountpointCreated   = "created"   // made, chowned, verified; the only success
	MountpointRefused   = "refused"   // no effect on disk (NoEffects is true)
	MountpointUncertain = "uncertain" // something may have changed; never mount on it
)

// MountpointResult is the daemon's receipt. Request echoes the arguments.
type MountpointResult struct {
	Request    MountpointArgs `json:"request"`
	Path       string         `json:"path"`
	UID        uint32         `json:"uid"`
	State      string         `json:"state"`
	NoEffects  bool           `json:"no_effects"`
	ParentDev  uint64         `json:"parent_dev"`
	ParentIno  uint64         `json:"parent_ino"`
	LeafDev    uint64         `json:"leaf_dev"`
	LeafIno    uint64         `json:"leaf_ino"`
	BeforeUID  uint32         `json:"before_uid"`
	BeforeGID  uint32         `json:"before_gid"`
	BeforeMode uint32         `json:"before_mode"`
	AfterUID   uint32         `json:"after_uid"`
	AfterGID   uint32         `json:"after_gid"`
	AfterMode  uint32         `json:"after_mode"`
	Reason     string         `json:"reason,omitempty"`
}

// Receipt is the stored record, without the token.
type Receipt struct {
	UID         uint32   `json:"uid"`
	Boot        string   `json:"boot"`
	OpID        string   `json:"op_id"`
	Type        string   `json:"type"`
	FSID        [2]int32 `json:"fsid"`
	MntOnName   string   `json:"mntonname"`
	MntFromName string   `json:"mntfromname"`
	Generation  uint64   `json:"generation,omitempty"`
}

// Outcome mirrors the core's retirement progress.
type Outcome struct {
	OpID          string   `json:"op_id"`
	State         string   `json:"state"`
	Reason        string   `json:"reason,omitempty"`
	Syscalls      int      `json:"syscalls,omitempty"`
	Forced        bool     `json:"forced,omitempty"`
	StuckObserved bool     `json:"stuck_observed,omitempty"`
	Holders       []Holder `json:"holders,omitempty"`
	HoldersStale  bool     `json:"holders_stale,omitempty"`
	Descendants   []Entry  `json:"descendants,omitempty"`
	Anomaly       []Entry  `json:"anomaly,omitempty"`
	Err           string   `json:"err,omitempty"`
}

// ReasonUnmounted is the reason of a retirement whose own unmount call took the mount away.
const ReasonUnmounted = "fsid absent after unmount"

// LeftCleanly reports that an ordinary unmount took the mount away. The kernel refuses
// that while a program has a file open, so every file was closed. A forced unmount, and a
// mount that somebody else took away, prove nothing.
func (o Outcome) LeftCleanly() bool {
	return o.State == "RETIRED" && o.Reason == ReasonUnmounted && !o.Forced
}

// Terminal states (core State.terminal).
var terminalStates = map[string]bool{
	"RETIRED": true, "REFUSED_IDENTITY": true, "VOID": true, "FAILED": true, "ANOMALY": true,
}

// Terminal reports whether the outcome is final.
func (o Outcome) Terminal() bool { return terminalStates[o.State] }

// Holder names a process keeping the volume busy. Display only.
type Holder struct {
	PID   int32  `json:"pid"`
	UID   uint32 `json:"uid"`
	Name  string `json:"name"`
	Files int    `json:"files"`
}

// Entry is one mount-table row.
type Entry struct {
	FSID        [2]int32 `json:"fsid"`
	Owner       uint32   `json:"owner"`
	Type        string   `json:"type"`
	MntOnName   string   `json:"mntonname"`
	MntFromName string   `json:"mntfromname"`
}

// PingInfo describes the running daemon.
type PingInfo struct {
	Protocol int    `json:"protocol"`
	Channel  string `json:"channel"` // ChannelRelease or ChannelDev
	Role     string `json:"role"`    // the role this connection was admitted as
	UID      uint32 `json:"uid"`     // the euid the daemon sees for this connection
}

// ErrFraming is returned for any message that is not a well-formed v1 body.
var ErrFraming = errors.New("unmountd wire: malformed message")

func framing(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrFraming, fmt.Sprintf(format, args...))
}

// decodeStrict decodes exactly one JSON object with no unknown fields and
// nothing after it.
func decodeStrict(version int64, body []byte, v any) error {
	if version != ProtocolVersion {
		return framing("protocol version %d, want %d", version, ProtocolVersion)
	}
	if len(body) == 0 {
		return framing("empty body")
	}
	if len(body) > MaxBody {
		return framing("body %d bytes exceeds %d", len(body), MaxBody)
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return framing("%v", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return framing("trailing data after the body")
	}
	return nil
}

func encode(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxBody {
		return nil, framing("encoded body %d bytes exceeds %d", len(b), MaxBody)
	}
	return b, nil
}

// EncodeRequest validates and encodes a request body.
func EncodeRequest(r Request) ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return encode(r)
}

// DecodeRequest decodes and validates a request body.
func DecodeRequest(version int64, body []byte) (Request, error) {
	var r Request
	if err := decodeStrict(version, body, &r); err != nil {
		return Request{}, err
	}
	if err := r.Validate(); err != nil {
		return Request{}, err
	}
	return r, nil
}

// EncodeResponse encodes a response body.
func EncodeResponse(r Response) ([]byte, error) {
	if r.Code == "" {
		return nil, framing("response without code")
	}
	return encode(r)
}

// DecodeResponse decodes a response body.
func DecodeResponse(version int64, body []byte) (Response, error) {
	var r Response
	if err := decodeStrict(version, body, &r); err != nil {
		return Response{}, err
	}
	if r.Code == "" {
		return Response{}, framing("response without code")
	}
	return r, nil
}

// Validate checks that the request is well formed: a known op, a valid op
// id where one is needed, and exactly that op's arguments.
func (r Request) Validate() error {
	needOpID := true
	switch r.Op {
	case OpPing:
		needOpID = false
		if r.Register != nil || r.Retire != nil || r.Mountpoint != nil || r.WaitMillis != 0 {
			return framing("ping takes no arguments")
		}
	case OpRegister:
		if r.Register == nil || r.Retire != nil || r.Mountpoint != nil || r.WaitMillis != 0 {
			return framing("register takes register arguments only")
		}
		if err := r.Register.validate(); err != nil {
			return err
		}
	case OpRetire:
		if r.Retire == nil || r.Register != nil || r.Mountpoint != nil {
			return framing("retire takes retire arguments only")
		}
		switch r.Retire.Liveness {
		case LivenessUnknown, LivenessAlive, LivenessDead, LivenessWedged:
		default:
			return framing("retire liveness %q", r.Retire.Liveness)
		}
		if r.WaitMillis < 0 || r.WaitMillis > MaxRetireWait {
			return framing("retire wait %d ms outside 0..%d", r.WaitMillis, MaxRetireWait)
		}
	case OpReclaim, OpStatus, OpCancel:
		if r.Register != nil || r.Retire != nil || r.Mountpoint != nil || r.WaitMillis != 0 {
			return framing("%s takes no arguments", r.Op)
		}
	case OpPrepareMountpoint:
		needOpID = false
		if r.Mountpoint == nil || r.Register != nil || r.Retire != nil || r.WaitMillis != 0 {
			return framing("prepare_mountpoint takes mountpoint arguments only")
		}
		if !ValidMountpointName(r.Mountpoint.Name) || !validHex32(r.Mountpoint.Nonce) || !validHex32(r.Mountpoint.Operation) ||
			r.Mountpoint.Boot == "" || len(r.Mountpoint.Boot) > 128 || r.Mountpoint.GID == ^uint32(0) ||
			r.Mountpoint.ExpectedParentDev == 0 || r.Mountpoint.ExpectedParentIno == 0 {
			return framing("prepare_mountpoint arguments")
		}
	default:
		return framing("unknown op %q", r.Op)
	}
	if needOpID && !ValidOpID(r.OpID) {
		return framing("op id %q", r.OpID)
	}
	if !needOpID && r.OpID != "" {
		return framing("%s takes no op id", r.Op)
	}
	return nil
}

func validHex32(s string) bool {
	if len(s) != 32 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// reservedMountpointNames are /Volumes names macOS itself uses or may use
// for the system volumes. Compared with Unicode case folding.
var reservedMountpointNames = []string{
	"Macintosh HD", "Macintosh HD - Data", "Data", "Preboot", "Recovery", "VM", "Update",
	"xarts", "iSCPreboot", "Hardware", "System", "Volumes",
}

// hasFoldPrefix reports whether s starts with prefix under Unicode case
// folding, comparing whole runes.
func hasFoldPrefix(s, prefix string) bool {
	n := utf8.RuneCountInString(prefix)
	for i := range s {
		if n == 0 {
			return strings.EqualFold(s[:i], prefix)
		}
		n--
	}
	return n == 0 && strings.EqualFold(s, prefix)
}

// ValidMountpointName is the strict name rule for OpPrepareMountpoint: one
// path component of 1..255 bytes of valid UTF-8, no "/", "\\", ":", NUL,
// control, DEL, format or default-ignorable characters and no space other
// than U+0020, not hidden (leading "."), not a name macOS reserves, and not
// in Apple's "com.apple." namespace (both under case folding). The daemon
// re-checks it.
func ValidMountpointName(name string) bool {
	if name == "" || len(name) > 255 || !utf8.ValidString(name) || name[0] == '.' || strings.TrimSpace(name) != name {
		return false
	}
	for _, r := range name {
		if r == '/' || r == '\\' || r == ':' || r < 0x20 || r == 0x7f || r == utf8.RuneError || (r >= 0x80 && r < 0xa0) ||
			unicode.Is(unicode.Cf, r) || unicode.In(r, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector) ||
			(unicode.IsSpace(r) || unicode.Is(unicode.Zs, r)) && r != ' ' {
			return false
		}
	}
	for _, reserved := range reservedMountpointNames {
		if strings.EqualFold(name, reserved) {
			return false
		}
	}
	return !hasFoldPrefix(name, "com.apple.")
}

// validate is a shape check only. The daemon's core re-validates every
// field against the live mount table; this just refuses obvious garbage
// before it crosses the privilege boundary.
func (a *RegisterArgs) validate() error {
	if a.Type != "nfs" && a.Type != "macfuse" {
		return framing("register type %q", a.Type)
	}
	if a.FSID == [2]int32{} {
		return framing("register fsid is zero")
	}
	if len(a.Token) != 32 {
		return framing("register token length %d", len(a.Token))
	}
	if a.MntOnName == "" || len(a.MntOnName) >= 1024 || a.MntFromName == "" || len(a.MntFromName) >= 1024 {
		return framing("register kernel strings out of range")
	}
	return nil
}
