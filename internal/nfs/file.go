package nfs

import (
	"errors"
	"hash/fnv"
	"io"
	"math"
	"os"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/lelanddutcher/juicemount/internal/nfs/file"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// FileAttribute holds metadata about a filesystem object
type FileAttribute struct {
	Type                FileType
	FileMode            uint32
	Nlink               uint32
	UID                 uint32
	GID                 uint32
	Filesize            uint64
	Used                uint64
	SpecData            [2]uint32
	FSID                uint64
	Fileid              uint64
	Atime, Mtime, Ctime FileTime
}

// FileType represents a NFS File Type
type FileType uint32

// Enumeration of NFS FileTypes
const (
	FileTypeRegular FileType = iota + 1
	FileTypeDirectory
	FileTypeBlock
	FileTypeCharacter
	FileTypeLink
	FileTypeSocket
	FileTypeFIFO
)

func (f FileType) String() string {
	switch f {
	case FileTypeRegular:
		return "Regular"
	case FileTypeDirectory:
		return "Directory"
	case FileTypeBlock:
		return "Block Device"
	case FileTypeCharacter:
		return "Character Device"
	case FileTypeLink:
		return "Symbolic Link"
	case FileTypeSocket:
		return "Socket"
	case FileTypeFIFO:
		return "FIFO"
	default:
		return "Unknown"
	}
}

// Mode provides the OS interpreted mode of the file attributes
func (f *FileAttribute) Mode() os.FileMode {
	return os.FileMode(f.FileMode)
}

// FileCacheAttribute is the subset of FileAttribute used by
// wcc_attr
type FileCacheAttribute struct {
	Filesize     uint64
	Mtime, Ctime FileTime
}

// AsCache provides the wcc view of the file attributes
func (f FileAttribute) AsCache() *FileCacheAttribute {
	wcc := FileCacheAttribute{
		Filesize: f.Filesize,
		Mtime:    f.Mtime,
		Ctime:    f.Ctime,
	}
	return &wcc
}

// ChangeTimeInfo may be implemented by an os.FileInfo whose inode status
// change time (ctime) differs from its modification time (mtime). When
// absent or zero, ToFileAttribute falls back to OS stat ctime if present,
// and finally to Mtime.
type ChangeTimeInfo interface {
	ChangeTime() time.Time
}

// ToFileAttribute creates an NFS fattr3 struct from an OS.FileInfo.
func ToFileAttribute(info os.FileInfo, filePath string) *FileAttribute {
	attr, _ := toFileAttribute(info, filePath, false)
	return attr
}

// ToFileAttributeWithIdentity also reports whether Fileid came from a real
// syscall.Stat_t inode. A pathname hash is useful for generic attributes but
// cannot authorize an identity-sensitive rename.
func ToFileAttributeWithIdentity(info os.FileInfo, filePath string) (*FileAttribute, bool) {
	return toFileAttribute(info, filePath, true)
}

func toFileAttribute(info os.FileInfo, filePath string, wantProof bool) (*FileAttribute, bool) {
	f := FileAttribute{}
	proven := false

	m := info.Mode()
	f.FileMode = uint32(m)
	if info.IsDir() {
		f.Type = FileTypeDirectory
	} else if m&os.ModeSymlink != 0 {
		f.Type = FileTypeLink
	} else if m&os.ModeCharDevice != 0 {
		f.Type = FileTypeCharacter
	} else if m&os.ModeDevice != 0 {
		f.Type = FileTypeBlock
	} else if m&os.ModeSocket != 0 {
		f.Type = FileTypeSocket
	} else if m&os.ModeNamedPipe != 0 {
		f.Type = FileTypeFIFO
	} else {
		f.Type = FileTypeRegular
	}
	// The number of hard links to the file.
	f.Nlink = 1

	a := file.GetInfo(info)
	if a != nil {
		f.Nlink = a.Nlink
		f.UID = a.UID
		f.GID = a.GID
		f.SpecData = [2]uint32{a.Major, a.Minor}
		f.Fileid = a.Fileid
		if wantProof {
			if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil && st.Ino != 0 && st.Ino == a.Fileid {
				proven = true
			}
		}
		if nfsTrace {
			Log.Infof("TRACE attr path=%q fileid=%d type=%d src=info", filePath, f.Fileid, f.Type)
		}
	} else {
		hasher := fnv.New64()
		_, _ = hasher.Write([]byte(filePath))
		f.Fileid = hasher.Sum64()
		if nfsTrace {
			Log.Infof("TRACE attr path=%q fileid=%d type=%d src=HASH infoType=%T", filePath, f.Fileid, f.Type, info)
		}
	}

	f.Filesize = uint64(info.Size())
	f.Used = uint64(info.Size())
	f.Atime = ToNFSTime(info.ModTime())
	f.Mtime = f.Atime
	var ctime time.Time
	if ct, ok := info.(ChangeTimeInfo); ok {
		ctime = ct.ChangeTime()
	}
	if (ctime.IsZero() || ctime.UnixNano() <= 0) && a != nil {
		ctime = a.Ctime
	}
	if !ctime.IsZero() && ctime.UnixNano() > 0 {
		f.Ctime = ToNFSTime(ctime)
	} else {
		f.Ctime = f.Mtime
	}
	return &f, proven
}

// [JM5] Pre-serialized GETATTR response support.
// FileAttribute is 21 uint32-sized XDR fields = 84 bytes.
// The GETATTR response body is: NFSStatusOk(4) + fattr3(84) = 88 bytes.
const preSerializedGetAttrSize = 88

// PreSerializeGetAttrBody encodes the GETATTR response body (status + fattr3)
// into a fixed-size byte slice that can be cached and reused without any
// XDR marshaling overhead on subsequent calls.
func PreSerializeGetAttrBody(attr *FileAttribute) []byte {
	buf := make([]byte, preSerializedGetAttrSize)
	// NFSStatusOk = 0
	putUint32(buf[0:4], uint32(NFSStatusOk))
	// fattr3 fields (all XDR uint32 or uint64, big-endian)
	putUint32(buf[4:8], uint32(attr.Type))
	putUint32(buf[8:12], attr.FileMode)
	putUint32(buf[12:16], attr.Nlink)
	putUint32(buf[16:20], attr.UID)
	putUint32(buf[20:24], attr.GID)
	putUint64(buf[24:32], attr.Filesize)
	putUint64(buf[32:40], attr.Used)
	putUint32(buf[40:44], attr.SpecData[0])
	putUint32(buf[44:48], attr.SpecData[1])
	putUint64(buf[48:56], attr.FSID)
	putUint64(buf[56:64], attr.Fileid)
	putUint32(buf[64:68], attr.Atime.Seconds)
	putUint32(buf[68:72], attr.Atime.Nseconds)
	putUint32(buf[72:76], attr.Mtime.Seconds)
	putUint32(buf[76:80], attr.Mtime.Nseconds)
	putUint32(buf[80:84], attr.Ctime.Seconds)
	putUint32(buf[84:88], attr.Ctime.Nseconds)
	return buf
}

func putUint32(b []byte, v uint32) {
	_ = b[3]
	b[0] = byte(v >> 24)
	b[1] = byte(v >> 16)
	b[2] = byte(v >> 8)
	b[3] = byte(v)
}

func putUint64(b []byte, v uint64) {
	_ = b[7]
	b[0] = byte(v >> 56)
	b[1] = byte(v >> 48)
	b[2] = byte(v >> 40)
	b[3] = byte(v >> 32)
	b[4] = byte(v >> 24)
	b[5] = byte(v >> 16)
	b[6] = byte(v >> 8)
	b[7] = byte(v)
}

// tryStat attempts to create a FileAttribute from a path.
func tryStat(fs billy.Filesystem, path []string) *FileAttribute {
	fullPath := fs.Join(path...)
	attrs, err := fs.Lstat(fullPath)
	if err != nil || attrs == nil {
		Log.Errorf("err loading attrs for %s: %v", fs.Join(path...), err)
		return nil
	}
	return ToFileAttribute(attrs, fullPath)
}

// CachedInfoProvider is the fast-path interface for billy.File implementations
// that have already loaded the file's metadata at Open time. When a handle
// implements this, onRead uses the cached info for both the size-clamp and
// the post-op attrs, skipping two FUSE Stat round-trips per NFS READ RPC.
//
// QA-31 (2026-05-25): adding this interface unlocked Resolve playback. The
// per-RPC Stat amplification was the dominant cost on cached reads (~640ms
// mean READ for chunks JuiceFS serves in microseconds).
//
// Returning a non-nil os.FileInfo supplies the handle's attributes for size-
// clamping and post-op attrs; returning nil omits post_op_attr rather than
// falling back to a separate path-based tryStat (which could describe a
// different file than the open handle).
type CachedInfoProvider interface {
	CachedInfo() os.FileInfo
}

// readAdmissionProvider keeps one generation across READ's size decision,
// subreads, and response encoding. A mutation can invalidate it without
// holding a lock across backend I/O.
type readAdmissionProvider interface {
	BeginReadAdmission() (check func() error, release func(), err error)
}

// completeCachedSizer reports a current-process complete-body proof bound to
// this handle. A cold read may establish it during ReadAt; callers query before
// and after reading, then retain readAdmissionProvider's final reply check.
// A rejected proof returns an error; callers must not reuse its old size.
type completeCachedSizer interface {
	CompleteCachedSize() (size int64, available bool, err error)
}

// ResidentRead is an immutable, fully verified local range and a terminal
// boundary for this local snapshot. Check revokes it if its identity, ancestry,
// writer, selected volume, or cache mapping changes before reply publication.
type ResidentRead struct {
	Data  []byte
	Size  int64
	Check func() error
}

// ReadPlaceGiver is a file whose READ may have to wait for a far server. Before
// such a READ waits it calls leave: that gives its place among the READs that
// the server works on (DataReadRPCSemaphoreSize) to another READ, for example of
// a file that is on this machine. The READ does not take a place again: what is
// left of its work is the answer.
//
// leave is only for the goroutine of the READ, and only during the calls that
// the READ makes on the file.
type ReadPlaceGiver interface {
	GiveReadPlace(leave func())
}

// serverAsker is a file whose READ may have to ask the server something before
// it can be answered from this machine. nil: nothing to ask. The question is
// asked while the READ holds no place and no buffer.
type serverAsker interface {
	ServerQuestion(offset uint64, count uint32) func() error
}

type residentReadPreparer interface {
	PrepareResidentRead(offset uint64, count uint32) (*ResidentRead, error)
}

// authoritativeSizer must return the actual size or an error, never a mirror
// fallback that could turn an unavailable backend into a false short EOF.
type authoritativeSizer interface {
	AuthoritativeSize() (int64, error)
}

// liveSizer, if implemented by a read handle, returns the AUTHORITATIVE current
// size of the backing file (an fstat of the open FUSE fd). onRead uses it to
// rescue a read whose open-time snapshot size would truncate it because the
// metadata mirror lagged stale-low during a drain burst (task #65). ok=false
// means unavailable (no fd / wedge timeout) -> fall back to fs.Stat.
type liveSizer interface {
	LiveSize() (int64, bool)
}

// incompleteReader, if implemented by a read handle, reports whether a read at
// `off` would land in a not-yet-written region of a file that is STILL ARRIVING
// (the write spool): off is at/past the readable contiguous prefix but below the
// high-water of expected bytes, and the writer is still active. When true, onRead
// must JUKEBOX-hold the read (the client retries until the bytes land / the file
// drains) instead of reporting EOF — reporting EOF at an in-flight hole lets a
// client treat a partially-arrived file as COMPLETE (silent truncation, task
// #65). The size-clamp zeroes Count for off >= size and never reaches the handle's
// ReadAt for large reads, so this gate lives in onRead's size-clamp itself.
type incompleteReader interface {
	IncompleteAt(off int64) bool
}

// eofReadObserver receives zero-byte EOF reads that return before calling ReadAt
// (e.g. wide-read size clamp on an empty file).
type eofReadObserver interface {
	NoteReadEOF(off int64)
}

// tryCachedStat returns a FileAttribute synthesized from a handle's cached
// info, and provided=true when fh implements CachedInfoProvider. fullPath is
// used only for the file-id fallback (when Sys() doesn't carry an inode).
// When provided is true and the returned attribute is nil, the caller must
// omit post_op_attr rather than falling back to a separate path lookup.
func tryCachedStat(fh interface{}, fullPath string) (*FileAttribute, bool) {
	cp, ok := fh.(CachedInfoProvider)
	if !ok {
		return nil, false
	}
	info := cp.CachedInfo()
	if info == nil {
		return nil, true
	}
	return ToFileAttribute(info, fullPath), true
}

// WriteWcc writes the `wcc_data` representation of an object.
func WriteWcc(writer io.Writer, pre *FileCacheAttribute, post *FileAttribute) error {
	if pre == nil {
		if err := xdr.Write(writer, uint32(0)); err != nil {
			return err
		}
	} else {
		if err := xdr.Write(writer, uint32(1)); err != nil {
			return err
		}
		if err := xdr.Write(writer, *pre); err != nil {
			return err
		}
	}
	if post == nil {
		if err := xdr.Write(writer, uint32(0)); err != nil {
			return err
		}
	} else {
		if err := xdr.Write(writer, uint32(1)); err != nil {
			return err
		}
		if err := xdr.Write(writer, *post); err != nil {
			return err
		}
	}
	return nil
}

// WritePostOpAttrs writes the `post_op_attr` representation of a files attributes
func WritePostOpAttrs(writer io.Writer, post *FileAttribute) error {
	if post == nil {
		if err := xdr.Write(writer, uint32(0)); err != nil {
			return err
		}
	} else {
		if err := xdr.Write(writer, uint32(1)); err != nil {
			return err
		}
		if err := xdr.Write(writer, *post); err != nil {
			return err
		}
	}
	return nil
}

// SetFileAttributes represents a command to update some metadata
// about a file.
type SetFileAttributes struct {
	SetMode  *uint32
	SetUID   *uint32
	SetGID   *uint32
	SetSize  *uint64
	SetAtime *time.Time
	SetMtime *time.Time
	mtimeNow bool // SetMtime is this server's time, not one the client chose
}

// FileTruncater is an optional filesystem capability for handling an
// authoritative SETATTR{size} without opening the file through the generic
// billy write path. Filesystems that return handled=false retain the default
// OpenFile+Truncate behavior below.
//
// JuiceMount uses this seam while its remote backend is unavailable: a safe
// whole-file replacement (truncate-to-zero followed by WRITE RPCs) can begin
// in the durable local spool, while an unsafe partial in-place truncate can
// fail promptly instead of blocking inside FUSE until the route recovers.
type FileTruncater interface {
	TruncateFile(file string, size int64) (handled bool, err error)
}

// Apply uses a `Change` implementation to set defined attributes on a
// provided file.
func (s *SetFileAttributes) Apply(changer billy.Change, fs billy.Filesystem, file string) error {
	curOS, err := fs.Lstat(file)
	if errors.Is(err, os.ErrNotExist) {
		return &NFSStatusError{NFSStatusNoEnt, os.ErrNotExist}
	} else if errors.Is(err, os.ErrPermission) {
		return &NFSStatusError{NFSStatusAccess, os.ErrPermission}
	} else if err != nil {
		return nfsStatusErrorFrom(err)
	}
	curr := ToFileAttribute(curOS, file)

	if s.SetMode != nil {
		mode := os.FileMode(*s.SetMode) & os.ModePerm
		if mode != curr.Mode().Perm() {
			if changer == nil {
				return &NFSStatusError{NFSStatusNotSupp, os.ErrPermission}
			}
			if err := changer.Chmod(file, mode); err != nil {
				if errors.Is(err, os.ErrPermission) {
					return &NFSStatusError{NFSStatusAccess, os.ErrPermission}
				}
				// Wrap: a raw error here would escape to the RPC error
				// formatter as SYSTEM_ERR (no NFS body) → client EBADRPC.
				return nfsStatusErrorFrom(err)
			}
		}
	}
	if s.SetUID != nil || s.SetGID != nil {
		euid := curr.UID
		if s.SetUID != nil {
			euid = *s.SetUID
		}
		egid := curr.GID
		if s.SetGID != nil {
			egid = *s.SetGID
		}
		if euid != curr.UID || egid != curr.GID {
			if changer == nil {
				return &NFSStatusError{NFSStatusNotSupp, os.ErrPermission}
			}
			if err := changer.Lchown(file, int(euid), int(egid)); err != nil {
				if errors.Is(err, os.ErrPermission) {
					return &NFSStatusError{NFSStatusAccess, os.ErrPermission}
				}
				return nfsStatusErrorFrom(err)
			}
		}
	}
	if s.SetSize != nil {
		if curr.Mode()&os.ModeSymlink != 0 {
			return &NFSStatusError{NFSStatusNotSupp, os.ErrInvalid}
		}
		handled := false
		if truncater, ok := fs.(FileTruncater); ok {
			if *s.SetSize > math.MaxInt64 {
				return &NFSStatusError{NFSStatusInval, os.ErrInvalid}
			}
			handled, err = truncater.TruncateFile(file, int64(*s.SetSize))
			if err != nil {
				return nfsStatusErrorFrom(err)
			}
		}
		if !handled {
			fp, err := fs.OpenFile(file, os.O_WRONLY|os.O_EXCL, 0)
			if errors.Is(err, os.ErrPermission) {
				return &NFSStatusError{NFSStatusAccess, err}
			} else if err != nil {
				return nfsStatusErrorFrom(err)
			}
			// From here on fp MUST be closed on every path. The backing
			// handler counts open write handles (JuiceMount's spool entries
			// refcount them); a dropped handle blocks idle-finalize forever —
			// the entry sits in `writing` state, never drains, and leaks its
			// capacity reservation (Phase-1 BUG 2, 43 stuck entries).
			if *s.SetSize > math.MaxInt64 {
				_ = fp.Close()
				return &NFSStatusError{NFSStatusInval, os.ErrInvalid}
			}
			if err := fp.Truncate(int64(*s.SetSize)); err != nil {
				_ = fp.Close()
				return nfsStatusErrorFrom(err)
			}
			if err := fp.Close(); err != nil {
				return nfsStatusErrorFrom(err)
			}
		}
	}

	if s.SetAtime != nil || s.SetMtime != nil {
		atime := curr.Atime.Native()
		if s.SetAtime != nil {
			atime = s.SetAtime
		}
		// A zero mtime leaves the date alone. The one read above is not
		// written back: a WRITE can have moved it since.
		mtime := &time.Time{}
		if s.SetMtime != nil {
			mtime = s.SetMtime
		}
		// A new size dates the file already, so "now" beside it is no second change.
		if !(s.SetSize != nil && s.mtimeNow) {
			if changer == nil {
				return &NFSStatusError{NFSStatusNotSupp, os.ErrPermission}
			}
			if err := changer.Chtimes(file, *atime, *mtime); err != nil {
				if errors.Is(err, os.ErrPermission) {
					return &NFSStatusError{NFSStatusAccess, err}
				}
				return nfsStatusErrorFrom(err)
			}
		}
	}
	return nil
}

// Mode returns a mode if specified or the provided default mode.
func (s *SetFileAttributes) Mode(def os.FileMode) os.FileMode {
	if s.SetMode != nil {
		return os.FileMode(*s.SetMode) & os.ModePerm
	}
	return def
}

// ReadSetFileAttributes reads an sattr3 xdr stream into a go struct.
func ReadSetFileAttributes(r io.Reader) (*SetFileAttributes, error) {
	attrs := SetFileAttributes{}
	hasMode, err := xdr.ReadUint32(r)
	if err != nil {
		return nil, err
	}
	if hasMode != 0 {
		mode, err := xdr.ReadUint32(r)
		if err != nil {
			return nil, err
		}
		attrs.SetMode = &mode
	}
	hasUID, err := xdr.ReadUint32(r)
	if err != nil {
		return nil, err
	}
	if hasUID != 0 {
		uid, err := xdr.ReadUint32(r)
		if err != nil {
			return nil, err
		}
		attrs.SetUID = &uid
	}
	hasGID, err := xdr.ReadUint32(r)
	if err != nil {
		return nil, err
	}
	if hasGID != 0 {
		gid, err := xdr.ReadUint32(r)
		if err != nil {
			return nil, err
		}
		attrs.SetGID = &gid
	}
	hasSize, err := xdr.ReadUint32(r)
	if err != nil {
		return nil, err
	}
	if hasSize != 0 {
		var size uint64
		attrs.SetSize = &size
		if err := xdr.Read(r, &size); err != nil {
			return nil, err
		}
	}
	aTime, err := xdr.ReadUint32(r)
	if err != nil {
		return nil, err
	}
	if aTime == 1 {
		now := time.Now()
		attrs.SetAtime = &now
	} else if aTime == 2 {
		t := FileTime{}
		if err := xdr.Read(r, &t); err != nil {
			return nil, err
		}
		attrs.SetAtime = t.Native()
	}
	mTime, err := xdr.ReadUint32(r)
	if err != nil {
		return nil, err
	}
	if mTime == 1 {
		now := time.Now()
		attrs.SetMtime, attrs.mtimeNow = &now, true
	} else if mTime == 2 {
		t := FileTime{}
		if err := xdr.Read(r, &t); err != nil {
			return nil, err
		}
		attrs.SetMtime = t.Native()
	}
	return &attrs, nil
}
