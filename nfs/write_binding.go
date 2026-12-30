package nfs

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

func (f *writeFile) noteRead(n int, readErr error) {
	if f == nil || f.handler == nil {
		return
	}
	if n <= 0 && !errors.Is(readErr, io.EOF) {
		return
	}
	info, err := f.fileInfo()
	if err != nil || !info.Mode().IsRegular() {
		return
	}
	if n == 0 && info.Size() != 0 {
		return
	}
	if ino := statInode(info); ino != 0 && !syntheticInode(ino) {
		f.handler.used.is(f.name, usedFile{file: ino, size: info.Size(), mtimeNs: info.ModTime().UnixNano(), exact: true})
	}
}

func (f *writeFile) ReadAt(p []byte, off int64) (int, error) {
	r, err := f.handler.beginReadAdmission(f.name)
	if err != nil {
		return 0, err
	}
	var n int
	var readErr error
	if f.inPlace != nil {
		n, readErr = f.inPlace.ReadAt(p, off)
	} else {
		n, readErr = f.File.ReadAt(p, off)
	}
	r.finishBytes(p, &n, &readErr)
	f.noteRead(n, readErr)
	return n, readErr
}

func (f *writeFile) Read(p []byte) (int, error) {
	r, err := f.handler.beginReadAdmission(f.name)
	if err != nil {
		return 0, err
	}
	var n int
	var readErr error
	if f.inPlace != nil {
		n, readErr = f.inPlace.ReadAt(p, f.inPlace.pos)
		f.inPlace.pos += int64(n)
	} else {
		n, readErr = f.File.Read(p)
	}
	r.finishBytes(p, &n, &readErr)
	f.noteRead(n, readErr)
	return n, readErr
}

func (f *writeFile) Stat() (os.FileInfo, error) {
	if err := f.handler.namespace.servingError(f.name); err != nil {
		return nil, err
	}
	return f.fileInfo()
}

func (f *writeFile) Seek(offset int64, whence int) (int64, error) {
	if f.inPlace != nil {
		return f.inPlace.Seek(offset, whence)
	}
	return f.File.Seek(offset, whence)
}

// fileInfo is the open file, and nameInfo the one that the name leads to now. With
// the engine without a mount one look tells both (engine_inplace.go).
func (f *writeFile) fileInfo() (os.FileInfo, error) {
	if f.inPlace != nil {
		return f.inPlace.Stat()
	}
	return f.File.Stat()
}

func (f *writeFile) nameInfo() (os.FileInfo, error) {
	if f.inPlace != nil {
		return f.inPlace.Stat()
	}
	return os.Stat(f.fusePath)
}

// oneFile is os.SameFile, also for what the engine says about a file.
func oneFile(a, b os.FileInfo) bool {
	x, ok := a.(engineFileInfo)
	if !ok {
		return os.SameFile(a, b)
	}
	y, ok := b.(engineFileInfo)
	return ok && x.a.Ino != 0 && x.a.Ino == y.a.Ino
}

func (f *writeFile) BeginReadAdmission() (func() error, func(), error) {
	r, err := f.handler.beginReadAdmission(f.name)
	if err != nil {
		return nil, nil, err
	}
	return r.check, r.release, nil
}

// descriptorInfo is the file behind the descriptor. The pool keeps a descriptor
// that wrote, also when another client then deletes or replaces its file. The
// server knows that file no more, and the mount says "no such file"; macFUSE says
// "device not configured" from then on. That is a conflict like a descriptor of
// another file, and not the state of the name: the name has to be opened again.
func (f *writeFile) descriptorInfo() (os.FileInfo, error) {
	if f.inPlace != nil {
		return f.inPlace.Stat()
	}
	stat := (*os.File).Stat
	if f.handler.testWriteFDStat != nil {
		stat = f.handler.testWriteFDStat
	}
	info, err := stat(f.File)
	if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENXIO) || errors.Is(err, syscall.ESTALE) {
		return nil, fmt.Errorf("%w: the open file is gone: %v", metadata.ErrMirrorConflict, err) // not ErrNotExist: the name can have a file
	}
	return info, err
}

// bind runs while the foreground namespace owns this pathname. The mirror
// token is not a backing identity: pooled descriptors must be checked too.
func (f *writeFile) bind(expected metadata.MirrorToken) error {
	if expected.Incarnation == "" {
		return metadata.ErrMirrorConflict
	}
	info, err := f.descriptorInfo()
	if err != nil {
		return err
	}
	current, err := f.nameInfo()
	if err != nil {
		return err
	}
	if !oneFile(info, current) {
		return metadata.ErrMirrorConflict
	}
	got, err := f.handler.store.CaptureMirror(f.name)
	if err != nil {
		return err
	}
	if got != expected {
		return metadata.ErrMirrorConflict
	}
	f.bound, f.identity = expected, info
	return nil
}

// validateBinding captures the revision BEFORE a syscall. Other writes may
// advance it, but this handle's immutable incarnation and descriptor cannot
// change. The caller owns both the per-path mutation lock and namespace.
func (f *writeFile) validateBinding() (metadata.MirrorToken, error) {
	if f.closed {
		return metadata.MirrorToken{}, os.ErrClosed
	}
	expected, err := f.handler.store.CaptureMirror(f.name)
	if err != nil {
		return metadata.MirrorToken{}, err
	}
	if f.bound.Incarnation == "" || expected.Incarnation != f.bound.Incarnation || expected.Path != f.bound.Path {
		return metadata.MirrorToken{}, metadata.ErrMirrorConflict
	}
	info, err := f.descriptorInfo()
	if err != nil {
		return metadata.MirrorToken{}, err
	}
	current, err := f.nameInfo()
	if err != nil {
		return metadata.MirrorToken{}, err
	}
	if !oneFile(f.identity, info) || !oneFile(info, current) {
		return metadata.MirrorToken{}, metadata.ErrMirrorConflict
	}
	return expected, nil
}

func (f *writeFile) release() {
	if f.closed {
		return
	}
	f.closed = true
	f.handler.decActiveWriter(f.name)
	if f.inPlace != nil {
		f.inPlace.close()
	} else if f.fdPool != nil {
		f.fdPool.ReleaseWrite(f.fusePath)
	} else {
		_ = f.File.Close()
	}
}

func fileIdentity(info os.FileInfo) (string, error) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", metadata.ErrMirrorConflict
	}
	return fmt.Sprintf("%d:%d", stat.Dev, stat.Ino), nil
}

func currentMountGeneration(root string) (string, error) {
	if ok, reason := pin.FUSEIdentityFresh(); !ok {
		return "", fmt.Errorf("fuse identity: %s: %w", reason, pin.ErrFUSEIdentityGate)
	}
	info, err := os.Stat(root)
	if err != nil {
		return "", err
	}
	identity, err := fileIdentity(info)
	if err != nil {
		return "", err
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(root, &fs); err != nil {
		return "", err
	}
	return fmt.Sprintf("fsid=%v,root=%s", fs.Fsid, identity), nil
}

func verifyCreatedFileMount(f *os.File, root, expected string) error {
	if err := pin.FUSEIdentityCheckFD(f.Fd()); err != nil {
		return err
	}
	current, err := currentMountGeneration(root)
	if err != nil {
		return err
	}
	if current != expected {
		return metadata.ErrMirrorConflict
	}
	var fileFS, rootFS syscall.Statfs_t
	if err := syscall.Fstatfs(int(f.Fd()), &fileFS); err != nil {
		return err
	}
	if err := syscall.Statfs(root, &rootFS); err != nil {
		return err
	}
	if fileFS.Fsid != rootFS.Fsid {
		return metadata.ErrMirrorConflict
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	byPath, err := os.Stat(f.Name())
	if err != nil {
		return err
	}
	if !os.SameFile(info, byPath) {
		return metadata.ErrMirrorConflict
	}
	return nil
}

func (f *writeFile) mutationIdentity() (backing, mount string, size int64, err error) {
	if f.inPlace != nil {
		info, err := f.inPlace.Stat()
		if err != nil {
			return "", "", 0, err
		}
		if !oneFile(f.identity, info) {
			return "", "", 0, metadata.ErrMirrorConflict
		}
		return fmt.Sprintf("0:%d", statInode(info)), "engine", info.Size(), nil
	}
	// Each statfs of the mount costs JuiceFS two round trips to the database, and an
	// operation asked six times. The device of the descriptor, which fstat tells,
	// says the same about the mountpoint's own volume (FUSEIdentityCheckDev), and
	// the id of a mounted file system is asked once for each device (mountIDs).
	info, err := f.File.Stat()
	if err != nil {
		if gate := pin.FUSEIdentityCheckFD(f.File.Fd()); gate != nil {
			return "", "", 0, gate // as before: a mount that is gone is named as that
		}
		return "", "", 0, err
	}
	fileDev, ok := deviceOf(info)
	if !ok {
		return "", "", 0, metadata.ErrMirrorConflict
	}
	if err := pin.FUSEIdentityCheckDev(fileDev); err != nil {
		return "", "", 0, err
	}
	if !os.SameFile(f.identity, info) {
		return "", "", 0, metadata.ErrMirrorConflict
	}
	backing, err = fileIdentity(info)
	if err != nil {
		return "", "", 0, err
	}
	root, err := os.Stat(f.handler.fusePath)
	if err != nil {
		return "", "", 0, err
	}
	rootIdentity, err := fileIdentity(root)
	if err != nil {
		return "", "", 0, err
	}
	rootDev, ok := deviceOf(root)
	if !ok {
		return "", "", 0, metadata.ErrMirrorConflict
	}
	fileFS, err := f.handler.mountIDs.of(fileDev, func(st *syscall.Statfs_t) error { return syscall.Fstatfs(int(f.File.Fd()), st) })
	if err != nil {
		return "", "", 0, err
	}
	rootFS, err := f.handler.mountIDs.of(rootDev, func(st *syscall.Statfs_t) error { return syscall.Statfs(f.handler.fusePath, st) })
	if err != nil {
		return "", "", 0, err
	}
	if fileFS != rootFS {
		return "", "", 0, metadata.ErrMirrorConflict
	}
	mount = fmt.Sprintf("fsid=%v,root=%s", fileFS, rootIdentity)
	return backing, mount, info.Size(), nil
}

func deviceOf(info os.FileInfo) (uint64, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return uint64(st.Dev), true //nolint:unconvert // int32 on Darwin
}

// mountIDs keeps the id (statfs f_fsid) of each mounted file system by its device
// (st_dev). Both are given to a file system when it is mounted and stay until it is
// unmounted, and a descriptor of a mount that is gone answers no fstat. So what is
// kept here is what statfs would say.
type mountIDs struct {
	mu  sync.Mutex
	ids map[uint64]syscall.Fsid
	ask func(func(*syscall.Statfs_t) error, *syscall.Statfs_t) error // tests count the calls
}

func (m *mountIDs) of(dev uint64, statfs func(*syscall.Statfs_t) error) (syscall.Fsid, error) {
	m.mu.Lock()
	id, ok := m.ids[dev]
	m.mu.Unlock()
	if ok {
		return id, nil
	}
	var st syscall.Statfs_t
	var err error
	if m.ask != nil {
		err = m.ask(statfs, &st)
	} else {
		err = statfs(&st)
	}
	if err != nil {
		return syscall.Fsid{}, err
	}
	m.mu.Lock()
	if m.ids == nil || len(m.ids) >= 64 {
		m.ids = make(map[uint64]syscall.Fsid)
	}
	m.ids[dev] = st.Fsid
	m.mu.Unlock()
	return st.Fsid, nil
}

func (f *writeFile) verifyMutation(m metadata.OnlineMutation) error {
	backing, mount, size, err := f.mutationIdentity()
	if err != nil {
		return err
	}
	current, err := f.nameInfo()
	if err != nil {
		return err
	}
	info, err := f.fileInfo()
	if err != nil {
		return err
	}
	if backing != m.BackingIdentity || mount != m.MountGeneration || size != m.TargetEOF || !oneFile(info, current) {
		return metadata.ErrMirrorConflict
	}
	return nil
}

// inPlaceProof holds the pre-operation snapshot needed to prove that an in-place
// write or truncate produced the exact post-operation server state (no racing
// teammate edited the file between the mutation and publication).
// Expected block digests are computed only while a waiting rename in firstTries
// already tracks f.name before the mutation starts. Without a pre-op digest,
// neither mount nor direct advances remembered renames.
type inPlaceProof struct {
	before         *metadata.Entry
	preExact       *metadata.Entry
	preCtimeNs     int64
	expectedBlocks *trackedBlocks
	checkBlocks    []int
	unverified     bool
	hasExpected    bool
}

func (f *writeFile) readRangeForProof(off, size int64) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	buf := make([]byte, size)
	if f.inPlace != nil {
		n, err := f.inPlace.ReadAt(buf, off)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if int64(n) != size {
			return nil, io.ErrUnexpectedEOF
		}
		return buf, nil
	}
	n, err := f.File.ReadAt(buf, off)
	if err != nil && (errors.Is(err, syscall.EBADF) || errors.Is(err, os.ErrPermission)) {
		rf, openErr := os.Open(f.fusePath)
		if openErr != nil {
			return nil, openErr
		}
		defer rf.Close()
		fi, statErr := rf.Stat()
		if statErr != nil || !os.SameFile(f.identity, fi) {
			return nil, metadata.ErrMirrorConflict
		}
		n, err = rf.ReadAt(buf, off)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if int64(n) != size {
			return nil, io.ErrUnexpectedEOF
		}
		return buf, nil
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if int64(n) != size {
		return nil, io.ErrUnexpectedEOF
	}
	return buf, nil
}

func (f *writeFile) hashFileBlocks(size int64) (*trackedBlocks, [32]byte, error) {
	var zero [32]byte
	if size < 0 || size > comparedInACall {
		return nil, zero, io.ErrUnexpectedEOF
	}
	blocks := &trackedBlocks{
		size:   size,
		hashes: make([][32]byte, numProofBlocks(size)),
	}
	whole := sha256.New()
	for b := range len(blocks.hashes) {
		off := int64(b) * proofBlockSize
		want := clampProofBlockLen(size - off)
		chunk, err := f.readRangeForProof(off, want)
		if err != nil {
			return nil, zero, err
		}
		blocks.hashes[b] = sha256.Sum256(chunk)
		whole.Write(chunk)
	}
	var sum [32]byte
	copy(sum[:], whole.Sum(nil))
	return blocks, sum, nil
}

func (f *writeFile) captureProofBefore(oldEOF int64) (*metadata.Entry, *metadata.Entry, os.FileInfo) {
	before := f.handler.beforeChange(f.name)
	if before == nil {
		return nil, nil, nil
	}
	preInfo, err := f.fileInfo()
	if err != nil || !oneFile(f.identity, preInfo) || preInfo.Size() != oldEOF || preInfo.Size() != before.Size {
		return nil, nil, nil
	}
	if before.MtimeNsecKnown {
		if !before.Mtime.Equal(preInfo.ModTime()) {
			return nil, nil, nil
		}
		return before, nil, preInfo
	}
	// The mirror row may still display a throttled date from an earlier in-place
	// write while firstTries holds the confirmed exact server date.
	upgraded := *before
	upgraded.Mtime = preInfo.ModTime()
	upgraded.MtimeNsecKnown = true
	return before, &upgraded, preInfo
}

func blockFullyCoveredByParts(blockStart, oldLen int64, parts []*gatherPart) bool {
	if oldLen <= 0 {
		return true
	}
	blockEnd := blockStart + oldLen
	covered := blockStart
	for _, p := range parts { // parts are sorted by offset (inOrder)
		if p.end() <= covered {
			continue
		}
		if p.off > covered {
			return false
		}
		if p.end() >= blockEnd {
			return true
		}
		covered = p.end()
	}
	return covered >= blockEnd
}

func (f *writeFile) prepareTruncateProof(oldEOF, size int64) *inPlaceProof {
	before, preExact, preInfo := f.captureProofBefore(oldEOF)
	if before == nil || size < 0 || size > comparedInACall {
		return nil
	}
	preCtimeNs := fileCtimeNs(preInfo)
	info, hasInfo := f.handler.firstTries.trackedEvidenceFor(f.name, before, preExact, f.handler.matchesTrackedBefore)
	if hasInfo && !info.probed && info.wantEvidence && (info.trackedAtNs == 0 || preCtimeNs == 0 || preCtimeNs >= info.trackedAtNs) {
		f.handler.firstTries.latchTheirsAll(f.name, f.handler.store.UploadSeq())
		return nil
	}
	var baseBlocks *trackedBlocks
	if hasInfo && !info.unverified && info.blocks != nil && info.blocks.size == oldEOF &&
		info.ctimeNs != 0 && preCtimeNs == info.ctimeNs {
		baseBlocks = info.blocks
	} else {
		curBlocks, wholeHash, err := f.hashFileBlocks(oldEOF)
		if err != nil {
			return nil
		}
		if hasInfo {
			if info.blocks != nil && !curBlocks.equal(info.blocks) {
				f.handler.firstTries.latchTheirsAll(f.name, f.handler.store.UploadSeq())
				return nil
			}
			if info.blocks == nil && info.hasHash && wholeHash != info.sha256 {
				f.handler.firstTries.latchTheirsAll(f.name, f.handler.store.UploadSeq())
				return nil
			}
		}
		baseBlocks = curBlocks
	}
	newCount := numProofBlocks(size)
	nextHashes := make([][32]byte, newCount)
	prefix := min(oldEOF, size)
	fullPrefixBlocks := int(prefix / proofBlockSize)
	copy(nextHashes, baseBlocks.hashes[:min(fullPrefixBlocks, len(baseBlocks.hashes))])
	var checkBlocks []int
	if fullPrefixBlocks < newCount {
		blockStart := int64(fullPrefixBlocks) * proofBlockSize
		keepLen := prefix - blockStart
		newLen := clampProofBlockLen(size - blockStart)
		buf := make([]byte, newLen)
		if keepLen > 0 {
			got, err := f.readRangeForProof(blockStart, keepLen)
			if err != nil {
				return nil
			}
			copy(buf, got)
		}
		nextHashes[fullPrefixBlocks] = sha256.Sum256(buf)
		checkBlocks = append(checkBlocks, fullPrefixBlocks)
		for b := fullPrefixBlocks + 1; b < newCount; b++ {
			bLen := clampProofBlockLen(size - int64(b)*proofBlockSize)
			nextHashes[b] = zeroBlockHash(bLen)
		}
	}
	if len(checkBlocks) == 0 && newCount > 0 {
		checkBlocks = append(checkBlocks, newCount-1)
	}
	return &inPlaceProof{
		before:         before,
		preExact:       preExact,
		preCtimeNs:     preCtimeNs,
		expectedBlocks: &trackedBlocks{size: size, hashes: nextHashes},
		checkBlocks:    checkBlocks,
		unverified:     len(checkBlocks) < newCount,
		hasExpected:    true,
	}
}

func (f *writeFile) prepareWriteProof(oldEOF, targetEOF int64, parts []*gatherPart) *inPlaceProof {
	before, preExact, preInfo := f.captureProofBefore(oldEOF)
	if before == nil || targetEOF < 0 || targetEOF > comparedInACall {
		return nil
	}
	preCtimeNs := fileCtimeNs(preInfo)
	info, hasInfo := f.handler.firstTries.trackedEvidenceFor(f.name, before, preExact, f.handler.matchesTrackedBefore)
	if hasInfo && !info.probed && info.wantEvidence && (info.trackedAtNs == 0 || preCtimeNs == 0 || preCtimeNs >= info.trackedAtNs) {
		f.handler.firstTries.latchTheirsAll(f.name, f.handler.store.UploadSeq())
		return nil
	}
	var baseBlocks *trackedBlocks
	baseUnverified := false
	if hasInfo && info.blocks != nil && info.blocks.size == oldEOF &&
		info.ctimeNs != 0 && preCtimeNs == info.ctimeNs {
		baseBlocks = info.blocks
		baseUnverified = info.unverified
	} else {
		curBlocks, wholeHash, err := f.hashFileBlocks(oldEOF)
		if err != nil {
			return nil
		}
		if hasInfo {
			if info.blocks != nil && !curBlocks.equal(info.blocks) {
				f.handler.firstTries.latchTheirsAll(f.name, f.handler.store.UploadSeq())
				return nil
			}
			if info.blocks == nil && info.hasHash && wholeHash != info.sha256 {
				f.handler.firstTries.latchTheirsAll(f.name, f.handler.store.UploadSeq())
				return nil
			}
		}
		baseBlocks = curBlocks
	}
	newCount := numProofBlocks(targetEOF)
	nextHashes := make([][32]byte, newCount)
	oldCount := len(baseBlocks.hashes)
	copy(nextHashes, baseBlocks.hashes[:min(oldCount, newCount)])
	for b := oldCount; b < newCount; b++ {
		nextHashes[b] = zeroBlockHash(clampProofBlockLen(targetEOF - int64(b)*proofBlockSize))
	}
	touchedSet := make(map[int]struct{}, len(parts)+2)
	var touched []int
	addTouched := func(b int) {
		if b < 0 || b >= newCount {
			return
		}
		if _, seen := touchedSet[b]; !seen {
			touchedSet[b] = struct{}{}
			touched = append(touched, b)
		}
	}
	if targetEOF > oldEOF && oldEOF > 0 && oldEOF%proofBlockSize != 0 {
		addTouched(int((oldEOF - 1) / proofBlockSize))
	}
	for _, part := range parts {
		if len(part.data) == 0 {
			continue
		}
		firstB := int(part.off / proofBlockSize)
		lastB := int((part.end() - 1) / proofBlockSize)
		for b := firstB; b <= lastB; b++ {
			addTouched(b)
		}
	}
	for _, b := range touched {
		blockStart := int64(b) * proofBlockSize
		oldLen := clampProofBlockLen(oldEOF - blockStart)
		newLen := clampProofBlockLen(targetEOF - blockStart)
		fullCover := blockFullyCoveredByParts(blockStart, oldLen, parts)
		var buf []byte
		if oldLen > 0 && (baseUnverified || !fullCover) {
			oldBytes, err := f.readRangeForProof(blockStart, oldLen)
			if err != nil {
				return nil
			}
			if baseUnverified && b < oldCount && sha256.Sum256(oldBytes) != baseBlocks.hashes[b] {
				f.handler.firstTries.latchTheirsAll(f.name, f.handler.store.UploadSeq())
				return nil
			}
			if newLen == oldLen {
				buf = oldBytes
			} else {
				buf = make([]byte, newLen)
				copy(buf, oldBytes)
			}
		} else {
			buf = make([]byte, newLen)
		}
		blockEnd := blockStart + newLen
		for _, part := range parts {
			if part.end() <= blockStart || part.off >= blockEnd {
				continue
			}
			lo := max(part.off, blockStart)
			hi := min(part.end(), blockEnd)
			copy(buf[lo-blockStart:hi-blockStart], part.data[lo-part.off:hi-part.off])
		}
		nextHashes[b] = sha256.Sum256(buf)
	}
	return &inPlaceProof{
		before:         before,
		preExact:       preExact,
		preCtimeNs:     preCtimeNs,
		expectedBlocks: &trackedBlocks{size: targetEOF, hashes: nextHashes},
		checkBlocks:    touched,
		unverified:     baseUnverified || len(touched) < newCount,
		hasExpected:    true,
	}
}

func (f *writeFile) verifyAndAdvanceLateRename(m metadata.OnlineMutation, before, e *metadata.Entry, proof *inPlaceProof) {
	if !f.handler.firstTries.tracks(f.name) {
		return
	}
	if proof == nil || !proof.hasExpected || proof.expectedBlocks == nil {
		// Without a pre-op digest on either mount or direct, never advance
		// remembered renames from a post-op stat or coarse time window.
		return
	}
	useBefore := proof.before
	if useBefore == nil {
		useBefore = before
	}
	if useBefore == nil {
		return
	}
	if f.inPlace != nil {
		f.inPlace.seen = nil
	}
	postInfo, err := f.fileInfo()
	if err != nil || !oneFile(f.identity, postInfo) || postInfo.Size() != m.TargetEOF {
		return
	}
	for _, b := range proof.checkBlocks {
		blockStart := int64(b) * proofBlockSize
		blockLen := clampProofBlockLen(m.TargetEOF - blockStart)
		got, err := f.readRangeForProof(blockStart, blockLen)
		if err != nil {
			return
		}
		if sha256.Sum256(got) != proof.expectedBlocks.hashes[b] {
			f.handler.firstTries.latchTheirsAll(f.name, f.handler.store.UploadSeq())
			return
		}
	}
	if f.inPlace != nil {
		f.inPlace.seen = nil
	}
	postInfo2, err := f.fileInfo()
	if err != nil || !oneFile(f.identity, postInfo2) || postInfo2.Size() != m.TargetEOF ||
		!postInfo2.ModTime().Equal(postInfo.ModTime()) || fileCtimeNs(postInfo2) != fileCtimeNs(postInfo) {
		return
	}
	confirmed := *e
	confirmed.Mtime = postInfo.ModTime()
	confirmed.MtimeNsecKnown = true
	f.handler.changedHereVerified(f.name, useBefore, proof.preExact, proof.preCtimeNs, &confirmed, fileCtimeNs(postInfo), proof.expectedBlocks, proof.unverified)
}

// publishMutation publishes an in-place WRITE or truncate. from and to
// bracket that one operation, from its syscall to the end of its sync: the
// Mac's own bytes, whose mtime JuiceFS stamps inside the operation on this
// host's clock (lab 11-16: 0.2–0.3 ms after the syscall began). Each operation
// passes its own interval, so a truncate never reuses a WRITE's (review 99e
// M2). Marked while the operation holds the path (metadata/own_marks.go): a
// WRITE that JuiceFS commits in parts shows each part's date to the feed.
func (f *writeFile) publishMutation(m metadata.OnlineMutation, from, to time.Time, proof *inPlaceProof) error {
	// juicefs knows which date it gave the last part of this operation, and whether another
	// client changed the file since the one before (own_run.go).
	var run ownRun
	if f.identity != nil && !from.IsZero() {
		if run = f.handler.askOwnRun(statInode(f.identity)); run.end.mtime < from.UnixNano() || run.end.mtime > to.UnixNano() {
			run = ownRun{} // an answer about another process, or an older operation
		}
	}
	// Cross-check run.seen before NoteOwnState updates attrObs to run.end.
	if run.seen && !run.born {
		prevRow := f.handler.store.LookupByPath(f.name)
		if prevRow == nil {
			run.seen = false
		} else {
			ino, _ := serverFileOf(m.BackingIdentity)
			if ino == 0 {
				ino = f.handler.fileOf(prevRow.Inode)
			}
			var reader knownVersionReader
			if cr := f.handler.cacheReader.Load(); cr != nil {
				reader = cr
			}
			verifySeenState(f.handler.store, reader, ino, prevRow, &run)
		}
	}
	if run.known() {
		f.handler.store.NoteOwnState(f.name, m.TargetEOF, run.forFeed())
		if ino, ok := serverFileOf(m.BackingIdentity); ok {
			f.handler.store.NoteOwnChange(ino)
		}
	} else if !from.IsZero() && !to.Before(from) {
		f.handler.store.NoteOwnBytes(f.name, m.TargetEOF, from, to)
		if ino, ok := serverFileOf(m.BackingIdentity); ok {
			f.handler.store.NoteOwnChange(ino)
		}
		jmlog.Debug("own write marked", "path", f.name, "kind", m.Kind, "size", m.TargetEOF,
			"from_ns", from.UnixNano(), "to_ns", to.UnixNano())
	}
	// The row gets the date JuiceFS gave this operation; what clients hear can stand
	// still for a moment (inPlaceDates). When it cannot be read, the row gets the
	// operation's start in whole seconds, not its end: the true date is just
	// after the start, and arrives later. A finish time abroad (1-16 s later)
	// showed the Mac a later date that then stepped back.
	at, exact := time.Unix(0, run.end.mtime), run.known()
	if !exact {
		at, exact = f.operationDate(from, to)
	}
	if !exact {
		if at = time.Now(); !from.IsZero() && from.Before(at) {
			at = from
		}
		at = time.Unix(at.Unix(), 0)
	}
	published := func(bool) {}
	if row := f.handler.store.LookupByPath(f.name); row != nil && exact {
		var theirs bool
		if published, theirs = f.handler.inPlaceDates.changed(row, at, from, run, m.Kind == "truncate"); theirs {
			// As for a teammate's change that the feed brings: before the date moves.
			f.handler.store.NotifyContentChanged(f.name, row.Inode)
		}
	}
	before := f.handler.beforeChange(f.name)
	e, err := f.handler.store.CompleteOnlineMutationDated(m, at, exact)
	published(err == nil)
	if err != nil {
		return err
	}
	ino, ok := serverFileOf(m.BackingIdentity)
	if !ok {
		ino = f.handler.fileOf(e.Inode)
	}
	f.handler.used.is(f.name, usedFile{file: ino, size: e.Size, mtimeNs: e.Mtime.UnixNano(), exact: e.MtimeNsecKnown})
	f.verifyAndAdvanceLateRename(m, before, e, proof) // late_rename.go
	f.handler.setInPlaceSize(f.name, e.Size, e.Inode)
	f.handler.invalidateReadCaches(f.name)
	f.handler.publishEvent(metadata.MetadataEvent{Op: "create", Path: f.name, Size: e.Size, Mtime: at.Unix(), MtimeNsec: uint32(at.Nanosecond()), Inode: e.Inode})
	return nil
}

// knownVersionReader is the subset of *cache.Reader needed to cross-check cached reads
// against JuiceFS's open/list-to-first-write proof.
type knownVersionReader interface {
	KnownVersion(inode uint64, expected cache.ResidentAttr) ([sha256.Size]byte, int64, bool)
}

// observedCtimeStore is the subset of *metadata.Store needed to cross-check Redis feed
// ctime observations against JuiceFS's open/list-to-first-write proof.
type observedCtimeStore interface {
	ObservedCtime(inode uint64, mtimeNS int64) (int64, bool)
}

// verifySeenState requires positive proof from JuiceMount's own observed state before
// trusting JuiceFS's run.seen (since JuiceFS may first open the file at write time and
// observe a teammate's newer same-mtime state). run.seen stays true only when:
//  1. neither cacheReader.KnownVersion nor store.ObservedCtime disagrees with
//     run.start.ctime (including ambiguous cache ctime == 0); AND
//  2. at least one of them positively matches run.start.ctime for the file's mtime.
//
// store.ObservedCtime is keyed by server inode (ino), falling back to row.Inode only
// when ino == 0.
func verifySeenState(store observedCtimeStore, reader knownVersionReader, ino uint64, row *metadata.Entry, run *ownRun) {
	if !run.seen || run.born {
		return
	}
	if row == nil || !row.MtimeNsecKnown {
		run.seen = false
		return
	}
	mtimeNS := row.NFSMtime().UnixNano()
	var cacheKnown, cacheMatch bool
	if reader != nil && ino != 0 {
		if _, cacheCtime, cached := reader.KnownVersion(ino, cache.ResidentAttr{Size: row.Size, MtimeNS: mtimeNS, Valid: true}); cached {
			cacheKnown = true
			cacheMatch = cacheCtime != 0 && cacheCtime == run.start.ctime
		}
	}
	lookupIno := ino
	if lookupIno == 0 {
		lookupIno = row.Inode
	}
	var feedKnown, feedMatch bool
	if store != nil && lookupIno != 0 {
		if obsCtime, known := store.ObservedCtime(lookupIno, mtimeNS); known {
			feedKnown = true
			feedMatch = obsCtime == run.start.ctime
		}
	}
	if (cacheKnown && !cacheMatch) || (feedKnown && !feedMatch) || (!cacheMatch && !feedMatch) {
		run.seen = false
	}
}

// operationDate is the date that JuiceFS gave the operation between from and to.
// Nothing may stat the file between the operation and the end of its sync: the
// kernel would keep the date of before the commit and answer with it here. A
// date outside the interval is such an old one, or another client's.
func (f *writeFile) operationDate(from, to time.Time) (time.Time, bool) {
	if from.IsZero() || to.Before(from) {
		return time.Time{}, false
	}
	info, err := f.fileInfo()
	if err != nil {
		return time.Time{}, false
	}
	at := info.ModTime()
	return at, !at.Before(from) && !at.After(to)
}

// beginMutation starts the journal row of one write. A row that an earlier
// write left (a crash, or a failure while the link was down) is settled first:
// this call owns the name, so that row belongs to no write in progress.
func (f *writeFile) beginMutation(expected metadata.MirrorToken, m metadata.OnlineMutation) (metadata.OnlineMutation, error) {
	begun, err := f.handler.store.BeginOnlineMutation(expected, m)
	if !errors.Is(err, metadata.ErrMirrorConflict) {
		return begun, err
	}
	if settled, settleErr := f.settleMutations(); settleErr != nil || !settled {
		return begun, err
	}
	if expected, err = f.validateBinding(); err != nil {
		return metadata.OnlineMutation{}, err
	}
	return f.handler.store.BeginOnlineMutation(expected, m)
}

// settleMutations ends the journal rows of this name with what the open file
// shows, after proving that the descriptor is still the file at that name.
func (f *writeFile) settleMutations() (bool, error) {
	if _, _, _, err := f.mutationIdentity(); err != nil {
		return false, err
	}
	info, err := f.fileInfo()
	if err != nil {
		return false, err
	}
	if f.inPlace != nil {
		// that look was at the name
	} else if current, err := os.Lstat(f.fusePath); err != nil {
		return false, err
	} else if !os.SameFile(info, current) {
		return false, metadata.ErrMirrorConflict
	}
	return f.handler.store.SettleOnlineMutations(f.name, info)
}

// settleFailedMutation runs when a write or truncate returns. After a failure
// the client has its error and sends the change again, so the name must stay
// usable: the journal row ends with the length the server shows now. When that
// is not possible (the server does not answer, another file has the name, the
// local database refuses), the name stays sealed until the drainer settles it
// (settleOnlineWrites), not until the next start.
func (f *writeFile) settleFailedMutation(op *namespaceOperation) {
	if !op.poison {
		return
	}
	// JuiceFS keeps the error of a write for as long as the descriptor is open, and the
	// pool would give the next write the same one.
	f.handler.invalidateWriteFDs(f.name, false)
	if _, err := f.settleMutations(); err != nil {
		jmlog.Warn("a failed write is not settled yet; it is checked again when the server answers", "path", f.name, "error", err.Error())
		op.setSettles()
		if s := f.handler.spool.Load(); s != nil {
			s.signalReady() // the drainer looks at the journal
		}
		return
	}
	f.handler.invalidateReadCaches(f.name)
	op.poison, op.mutated = false, false
}

func (f *writeFile) truncateOwned(size int64, op *namespaceOperation) error {
	if size < 0 {
		return syscall.EINVAL
	}
	unlock := f.handler.lockInPlaceMutation(f.name, true)
	defer unlock()
	expected, err := f.validateBinding()
	if err != nil {
		return err
	}
	backing, mount, oldEOF, err := f.mutationIdentity()
	if err != nil {
		return err
	}
	m, err := f.beginMutation(expected, metadata.OnlineMutation{
		Kind: "truncate", Path: f.name, BackingIdentity: backing, MountGeneration: mount,
		OldEOF: oldEOF, TargetEOF: size,
	})
	if err != nil {
		return err
	}
	op.blockReads()
	op.poison = true
	defer f.settleFailedMutation(op)
	if hook := f.handler.testBeforeInPlaceMutation; hook != nil {
		if err := hook(f.name, "truncate"); err != nil {
			return err
		}
	}
	var proof *inPlaceProof
	if f.handler.firstTries.tracks(f.name) {
		proof = f.prepareTruncateProof(oldEOF, size)
	}
	from := time.Now()
	if err := f.setLength(size); err != nil {
		return err
	}
	op.mutated, op.cut = true, true
	if hook := f.handler.testAfterInPlaceMutation; hook != nil {
		hook(f.name, "truncate")
	}
	if err := f.sync(); err != nil { // no stat before it: operationDate
		return err
	}
	to := time.Now()
	if err := f.verifyMutation(m); err != nil {
		return err
	}
	if err := f.publishMutation(m, from, to, proof); err != nil {
		return err
	}
	f.handler.refusedWrites.worked(f.file)
	f.writtenEnd = size
	f.handler.inPlaceHoles.noteTruncate(f.name, f.baseSize, size)
	if f.baseSize > size {
		f.baseSize = size
	}
	op.poison = false
	return nil
}

// put writes the parts, in the order of the list, and reports how many bytes of each
// it wrote. Without a mount the server has them then, all at once. unplaced: the one
// part goes to where the file's own position is.
func (f *writeFile) put(parts []*gatherPart, unplaced bool) (wrote []int, err error) {
	if f.inPlace != nil {
		wrote, err = f.inPlace.WriteAll(parts)
		if unplaced {
			f.inPlace.pos = parts[0].off + int64(wrote[0])
		}
		return wrote, err
	}
	wrote = make([]int, len(parts))
	for i, part := range parts {
		if unplaced {
			wrote[i], err = f.File.Write(part.data)
		} else {
			wrote[i], err = f.File.WriteAt(part.data, part.off)
		}
		if err == nil && wrote[i] != len(part.data) {
			err = io.ErrShortWrite
		}
		if err != nil {
			break
		}
	}
	return wrote, err
}

func (f *writeFile) setLength(size int64) error {
	if f.inPlace != nil {
		return f.inPlace.Truncate(size)
	}
	return f.File.Truncate(size)
}

// sync waits until the server has what put or setLength changed.
func (f *writeFile) sync() error {
	if f.inPlace != nil && f.handler.testSyncOnlineMutation == nil {
		return nil // they waited for it
	}
	return f.handler.syncOnlineMutation(f.File)
}

// request is the request that opened f, for refused_write.go.
func (f *writeFile) request() *juiceFS { return &juiceFS{handler: f.handler, file: f.file} }

func (f *writeFile) writeBound(p []byte, off int64, positioned bool) (n int, err error) {
	req := f.request()
	if positioned && off >= 0 {
		req.AnnounceWrite(uint64(off), uint32(len(p)))
	}
	defer func() { f.note(err); req.noteWait(err) }()
	op := f.handler.namespace.beginInPlaceWrite([]string{f.name})
	if op == nil {
		return 0, f.handler.namespace.refusal(f.name)
	}
	defer func() { op.finish(err) }()
	unlock := f.handler.lockInPlaceMutation(f.name, true)
	defer unlock()
	expected, err := f.validateBinding()
	if err != nil {
		return 0, req.sendAgain(f.name, err)
	}
	if f.inPlace == nil { // the limit protects macFUSE
		releaseData, ok := acquireFUSEData()
		if !ok {
			return 0, errFUSETimeout
		}
		defer releaseData()
	}
	if positioned && off < 0 {
		return 0, syscall.EINVAL
	}
	if len(p) == 0 {
		return 0, nil
	}
	if !positioned {
		off, err = f.Seek(0, io.SeekCurrent)
		if err != nil {
			return 0, err
		}
	}
	backing, mount, oldEOF, err := f.mutationIdentity()
	if err != nil {
		return 0, err
	}
	if off > int64(^uint64(0)>>1)-int64(len(p)) {
		return 0, syscall.EINVAL
	}
	// The WRITEs of this file that wait behind this one go with it (write_gather.go).
	// From here on they are one operation; with nobody else it is what it was.
	own := &gatherPart{file: f.file, off: off, data: p}
	parts, first, end, bytes, full := []*gatherPart{own}, off, own.end(), int64(len(p)), false
	var with []*continuationWaiter
	lead, alone := f.lead, false
	if lead != nil && positioned && !lead.alone && f.file != 0 {
		with, full, alone = f.handler.writeTurns.claim(lead.name, func(other *gatherPart) bool { return other.file == f.file },
			f.handler.gatherPace.most()-bytes, gatherMostParts-1, false)
		for _, w := range with {
			parts = append(parts, w.part)
			first, end, bytes = min(first, w.part.off), max(end, w.part.end()), bytes+int64(len(w.part.data))
		}
	}
	// settled: the claim of with has its end (lead.took, or the rounds).
	settled := false
	defer func() {
		if !settled && lead != nil {
			lead.took(with, err == nil, refusal(err))
		}
	}()
	op.checkpoint("write", f.name)
	// An operation of several rounds (write_rounds.go) takes more WRITEs along
	// later, anywhere inside the file: the row names all of it.
	rounds := !alone && f.goesInRounds(lead, positioned, end > oldEOF, full)
	if rounds {
		first, end = 0, oldEOF
	}
	m, err := f.beginMutation(expected, metadata.OnlineMutation{
		Kind: "write", Path: f.name, BackingIdentity: backing, MountGeneration: mount,
		OldEOF: oldEOF, TargetEOF: max(oldEOF, end),
		WriteOffset: first, WriteLength: end - first,
	})
	if err != nil {
		return 0, req.sendAgain(f.name, err) // no byte is written yet
	}
	op.blockReadsOf(m.TargetEOF == oldEOF)
	op.poison = true
	defer f.settleFailedMutation(op)
	if hook := f.handler.testBeforeInPlaceMutation; hook != nil {
		if err := hook(f.name, "write"); err != nil {
			return 0, err
		}
	}
	from := time.Now()
	parts = inOrder(parts)
	if rounds {
		settled = true
		return f.writeRounds(op, m, lead, own, &writeRound{with: with, parts: parts, bytes: bytes, full: full, since: from}, from)
	}
	var proof *inPlaceProof
	if f.handler.firstTries.tracks(f.name) {
		proof = f.prepareWriteProof(oldEOF, m.TargetEOF, parts)
	}
	wrote, err := f.put(parts, !positioned)
	if n, err = f.noted(op, parts, wrote, own, err); err != nil {
		return n, err
	}
	if err = f.finish(op, m, from, proof); err != nil {
		return n, err
	}
	if f.lead != nil {
		took := time.Since(from)
		f.handler.gatherPace.note(bytes, took, full)
		logGathered(f.name, len(parts), bytes, took, f.handler.gatherPace.most())
	}
	return n, nil
}
