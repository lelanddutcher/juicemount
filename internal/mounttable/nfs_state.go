package mounttable

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// macOS gives an NFS mount up when its server has not answered for some minutes
// (the option deadtimeout). It then marks the mount dead and usually removes it,
// but the mount can also stay in the table. Every call on it ends with ENXIO.
//
// ENXIO alone proves nothing: our own server answers NFS3ERR_NXIO for a file
// that is not on this Mac while it is offline. So ask the kernel. The same
// question is behind `nfsstat -m`, and needs no administrator. (Apple's
// KernelEventAgent uses vfs.generic.ctlbyfsid with VFS_CTL_QUERY, which only root
// may call.) References: apple-oss-distributions/NFS, kext/nfs_vfsops.c,
// nfs_vfs_sysctl NFS_MOUNTINFO and nfs_mountinfo_assemble. The flag is
// NFSSTA_DEAD of this one mount. Nothing in the kext clears it, and no request
// leaves a mount that has it (nfs_sigintr, nfs_mount_gone).

// NFSState is what the kernel says about one NFS mount.
type NFSState struct {
	Version int      `json:"version"`
	BootID  string   `json:"boot_id"`
	FSID    [2]int32 `json:"fsid"`
	Dead    bool     `json:"dead"`    // the kernel has given the mount up, for good
	Waiting bool     `json:"waiting"` // the server does not answer now
}

// NFSStateFlag is the mount-probe argument that asks for an NFSState.
const NFSStateFlag = "--nfs-state"

// Values of <nfs/nfs.h>.
const (
	nfsMountInfoVersion = 0
	nfsMountInfoFlags   = 0 // NFS_MIATTR_FLAGS, a bit number
	nfsFlagDead         = 0 // NFS_MIFLAG_DEAD, a bit number
	nfsFlagWaiting      = 1 // NFS_MIFLAG_NOTRESP, a bit number
)

// parseNFSMountInfo reads the head of the kernel's answer: version, length, the
// bitmap of what follows, the bitmap of flags. A bitmap is its length in words,
// then the words; all are big-endian. b is the whole buffer: what follows the
// answer is zero, and a buffer that nothing answered still begins with the fsid.
func parseNFSMountInfo(b []byte) (dead, waiting bool, err error) {
	word := func() uint32 {
		if err != nil || len(b) < 4 {
			err = errors.New("NFS mount information is cut off")
			return 0
		}
		v := binary.BigEndian.Uint32(b)
		b = b[4:]
		return v
	}
	bitmap := func() (first uint32) {
		n := word()
		if err == nil && (n == 0 || n > 16) {
			err = fmt.Errorf("NFS mount information has a bitmap of %d words", n)
		}
		for i := uint32(0); err == nil && i < n; i++ {
			if v := word(); i == 0 {
				first = v
			}
		}
		return first
	}
	size := len(b)
	if v := word(); err == nil && v != nfsMountInfoVersion {
		return false, false, fmt.Errorf("unknown NFS mount information version %d", v)
	}
	if n := word(); err == nil {
		if int64(n) > int64(size) || n < 8 {
			return false, false, fmt.Errorf("NFS mount information says that it has %d bytes", n)
		}
		b = b[:n-8]
	}
	has := bitmap()
	if err == nil && has&(1<<nfsMountInfoFlags) == 0 {
		return false, false, errors.New("NFS mount information without flags")
	}
	flags := bitmap()
	if err != nil {
		return false, false, err
	}
	return flags&(1<<nfsFlagDead) != 0, flags&(1<<nfsFlagWaiting) != 0, nil
}

// NFSStateFromHelper asks the mount-probe program about the mount with this
// fsid. Like SnapshotFromHelper it never enters the kernel in this process. An
// error means that the state is not known.
func NFSStateFromHelper(ctx context.Context, helperPath string, fsid [2]int32) (NFSState, error) {
	out, err := runMountHelper(ctx, helperPath, "nfs state", NFSStateFlag,
		strconv.FormatInt(int64(fsid[0]), 10), strconv.FormatInt(int64(fsid[1]), 10))
	if err != nil {
		return NFSState{}, err
	}
	var s NFSState
	dec := json.NewDecoder(bytes.NewReader(out))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return NFSState{}, fmt.Errorf("NFS state: %w", err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return NFSState{}, errors.New("NFS state: trailing data")
	}
	if s.Version != snapshotVersion || s.BootID == "" || s.FSID != fsid || fsid == [2]int32{} {
		return NFSState{}, errors.New("NFS state: the answer is about something else")
	}
	return s, nil
}

// RunNFSState is the mount-probe side of NFSStateFromHelper.
func RunNFSState(args []string, stdout, stderr io.Writer, ask func([2]int32) (NFSState, error)) int {
	if len(args) != 2 {
		fmt.Fprintln(stderr, "mount probe: "+NFSStateFlag+" takes the two numbers of an fsid")
		return 2
	}
	var fsid [2]int32
	for i, a := range args {
		v, err := strconv.ParseInt(a, 10, 32)
		if err != nil {
			fmt.Fprintf(stderr, "mount probe: fsid: %v\n", err)
			return 2
		}
		fsid[i] = int32(v)
	}
	s, err := ask(fsid)
	if err == nil {
		err = json.NewEncoder(stdout).Encode(s)
	}
	if err != nil {
		fmt.Fprintf(stderr, "mount probe: NFS state: %v\n", err)
		return 1
	}
	return 0
}
