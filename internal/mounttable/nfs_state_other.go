//go:build !(darwin && cgo)

package mounttable

import "errors"

// CaptureNFSState exists on macOS only.
func CaptureNFSState([2]int32) (NFSState, error) {
	return NFSState{}, errors.New("the kernel's NFS state needs macOS")
}
