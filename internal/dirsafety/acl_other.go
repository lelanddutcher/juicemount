//go:build !darwin || !cgo

package dirsafety

import "errors"

// ErrUnsupported: ACLs cannot be validated in this build, so every caller
// must refuse (fail closed).
var ErrUnsupported = errors.New("directory ACL validation requires macOS with cgo")

// ACL always refuses outside darwin+cgo.
func ACL(int, bool) error { return ErrUnsupported }
