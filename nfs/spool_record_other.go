//go:build !linux && !darwin

package nfs

import (
	"errors"
	"os"
)

var errNoAttrs = errors.New("extended attributes are not supported on this system")

var setFileAttr = func(*os.File, string, []byte) error { return errNoAttrs }

func getFileAttr(*os.File, string) ([]byte, error) { return nil, errNoAttrs }
func removeFileAttr(*os.File, string) error        { return errNoAttrs }
func attrTooLarge(error) bool                      { return false }
func readBootID() string                           { return "unknown" }
func attrMissing(error) bool                       { return true }
