//go:build !darwin

package mountbroker

import "errors"

// NoMountCommand is only known on macOS.
func NoMountCommand() error { return errors.New("the list of mount commands needs macOS") }
