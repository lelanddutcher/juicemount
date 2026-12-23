//go:build !darwin

package mountbroker

import "errors"

// NoMountCommand is only known on macOS.
func NoMountCommand() error { return errors.New("the list of mount commands needs macOS") }

// Custodians and EndCustodian: a custodian only runs on macOS.
func Custodians() ([]Custodian, error) { return nil, errors.New("custodians need macOS") }

func EndCustodian(int) error { return errors.New("custodians need macOS") }
