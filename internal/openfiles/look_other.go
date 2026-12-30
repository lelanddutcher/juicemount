//go:build !linux && !(darwin && cgo)

package openfiles

import "time"

// Writers has no answer on this system.
func Writers(Volume) (Look, error) { return Look{Began: time.Now()}, ErrNotSupported }

// Holds has no answer on this system.
func Holds(Volume, Holder) (bool, error) { return false, ErrNotSupported }

func running() (map[int32]struct{}, error) { return nil, ErrNotSupported }

// VolumeAt has no answer on this system.
func VolumeAt(string) (Volume, error) { return Volume{}, ErrNotSupported }

// MountedAt has no answer on this system.
func MountedAt(string) (Volume, error) { return Volume{}, ErrNotSupported }
