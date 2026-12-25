//go:build !darwin || !cgo

package ejectwatch

// Watch is only for macOS.
func Watch(func(path string)) (stop func(), err error) { return nil, ErrUnsupported }
