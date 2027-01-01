//go:build !darwin && !linux

package metadata

func recoverInterruptedArchiveUnderLock(string) error { return nil }
