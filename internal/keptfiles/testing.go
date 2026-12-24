package keptfiles

// AlwaysCopyForTest makes Prepare copy also on one disk, as it does when the
// home folder is on another one. It returns the way back.
func AlwaysCopyForTest(on bool) (restore func()) {
	was := alwaysCopy
	alwaysCopy = on
	return func() { alwaysCopy = was }
}
