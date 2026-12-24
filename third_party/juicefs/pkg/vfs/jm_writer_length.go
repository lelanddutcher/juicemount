package vfs

// JuiceMount patch 0045: the length of a writer that has nothing left to send.
//
// A writer keeps the length of its file, and a GETATTR answers the larger of
// that and the server's (UpdateLength): what is written but not committed yet
// must count. The writer lives as long as a handle that can write. On Linux
// that ends with the program's close. macFUSE gives all descriptors of a file
// one handle, so a descriptor that only reads keeps the writer of an earlier
// save alive, for minutes in the app. When another client then made the file
// shorter, its old length stayed: an append went to the wrong place or was
// refused until the application got an error.
//
// A refresh knows the server's length. The writer takes it when nothing of the
// writer was on its way since before the server was asked.

// jmWriterMark is an idle writer, as it was before the server was asked.
type jmWriterMark struct {
	f       *fileWriter
	changes uint64
}

// jmIdleWriter marks the writer of inode. The mark is empty when the file has
// no writer, or one that still has something to send.
func (w *dataWriter) jmIdleWriter(inode Ino) jmWriterMark {
	f := w.find(inode)
	if f == nil {
		return jmWriterMark{}
	}
	f.Lock()
	defer f.Unlock()
	if len(f.chunks) != 0 {
		return jmWriterMark{}
	}
	return jmWriterMark{f, f.jmChanges}
}

// takeLength gives the writer the server's length, if that is shorter and the
// writer did nothing since the mark. A longer one needs nothing: it wins
// already, and a writer that took it would hide the next change.
func (m jmWriterMark) takeLength(length uint64) {
	if m.f == nil {
		return
	}
	m.f.Lock()
	defer m.f.Unlock()
	if m.f.jmChanges == m.changes && length < m.f.length {
		m.f.length = length
	}
}
