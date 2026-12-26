package nfs

import (
	"log"
	"os"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A file on the server that holds half an upload (metadata/half_written.go) is
// never served as if it was whole. Its own name says nothing about it: a newer
// save can have taken the name, and a teammate can have moved the file. So an
// open asks for the number of the file, under every name.
//
// Only files that an earlier run of the app left are refused. While the upload
// of this run goes on, its name is served from the local copy.
//
// The name itself is free: a program can replace, rename or delete the file.

// loadHalfWritten runs at the end of recovery, before anything is served.
func (s *SpoolStore) loadHalfWritten() error {
	if err := s.meta.DropHalfWritten(); err != nil {
		return err
	}
	files, err := s.meta.HalfWrittenFiles()
	for _, ino := range files {
		s.halfWritten.Store(uint64(ino), true)
	}
	return err
}

// refusesHalfWritten reports whether name is a file that holds half an upload.
// It asks the server only for the files on the list, so other files pay nothing.
func (h *JuiceMountHandler) refusesHalfWritten(spool *SpoolStore, name string) bool {
	row := h.store.LookupByPath(name)
	if row == nil || row.IsDir {
		return false
	}
	if _, ok := spool.halfWritten.Load(row.Inode); !ok {
		return false
	}
	if _, ok := spool.LookupActive(name); ok {
		return false // the save on this Mac is read, not the server's file
	}
	fi, err := h.volumeLstat(name)
	if err != nil {
		return true
	}
	return fi != nil && spool.stillHalfWritten(name, fi)
}

// stillHalfWritten compares the server's file with the record of it.
func (s *SpoolStore) stillHalfWritten(name string, fi os.FileInfo) bool {
	ino := statInode(fi)
	if _, ok := s.halfWritten.Load(ino); !ok {
		return false
	}
	half, err := s.meta.StillHalfWritten(ino, fi.Size(), fi.ModTime().UnixNano())
	if err != nil {
		log.Printf("spool: %q stays blocked: %v", name, err)
		return true
	}
	if !half {
		s.halfWritten.Delete(ino)
		jmlog.Info("a file that held half an upload was written again; it opens", "path", name)
	}
	return half
}

// halfWrittenFor returns the number of the server's half-written file that the
// name of a failed save shows, 0 when there is none.
func (s *SpoolStore) halfWrittenFor(r *metadata.SpoolRow) uint64 {
	if r.RetiredBy != 0 {
		return 0 // a newer save has the name
	}
	var ino uint64
	if owner := s.meta.Owner(); owner != nil {
		if e := owner.LookupByPath(r.NFSPath); e != nil && !e.IsDir && !syntheticInode(e.Inode) {
			ino = e.Inode
		}
	}
	if ino == 0 {
		// The file list does not know the number: the save does, from the time
		// when it took the name.
		if r.QualificationHold != "" && !s.namesToShow.has(r.NFSPath) {
			return 0 // the server was asked: it has no file here
		}
		base, _, err := s.meta.DrainBase(r.ID)
		if err != nil {
			return 0
		}
		ino = base.Ino
	}
	if half, err := s.meta.HalfWritten(ino); err != nil || !half {
		return 0
	}
	return ino
}

// tellHalfWritten: the window about f says that the server's version is damaged.
// From the end of its row on, that file opens as it is.
func (s *SpoolStore) tellHalfWritten(f FailedSave) error {
	if f.half == 0 {
		return nil
	}
	return s.meta.TellHalfWritten(f.half, f.row.ID)
}

// endHalfWritten runs after a person decided about failed saves.
func (s *SpoolStore) endHalfWritten() {
	if err := s.meta.DropHalfWritten(); err != nil {
		log.Printf("spool: %v", err)
	}
}
