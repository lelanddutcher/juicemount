package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// SAVE-14 end-to-end restart test:
//  1. This Mac saves over clip.mov offline (holding formerInode as its handle).
//  2. A teammate renames the former version on the volume to clip_v1.mov.
//  3. The upload finishes (clip.mov gets a new volume inode on disk & in SQLite).
//  4. JuiceMount restarts from SQLite (no handle log replayed) while the
//     application still holds clip.mov's open NFS handle.
//  5. A folder lookup brings clip_v1.mov (which carries formerInode on disk).
//  6. A write through the application's open handle MUST land in clip.mov (or
//     return ESTALE if clip.mov is gone) and NEVER modify clip_v1.mov.
func TestFormerVersionHandleSafeAcrossRestart(t *testing.T) {
	for _, clipDeleted := range []bool{false, true} {
		name := "clip_exists"
		if clipDeleted {
			name = "clip_deleted"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			dbPath := filepath.Join(t.TempDir(), "mirror.db")

			formerBytes := []byte("former-version-from-teammate")
			oursBytes := []byte("our-offline-save-uploaded-ok")

			// Create initial clip.mov on the backing volume and record its inode.
			clipPath := filepath.Join(root, "clip.mov")
			if err := os.WriteFile(clipPath, formerBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			formerStat, err := os.Stat(clipPath)
			if err != nil {
				t.Fatal(err)
			}
			formerIno := inodeOf(formerStat)

			// First JuiceMount run.
			s1, err := metadata.Open(dbPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := metadata.InitSpoolSchema(s1.DB()); err != nil {
				t.Fatal(err)
			}
			sp1 := metadata.NewSpoolStore(s1.DB())
			s1.SetSpoolStore(sp1)
			h1 := NewHandler(s1, root)
			fs1 := &juiceFS{handler: h1}

			mine := metadata.MakeEntry("clip.mov", false, int64(len(oursBytes)), time.Unix(1700000000, 0), formerIno)
			mine.LocalOnly = true
			if err := s1.Insert(mine); err != nil {
				t.Fatal(err)
			}
			// Application holds open NFS handle for clip.mov (carries formerIno).
			openHandle := h1.ToHandle(fs1, []string{"clip.mov"})
			if openHandle == nil {
				t.Fatal("ToHandle(clip.mov) returned nil")
			}
			exportCopy := h1.export

			// Teammate renames former version to clip_v1.mov on volume.
			formerPath := filepath.Join(root, "clip_v1.mov")
			if err := os.Rename(clipPath, formerPath); err != nil {
				t.Fatal(err)
			}

			// Upload creates new clip.mov on volume with a new inode and commits DrainComplete.
			if err := os.WriteFile(clipPath, oursBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			uploadedStat, err := os.Stat(clipPath)
			if err != nil {
				t.Fatal(err)
			}
			uploadedIno := inodeOf(uploadedStat)
			if uploadedIno == formerIno {
				t.Fatalf("expected distinct uploaded inode, both %d", uploadedIno)
			}

			rowID, err := sp1.InsertWithBase("clip.mov", "/spool/files/clip.mov",
				metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Keep: true, Ino: formerIno, Len: int64(len(formerBytes))}, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := sp1.MarkReady(rowID, int64(len(oursBytes)), make([]byte, 32)); err != nil {
				t.Fatal(err)
			}
			if ok, err := sp1.MarkDraining(rowID); err != nil || !ok {
				t.Fatalf("MarkDraining: %v %v", ok, err)
			}
			res, err := s1.DrainComplete(metadata.DrainCommitItem{
				SpoolID:         rowID,
				NFSPath:         "clip.mov",
				SpoolFile:       "/spool/files/clip.mov",
				Size:            int64(len(oursBytes)),
				Mtime:           time.Unix(1700000500, 0),
				BackingIdentity: fmt.Sprintf("1:%d", uploadedIno),
				Inode:           formerIno,
			})
			if err != nil || !res.Done || res.Inode != uploadedIno {
				t.Fatalf("DrainComplete: %+v, %v", res, err)
			}

			// Simulate JuiceMount restart (no handle log replayed).
			if err := s1.Close(); err != nil {
				t.Fatal(err)
			}

			if clipDeleted {
				if err := os.Remove(clipPath); err != nil {
					t.Fatal(err)
				}
			}

			s2, err := metadata.Open(dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer s2.Close()
			if clipDeleted {
				if err := s2.Delete("clip.mov"); err != nil {
					t.Fatal(err)
				}
			}
			h2 := NewHandler(s2, root)
			h2.export = exportCopy // keep export identity so the app's open handle decodes
			fs2 := &juiceFS{handler: h2}

			// Mirror discovers clip_v1.mov after restart (carries formerIno on volume).
			if fh := h2.ToHandle(fs2, []string{"clip_v1.mov"}); fh == nil {
				t.Fatal("ToHandle(clip_v1.mov) after restart returned nil")
			}

			// Application writes through its pre-restart open handle for clip.mov.
			wfs, parts, err := h2.fromHandle(openHandle, metadata.WaitWrite)
			if clipDeleted {
				var nfsErr *nfslib.NFSStatusError
				if !errors.As(err, &nfsErr) || nfsErr.NFSStatus != nfslib.NFSStatusStale {
					t.Fatalf("fromHandle after clip.mov deleted = (%v, %v), want NFSStatusStale", parts, err)
				}
			} else {
				if err != nil {
					t.Fatalf("fromHandle(openHandle) after restart: %v", err)
				}
				if len(parts) != 1 || parts[0] != "clip.mov" {
					t.Fatalf("open handle resolved to %v after restart, want [clip.mov] (must NEVER resolve to clip_v1.mov)", parts)
				}
				f, err := wfs.OpenFile(wfs.Join(parts...), os.O_RDWR, 0o644)
				if err != nil {
					t.Fatalf("OpenFile through open handle: %v", err)
				}
				if _, err := f.Write([]byte("AFTER")); err != nil {
					_ = f.Close()
					t.Fatalf("Write through open handle: %v", err)
				}
				if err := f.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				gotClip, err := os.ReadFile(clipPath)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.HasPrefix(gotClip, []byte("AFTER")) {
					t.Fatalf("clip.mov on volume = %q, want prefix AFTER", gotClip)
				}
			}

			// In BOTH cases, teammate's former version clip_v1.mov MUST be untouched.
			gotFormer, err := os.ReadFile(formerPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotFormer, formerBytes) {
				t.Fatalf("clip_v1.mov was CORRUPTED after restart: got %q, want %q", gotFormer, formerBytes)
			}
		})
	}
}
