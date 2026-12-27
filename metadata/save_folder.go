package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// THE FOLDER OF A SAVE THAT WAITS.
//
// A save waits here under a path. A teammate can rename its folder before the
// upload, and the path then leads nowhere, or to another folder with the old name.
// The volume's number of a folder stays the same when the folder is renamed. So each
// save and each folder that waits also remembers the number of the folder it is in, and
// the upload goes where that folder is now (nfs/folder_follow.go).
//
// The number is written with the path of the folder it is of. An older version of the
// app does not know these columns, and changes only the path of a save when a program
// renames it. The two paths then differ, and the number counts for nothing.

// FolderNumber is the volume's number of the folder dir in this mirror, 0 when it is
// not known: the folder is not on the volume yet. A stand-in has the number of the folder
// that it stands for (saved_names.go). It is 0 for the volume itself, which cannot move.
func (s *Store) FolderNumber(dir string) uint64 {
	if s == nil || dir == "" || dir == "." || dir == "/" {
		return 0
	}
	e := s.LookupByPath(dir)
	if e == nil || !e.IsDir {
		return 0
	}
	if syntheticInode(e.Inode) {
		return s.folderOfStandIn(e.Inode, true)
	}
	return e.Inode
}

// FolderBehindStandIn is the number of the renamed folder that the stand-in dir stands for,
// or 0 when dir is no stand-in.
func (s *Store) FolderBehindStandIn(dir string) uint64 {
	none := true
	s.standsFor.Range(func(_, _ any) bool { none = false; return false })
	if none { // nearly always
		return 0
	}
	e := s.LookupByPath(strings.TrimPrefix(dir, "/"))
	if e == nil || !e.IsDir {
		return 0
	}
	return s.folderOfStandIn(e.Inode, true)
}

// FolderNumberOf is the number of the folder that name is in, or 0.
func (s *SpoolStore) FolderNumberOf(name string) uint64 {
	return s.owner.Load().FolderNumber(path.Dir(name))
}

// SaveFolder returns the number of the folder that the save id is in, 0 when it is not
// known.
func (s *SpoolStore) SaveFolder(id int64) (uint64, error) {
	return folderOfRow(s.db, id)
}

func folderOfRow(q interface {
	QueryRow(string, ...any) *sql.Row
}, id int64) (uint64, error) {
	var ino int64
	var dir, name string
	err := q.QueryRow(`SELECT folder_ino, folder_path, nfs_path FROM spool_entries WHERE id=?`, id).Scan(&ino, &dir, &name)
	if errors.Is(err, sql.ErrNoRows) || err == nil && dir != path.Dir(name) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("folder of save %d: %w", id, err)
	}
	return uint64(ino), nil //nolint:gosec // two's complement in the table
}

// setFolderTx records the number of the folder that the save id is in.
func setFolderTx(tx *sql.Tx, id int64, name string, folder uint64) error {
	if _, err := tx.Exec(`UPDATE spool_entries SET folder_ino=?, folder_path=? WHERE id=?`, int64(folder), path.Dir(name), id); err != nil { //nolint:gosec // two's complement in the table
		return fmt.Errorf("folder of save %d: %w", id, err)
	}
	return nil
}

// FolderMade tells the saves directly in dir that dir is on the volume now, with the
// number inode. They can have been made before the folder had one.
func (s *SpoolStore) FolderMade(dir string, inode uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	for _, q := range []string{
		`UPDATE spool_entries SET folder_ino=?, folder_path=? WHERE nfs_path>? AND nfs_path<? AND instr(substr(nfs_path,length(?)+2),'/')=0
 AND drain_state IN ('writing','ready','draining','failed')`,
		`UPDATE pending_dirs SET folder_ino=?, folder_path=? WHERE dir_path>? AND dir_path<? AND instr(substr(dir_path,length(?)+2),'/')=0`,
	} {
		if _, err := s.db.Exec(q, int64(inode), dir, dir+"/", dir+"0", dir); err != nil { //nolint:gosec // two's complement in the table
			return fmt.Errorf("the saves in a new folder: %w", err)
		}
	}
	return nil
}

// SaveFollows gives the save id, which waits or is being sent at from, the name to in the
// folder with the number folder: a teammate has renamed the folder of the save, or one
// above it. staged is the number of its complete stage, when that gets the name next, or
// 0. Else the save expects there what it expected before: a folder takes its files along,
// and their dates stay. It is one transaction, so a crash leaves the save under one of the
// names. Under the former one it follows again. Under the new one the file list may not have
// it yet: the next start knows it by its former path (FollowedFrom).
func (s *SpoolStore) SaveFollows(id int64, from, to string, folder, staged uint64, epoch uint64) (SpoolPathMigration, error) {
	var ino, mtime, ctime, length, claimed int64
	var blocks []byte
	if staged != 0 {
		ino, mtime, ctime, length = SpoolBase{Kind: SpoolBaseClaimed, Ino: staged, Staged: true}.columns()
	} else if err := s.db.QueryRow(`SELECT base_ino, base_mtime_ns, base_ctime_ns, base_len, claim_ctime_ns, base_blocks FROM spool_entries WHERE id=?`, id).
		Scan(&ino, &mtime, &ctime, &length, &claimed, &blocks); err != nil {
		return SpoolPathMigration{}, fmt.Errorf("save %d follows its folder: %w", id, err)
	}
	moved, err := s.migrateActive(from, to, id, func(_ string, old SpoolBase, _ uint64) (SpoolBase, uint64) { return old, epoch }, nil,
		func(tx *sql.Tx, m SpoolPathMigration) error {
			if _, err := tx.Exec(`UPDATE spool_entries SET base_ino=?, base_mtime_ns=?, base_ctime_ns=?, base_len=?, claim_ctime_ns=?, base_blocks=?, followed_from=? WHERE id=?`,
				ino, mtime, ctime, length, claimed, blocks, from, m.NewID); err != nil {
				return err
			}
			// A stage of this save went along with the folder: a later start looks for it there.
			if _, err := tx.Exec(`INSERT INTO drain_stage_dirs(dir,noted_ns) SELECT ?,noted_ns FROM drain_stage_dirs WHERE dir=?
 ON CONFLICT(dir) DO UPDATE SET noted_ns=MAX(noted_ns,excluded.noted_ns)`, path.Dir(to), path.Dir(from)); err != nil {
				return err
			}
			return setFolderTx(tx, m.NewID, m.NewPath, folder)
		})
	switch {
	case err != nil:
		return SpoolPathMigration{}, err
	case len(moved) != 1:
		return SpoolPathMigration{}, fmt.Errorf("save %d is not waiting at %q: %w", id, from, sql.ErrNoRows)
	}
	return moved[0], nil
}

// FollowedFrom is the path that the save id had before it went after its folder, or "".
func (s *SpoolStore) FollowedFrom(id int64) (string, error) {
	var from string
	err := s.db.QueryRow(`SELECT followed_from FROM spool_entries WHERE id=?`, id).Scan(&from)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("former path of save %d: %w", id, err)
	}
	return from, nil
}

// ---- where a folder is now -----------------------------------------------------------

// FolderPlace is a folder as the server has it at this moment.
type FolderPlace struct {
	Path  string
	steps []folderStep // from the volume down to the folder
}

type folderStep struct {
	path  string
	inode uint64
}

// folderDepthMax bounds the way up from a folder to the volume.
const folderDepthMax = 512

// WhereIsFolder asks the server for the present path of the folder inode, or of a file with
// one name.
// fs.ErrNotExist: the folder was deleted. The server answers each question by itself, so
// the path can mix two moments; who goes there looks whether the folder has that number.
func (rc *RedisClient) WhereIsFolder(ctx context.Context, inode uint64) (FolderPlace, error) {
	if inode <= 1 || syntheticInode(inode) {
		return FolderPlace{}, ErrMirrorConflict
	}
	var names []string
	var inodes []uint64
	for at := inode; at != 1; {
		if len(names) == folderDepthMax {
			return FolderPlace{}, ErrMirrorConflict
		}
		exists, parent, err := rc.OnVolume(ctx, at)
		if err != nil {
			return FolderPlace{}, err
		}
		if !exists {
			return FolderPlace{}, fmt.Errorf("folder %d: %w", inode, fs.ErrNotExist)
		}
		name, err := rc.nameInFolder(ctx, parent, at)
		if err != nil {
			return FolderPlace{}, err
		}
		names, inodes = append(names, name), append(inodes, at)
		at = parent
	}
	slices.Reverse(names)
	slices.Reverse(inodes)
	p := FolderPlace{Path: strings.Join(names, "/")}
	for i := range names {
		p.steps = append(p.steps, folderStep{strings.Join(names[:i+1], "/"), inodes[i]})
	}
	return p, nil
}

// nameInFolder asks which name the folder parent has for inode.
func (rc *RedisClient) nameInFolder(ctx context.Context, parent, inode uint64) (string, error) {
	key := "d" + strconv.FormatUint(parent, 10)
	is := func(raw string) bool {
		return len(raw) == 9 && be64([]byte(raw), 1) == inode
	}
	if rc.testReadDirRaw != nil {
		kids, err := rc.testReadDirRaw(parent)
		for name, raw := range kids {
			if at, _, ok := decodeDirChild([]byte(raw)); ok && at == inode {
				return name, nil
			}
		}
		return "", errors.Join(err, ErrMirrorConflict)
	}
	db := rc.redisDB()
	if db == nil {
		return "", errors.New("no connection to the metadata server")
	}
	if e := rc.store.LookupByInode(inode); e != nil { // most folders above still have their names
		raw, err := db.HGet(ctx, key, e.Name).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return "", err
		}
		if is(raw) {
			return e.Name, nil
		}
	}
	for cursor := uint64(0); ; {
		kids, next, err := db.HScan(ctx, key, cursor, "", 1000).Result()
		if err != nil {
			return "", err
		}
		for i := 0; i+1 < len(kids); i += 2 {
			if is(kids[i+1]) {
				return kids[i], nil
			}
		}
		if cursor = next; cursor == 0 {
			// It was renamed between the two questions.
			return "", fmt.Errorf("folder %d has no name in %d: %w", inode, parent, ErrMirrorConflict)
		}
	}
}

// ShowFolderAt brings the mirror to p, when the feed has not said it yet: the folder that
// was renamed gets its present name, with everything in it, in the way of a feed event. It
// reports whether the mirror has the folder there now.
func (rc *RedisClient) ShowFolderAt(p FolderPlace) bool {
	for i, step := range p.steps {
		at := rc.store.ownerOf(step.inode)
		if at != nil && at.Path == step.path {
			continue
		}
		if at == nil || !at.IsDir {
			// This Mac has not seen it: the folder above is read.
			if i == 0 {
				rc.readDirNow(1)
			} else {
				rc.readDirNow(p.steps[i-1].inode)
			}
			return false
		}
		rc.applyEvent(MetadataEvent{Op: "rename", OldPath: at.Path, Path: step.path, Inode: step.inode, IsDir: true,
			Mtime: at.Mtime.Unix(), MtimeNsec: uint32(at.Mtime.Nanosecond())}) //nolint:gosec // below 1e9
		if at = rc.store.ownerOf(step.inode); at == nil || at.Path != step.path {
			return false
		}
	}
	last := p.steps[len(p.steps)-1]
	_, settled := rc.store.AwaitSubtreeMove(last.path, 0, WaitName, 2*time.Second)
	return settled
}
