package metadata

import (
	"context"
	"errors"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// ErrOtherFile says that a name leads to another file than the list has, or to none.
var ErrOtherFile = errors.New("the name leads to another file than the list has, or to none")

// FileVersion asks the volume's metadata server, in one round trip, about the
// file that the list has as inode at name in the folder dir. It returns the
// part of the file's attributes that every change of its content moves (the
// dates of change, the length, the link count), as bytes to compare and
// nothing else. Two equal answers mean that no client replaced, removed or
// wrote the file between them. ErrOtherFile: the name now leads elsewhere.
//
// It does not go through the mount, whose kernel caches can be a second old.
func (rc *RedisClient) FileVersion(ctx context.Context, dir, name string, inode uint64) (string, error) {
	parent := uint64(1)
	if dir != "." && dir != "" {
		e := rc.store.LookupByPath(dir)
		if e == nil {
			return "", ErrNoFolder
		}
		if !e.IsDir || syntheticInode(e.Inode) {
			return "", ErrMirrorConflict
		}
		parent = e.Inode
	}
	db := rc.redisDB()
	if db == nil || inode == 0 || syntheticInode(inode) {
		return "", ErrMirrorConflict
	}
	pipe := db.Pipeline()
	child := pipe.HGet(ctx, "d"+strconv.FormatUint(parent, 10), name)
	attr := pipe.Get(ctx, "i"+strconv.FormatUint(inode, 10))
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return "", err
	}
	c, cerr := child.Bytes()
	a, aerr := attr.Bytes()
	if errors.Is(cerr, redis.Nil) || errors.Is(aerr, redis.Nil) {
		return "", ErrOtherFile
	}
	if cerr != nil {
		return "", cerr
	}
	if aerr != nil {
		return "", aerr
	}
	return fileVersion(c, a, inode)
}

// fileVersion reads the two answers: the folder's entry for the name, and the
// attributes of the inode (meta.Attr.Marshal: the dates of change start at
// byte 23, the link count at 47, the length ends at 59).
func fileVersion(child, attr []byte, inode uint64) (string, error) {
	now, _, ok := decodeDirChild(child)
	if !ok || len(attr) < 59 {
		return "", ErrMirrorConflict
	}
	if now != inode || decodeInodeNlink(attr) == 0 {
		return "", ErrOtherFile
	}
	return string(attr[23:59]), nil
}
