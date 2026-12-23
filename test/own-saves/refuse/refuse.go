//go:build ownsaveslab

// Package nfs is laid over the product's nfs package by ../run.sh, for a build
// of the lab only.
package nfs

import (
	"os"
	"strconv"
	"sync/atomic"

	"github.com/lelanddutcher/juicemount/metadata"
)

var (
	labEvery, _ = strconv.ParseUint(os.Getenv("JM_LAB_REFUSE"), 10, 64)
	labWrites   atomic.Uint64
)

// labRefuse makes a new row for the file of each n-th WRITE, between the lookup
// of its handle and its turn, as a late feed does. What the row says stays right.
func labRefuse(jfs *juiceFS) {
	if labEvery == 0 || jfs.file == 0 || labWrites.Add(1)%labEvery != 0 {
		return
	}
	store := jfs.handler.store
	row := store.LookupByInode(jfs.file)
	if row == nil || row.IsDir || store.ForegroundOwned(row.Path) { // a feed leaves a name in use alone
		return
	}
	for _, inode := range []uint64{1<<62 | row.Inode, row.Inode} {
		anew := *row
		anew.Inode, anew.Version = inode, metadata.MirrorToken{}
		anew.ResetGetAttrCache()
		_ = store.Insert(&anew)
	}
}
