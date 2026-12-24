//go:build !noredis
// +build !noredis

package meta

import (
	"strings"
	"sync/atomic"

	"github.com/redis/go-redis/v9"
)

// The name that a hidden file had (JuiceMount patch 0047).
//
// When a program replaces or deletes a file that is still open, an NFS client
// renames the old one to ".nfs.<number>" and deletes that some seconds later.
// The version history on the server then sees only the deletion of
// ".nfs.<number>". So the rename itself writes the name down, in the
// transaction that moves the file: no round trip more, and at no moment does
// the file have the hidden name without the attribute.

// JMFormerNameAttr is historypath.FormerNameAttr of the app. Its value is
// "<number of the folder>/<name>", and it counts only in that folder.
const JMFormerNameAttr = "user.juicemount.former-name"

// jmHiddenName: ".nfs.20051234" (macOS), ".nfs00000000000a1b2c00000001" (Linux).
func jmHiddenName(name string) bool {
	rest, ok := strings.CutPrefix(name, ".nfs")
	return ok && rest != "" && strings.Trim(rest, "0123456789abcdefABCDEF.") == ""
}

// jmNoteFormerName adds the attribute to the transaction of a rename to a
// hidden name, and takes it off in one that gives the file a normal name: a
// later one could name the wrong file. attr is the file's. It reports whether
// it added a command. A rename without a hidden name gets none.
func jmNoteFormerName(ctx Context, pipe redis.Pipeliner, key string, parentSrc Ino, nameSrc string, parentDst Ino, nameDst string, attr *Attr) bool {
	from, to := jmHiddenName(nameSrc), jmHiddenName(nameDst)
	if !from && !to || attr.Typ != TypeFile {
		return false
	}
	// Not into another folder: it would not count there, and a file that comes
	// back from the trash with its hidden name keeps what it has. Not when the
	// old name was no file of a person: "._a.txt", the stage of an upload, or
	// another hidden name, which also keeps what it has.
	if to && (parentSrc != parentDst || strings.HasPrefix(nameSrc, ".")) {
		return false
	}
	// The attribute belongs to the file and not to the name, so a file that has
	// another name too gets none.
	if to && attr.Nlink == 1 {
		pipe.HSet(ctx, key, JMFormerNameAttr, parentSrc.String()+"/"+nameSrc)
	} else {
		pipe.HDel(ctx, key, JMFormerNameAttr)
	}
	return true
}

var jmNotesRefused atomic.Uint64

// jmNoteRefused reports that the server refused a transaction with a former
// name in it: nothing of it was done. The rename then goes on without the name.
// A plain NOPERM is no such answer. Redis gives it for one command of a
// transaction that it carried out, when the rights change at that moment, and a
// second rename would find the file moved.
func jmNoteRefused(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	if !strings.HasPrefix(s, "EXECABORT") && !strings.HasPrefix(s, "JMDENY") {
		return false
	}
	if n := jmNotesRefused.Add(1); n&(n-1) == 0 { // the 1st, 2nd, 4th, 8th, ...
		logger.Warnf("The server refused to keep the name of a file that a program hides (%d times now): %s", n, err)
	}
	return true
}
