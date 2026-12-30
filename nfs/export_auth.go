package nfs

import (
	"os"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// WHICH CREDENTIAL A CLIENT SENDS.
//
// The answer to a MOUNT lists the kinds of credential that the export takes. A client
// whose mount options name none uses the first kind in the list that it knows; macOS and
// Linux both do. The list was AUTH_NULL alone, so every request of a Mac came without a
// credential, and no WRITE said who had sent it.
//
// Now AUTH_SYS stands first. A request then names the user of its program (uid, groups).
// The server reads one thing from it: the uid of a WRITE, to know whether the program
// that writes is one that it can ask the kernel about (who_writes.go). It gives nothing
// and refuses nothing by a credential: the export is for this machine alone, and whoever
// reaches it has the volume. The resent-call record keys on the credential, as before
// (mutation_retry.go): a call that is sent again carries the same one.
//
// AUTH_NULL stays in the list. A mount that was made before still sends no credential,
// and so does a client that names "sec=none". Its saves end by silence, as before.
//
// JM_NFS_AUTH=null gives the old list back.
func exportAuth() []nfslib.AuthFlavor {
	if os.Getenv("JM_NFS_AUTH") == "null" {
		return []nfslib.AuthFlavor{nfslib.AuthFlavorNull}
	}
	return []nfslib.AuthFlavor{nfslib.AuthFlavorUnix, nfslib.AuthFlavorNull}
}
