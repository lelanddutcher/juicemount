//go:build darwin && cgo

// Package dirsafety holds the extended-ACL rule shared by every privileged
// step that prepares a directory under /Volumes: the administrator one-shot
// (internal/nfscustody) and the eject helper's mountpoint preparation
// (internal/unmountd). It is a leaf: no process execution, no mount code.
package dirsafety

/*
#cgo CFLAGS: -mmacosx-version-min=26.0
#cgo LDFLAGS: -mmacosx-version-min=26.0
#include <sys/acl.h>
#include <sys/fcntl.h>
#include <sys/stat.h>
#include <errno.h>
#include <membership.h>
#include <string.h>
// Return 0 for safe ACLs, 1 for any leaf ACL or ancestry mutation grant to
// another principal, and -1 when lookup or principal mapping is ambiguous.
static int jm_acl_unsafe(int fd, int leaf) {
    filesec_t fsec = filesec_init();
    if (!fsec) return -1;
    struct stat st;
    int valid = 0;
    if (fstatx_np(fd, &st, fsec) != 0 || filesec_query_property(fsec, FILESEC_ACL, &valid) != 0) {
        filesec_free(fsec); return -1;
    }
    if (!valid) { filesec_free(fsec); return 0; }
    acl_t a = NULL;
    if (filesec_get_property(fsec, FILESEC_ACL, &a) != 0 || !a) { filesec_free(fsec); return -1; }
    filesec_free(fsec);
    if (acl_valid(a) != 0) { acl_free(a); return -1; }
    acl_entry_t entry;
    int id = ACL_FIRST_ENTRY;
    int unsafe = 0;
    int rc;
    while ((rc = acl_get_entry(a, id, &entry)) == 0) {
        id = ACL_NEXT_ENTRY;
        if (leaf) { unsafe = 1; break; }
        acl_tag_t tag;
        if (acl_get_tag_type(entry, &tag) != 0) { acl_free(a); return -1; }
        if (tag == ACL_EXTENDED_ALLOW) {
            acl_permset_t perms;
            if (acl_get_permset(entry, &perms) != 0) { acl_free(a); return -1; }
            acl_perm_t mutation[] = {ACL_ADD_FILE, ACL_ADD_SUBDIRECTORY, ACL_DELETE, ACL_DELETE_CHILD,
                ACL_WRITE_ATTRIBUTES, ACL_WRITE_EXTATTRIBUTES, ACL_WRITE_SECURITY, ACL_CHANGE_OWNER};
            for (unsigned i = 0; i < sizeof(mutation)/sizeof(mutation[0]); ++i) {
                int granted = acl_get_perm_np(perms, mutation[i]);
                if (granted < 0) { acl_free(a); return -1; }
                if (granted > 0) { unsafe = 1; break; }
            }
            if (unsafe) {
                uuid_t owner;
                void *qualifier = acl_get_qualifier(entry);
                if (!qualifier) { acl_free(a); return -1; }
                int mapped = mbr_uid_to_uuid(st.st_uid, owner);
                int is_owner = mapped == 0 && memcmp(qualifier, owner, sizeof(uuid_t)) == 0;
                int freed = acl_free(qualifier);
                if (mapped != 0 || freed != 0) { acl_free(a); return -1; }
                if (!is_owner) break;
                unsafe = 0;
            }
            continue;
        }
        if (tag != ACL_EXTENDED_DENY) { acl_free(a); return -1; }
    }
    if (!unsafe && rc == -1 && errno != EINVAL) { acl_free(a); return -1; }
    if (acl_free(a) != 0) return -1;
    return unsafe;
}
*/
import "C"

import "errors"

// ACL validates the extended ACL of an open directory. A leaf may carry no
// ACL entry at all; an ancestor may not grant any mutation right to a
// principal other than its owner. A lookup or mapping that cannot be
// decided is an error.
func ACL(fd int, leaf bool) error {
	which := C.int(0)
	if leaf {
		which = 1
	}
	state := C.jm_acl_unsafe(C.int(fd), which)
	if state < 0 {
		return errors.New("directory ACL could not be validated")
	}
	if state > 0 {
		return errors.New("directory has extended ACL granting or carrying unexpected access")
	}
	return nil
}
