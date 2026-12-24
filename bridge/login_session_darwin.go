//go:build darwin

package main

/*
#cgo LDFLAGS: -framework Security
#include <Security/AuthSession.h>
*/
import "C"

import (
	"fmt"
	"strings"

	"golang.org/x/sys/unix"
)

// nativeLoginSession joins the kernel's boot session with the login session
// this process belongs to. launchd starts the service again in a new session
// after a logout or restart, but in the same one after a crash.
func nativeLoginSession() string {
	boot, err := unix.Sysctl("kern.bootsessionuuid")
	boot = strings.TrimSpace(strings.Trim(boot, "\x00"))
	var id C.SecuritySessionId
	var attributes C.SessionAttributeBits
	if err != nil || boot == "" || C.SessionGetInfo(C.callerSecuritySession, &id, &attributes) != 0 {
		return ""
	}
	return fmt.Sprintf("%s/%d", boot, uint32(id))
}
