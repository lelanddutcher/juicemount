//go:build darwin && cgo

package unmountd

/*
#include <dispatch/dispatch.h>
#include <os/log.h>
#include <stdlib.h>

static void jm_ud_log(const char *line) {
	static os_log_t logger;
	static dispatch_once_t once;
	dispatch_once(&once, ^{ logger = os_log_create("com.juicemount.unmountd", "unmount"); });
	os_log(logger, "%{public}s", line);
}
*/
import "C"

import (
	"bytes"
	"unsafe"
)

// SystemLog writes each Write as one line of the macOS system log, subsystem
// com.juicemount.unmountd. An administrator reads it with
// log show --last 3d --predicate 'subsystem == "com.juicemount.unmountd"'.
type SystemLog struct{}

func (SystemLog) Write(p []byte) (int, error) {
	line := C.CString(string(bytes.TrimRight(p, "\n")))
	defer C.free(unsafe.Pointer(line))
	C.jm_ud_log(line)
	return len(p), nil
}
