//go:build darwin && cgo

package ejectwatch

/*
#cgo CFLAGS: -mmacosx-version-min=26.0
#cgo LDFLAGS: -mmacosx-version-min=26.0 -framework DiskArbitration -framework CoreFoundation
#include <DiskArbitration/DiskArbitration.h>
#include <dispatch/dispatch.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/param.h>

extern void jmEjectAsked(uintptr_t id, char *path);

typedef struct { DASessionRef session; dispatch_queue_t queue; uintptr_t id; } jm_eject_watch;

// The path comes from the description that macOS sends along. Nothing here asks
// the volume: it may not answer.
static DADissenterRef jm_eject_asked(DADiskRef disk, void *context) {
	jm_eject_watch *w = context;
	char path[MAXPATHLEN] = "";
	CFDictionaryRef d = DADiskCopyDescription(disk);
	if (d != NULL) {
		CFURLRef url = CFDictionaryGetValue(d, kDADiskDescriptionVolumePathKey);
		if (url != NULL && !CFURLGetFileSystemRepresentation(url, false, (UInt8 *)path, sizeof(path))) path[0] = 0;
		CFRelease(d);
	}
	if (path[0]) jmEjectAsked(w->id, path);
	return NULL; // never an objection
}

// Only network volumes: a service that stands still must not hold the eject of
// every other disk for DiskArbitration's 10 s.
static jm_eject_watch *jm_eject_start(uintptr_t id) {
	jm_eject_watch *w = calloc(1, sizeof(*w));
	if (w == NULL) return NULL;
	w->id = id;
	w->session = DASessionCreate(kCFAllocatorDefault);
	if (w->session == NULL) { free(w); return NULL; }
	w->queue = dispatch_queue_create("com.juicemount.ejectwatch", DISPATCH_QUEUE_SERIAL);
	const void *k[] = { kDADiskDescriptionVolumeNetworkKey }, *v[] = { kCFBooleanTrue };
	CFDictionaryRef match = CFDictionaryCreate(NULL, k, v, 1, &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks);
	DARegisterDiskUnmountApprovalCallback(w->session, match, jm_eject_asked, w);
	if (match != NULL) CFRelease(match);
	DASessionSetDispatchQueue(w->session, w->queue);
	return w;
}

static void jm_eject_nothing(void *unused) {}

static void jm_eject_stop(jm_eject_watch *w) {
	DAUnregisterCallback(w->session, jm_eject_asked, w);
	DASessionSetDispatchQueue(w->session, NULL);
	dispatch_sync_f(w->queue, NULL, jm_eject_nothing); // the last callback has returned
	dispatch_release(w->queue);
	CFRelease(w->session);
	free(w);
}
*/
import "C"

import (
	"errors"
	"runtime/cgo"
	"sync"
)

// Watch calls asked with the mount point of each network volume that somebody
// ejects. The unmount begins when asked has returned; it must return within some
// seconds. The eject can still fail afterwards.
func Watch(asked func(path string)) (stop func(), err error) {
	h := cgo.NewHandle(asked)
	w := C.jm_eject_start(C.uintptr_t(h))
	if w == nil {
		h.Delete()
		return nil, errors.New("ejectwatch: no DiskArbitration session")
	}
	return sync.OnceFunc(func() {
		C.jm_eject_stop(w)
		h.Delete()
	}), nil
}

//export jmEjectAsked
func jmEjectAsked(id C.uintptr_t, path *C.char) {
	cgo.Handle(id).Value().(func(string))(C.GoString(path))
}
