#ifndef JUICEMOUNT_CORE_H
#define JUICEMOUNT_CORE_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

// Server lifecycle
// Packaging/readiness checks; neither starts or tears down storage.
int NFSServerUsesServingService(void);
int NFSServerServiceReady(void);
// Read-only refinement of the above: 0 = nothing listens on control.sock,
// 1 = ready, 2 = something answers (other build, busy, or not ready).
int NFSServerServiceStatus(void);
int NFSServerAutoStartEligible(void);
void NFSServerAppLaunched(void);
char* NFSServerStart(char* configJSON);
char* NFSServerStartAutomatic(char* configJSON);
// Join/refresh JuiceMount Link and probe the NAS backend route. Returns JSON.
char* NFSServerLinkTest(char* configJSON);
// H-8B Manager enrollment: one step (at most one HTTP request) of this Mac's
// enrollment. Input and output are JSON (bridge/enrollment.go); the output
// carries secrets for the Keychain and must never be logged.
char* NFSServerEnrollStep(char* inputJSON);
// Agent tokens (bridge/agenttokens.go): mint (and store in the Keychain item
// the bundled juicemount-mcp reads), list and revoke this person's tokens as
// this Mac. Input carries the enrollment record; output JSON never carries a
// token.
char* NFSServerAgentTokenCreate(char* inputJSON);
char* NFSServerAgentTokenList(char* inputJSON);
char* NFSServerAgentTokenRevoke(char* inputJSON);
// Soft stop: tears down server/sync/cache/monitor/metrics, but leaves
// FUSE and NFS mounted so the next Start is fast and prompt-free.
int NFSServerStop(void);
// Middle-ground stop (QA-7): unmounts NFS so /Volumes/<name> disappears
// and tears down the server, but leaves FUSE + JuiceFS daemon alive so
// the next Start is fast (no admin password re-prompt for re-mount).
int NFSServerStopMount(void);
// Hard stop: soft stop, then unmount NFS and FUSE. The user's own Stop.
int NFSServerShutdown(void);
// The same with unfinished uploads, which stay queued; still quiesces NFS.
int NFSServerShutdownForced(void);
// Typed reason behind the last Shutdown/ShutdownForced result, as JSON
// {"complete":bool,"reason":string,"detail":string}, or "error: ..." when the
// serving service cannot be asked. The int result above stays authoritative.
char* NFSServerLastShutdownOutcome(void);
// Hard stop for Quit, logout, restart and update: as Shutdown (0) or
// ShutdownForced (1), but the volume comes back at the next launch.
int NFSServerQuit(int allowPending);
// What Quit has to ask about: 0 unknown, 1 stopped, 2 active, 3 a Start or Stop
// is running, 4 no service, 5 a service of another build.
int NFSServerQuitState(void);
// After an update: ask the previous build's service to make room. JSON
// {"state":...,"waiting_for":...,"count":n}. Never forces an unmount; pass 1
// only after checking that no file on the volume is open.
char* NFSServerHandOver(int stopVolume);
int NFSServerIsRunning(void);
// What the app shows about the volume beside /health, as JSON: "problem" says why
// it is not mounted while the service runs (kind and text); "kept" lists the
// folders with files that were in the mount folder while the volume was away
// and that the user has not heard of yet. KeptFilesSeen takes one off the list;
// the files stay.
char* NFSServerMountStatus(void);
int NFSServerKeptFilesSeen(char* folder);
// Live macOS Network.framework path-cost signal. Expensive or constrained
// paths force metered policy; clearing both restores passive classification.
void NFSServerSetNetworkCost(int expensive, int constrained);

// Status
char* NFSServerStats(void);
char* NFSServerSyncNow(void);

// Search (FTS5)
char* NFSServerSearch(char* query, int limit, char* parentPath);

// Pin / offline-mode (offline-pin prototype)
char* NFSServerPin(char* rootPath);
char* NFSServerUnpin(char* rootPath);
char* NFSServerCacheStatus(void);
char* NFSServerSetOffline(int on);
int NFSServerIsOffline(void);

// Logging — bridge a Swift-side line into the Go rotating file log
// (~/Library/Logs/JuiceMount/juicemount.log), prefixed "[swift]".
void NFSServerLog(char* msg);

// Memory management — every char* returned by the above must be freed with this
void NFSServerFreeString(char* s);

#ifdef __cplusplus
}
#endif

#endif /* JUICEMOUNT_CORE_H */
