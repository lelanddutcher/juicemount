import Foundation
import Darwin

/// Network Volumes check: a bounded open(2) of the mounted cache-volume root
/// by this app process, and one question that only the service can answer.
/// Single-flight across calls: a parked open cannot be
/// cancelled, so focus-driven re-checks must never start a second one while
/// the first is still stuck in the kernel (they answer `.timedOut` instead).
/// Seams (`isMounted`, `openRoot`) let Tests/RecheckSingleFlightProbe.swift
/// park an open without any filesystem.
enum VolumeAccessProbe {
    private static let lock = NSLock()
    private static var parked = false
    /// Opens actually started; read by the probe.
    private(set) static var opensStarted = 0

    private static func claim() -> Bool {
        lock.lock()
        defer { lock.unlock() }
        if parked { return false }
        parked = true
        opensStarted += 1
        return true
    }

    private static func release() {
        lock.lock()
        parked = false
        lock.unlock()
    }

    /// Returns 0 when the volume answered, or the errno of the failed open.
    ///
    /// The open alone proves nothing. Once macOS has noticed that the service is
    /// silent, it answers an open and a stat from its memory, without a limit in time
    /// (nfs_use_cache in Apple's NFS client; our mount has `deadtimeout`). It can do the
    /// same with the list of a folder that Finder shows. A name that nobody has asked for
    /// before is in no memory. The service answers for it from its own list, also
    /// offline, and says "no such file". Any other error can be the word of macOS alone
    /// (an interrupted call, a mount that it has given up): ETIMEDOUT, no answer.
    static func openAndAsk(_ path: String) -> Int32 {
        let fd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC)
        guard fd >= 0 else { return errno }
        defer { close(fd) }
        var info = stat()
        let asked = fstatat(fd, ".juicemount-" + UUID().uuidString, &info, AT_SYMLINK_NOFOLLOW)
        return asked == 0 || errno == ENOENT ? 0 : ETIMEDOUT
    }

    static func probe(path: String,
                      timeout: TimeInterval,
                      isMounted: (String) -> Bool = MountTable.isMounted,
                      openRoot: @escaping @Sendable (String) -> Int32 = VolumeAccessProbe.openAndAsk) async -> PermissionClassifier.VolumeOpenOutcome {
        guard isMounted(path) else { return .notMounted }
        guard claim() else { return .timedOut }
        return await withCheckedContinuation { (cont: CheckedContinuation<PermissionClassifier.VolumeOpenOutcome, Never>) in
            let once = ResumeOnce(cont)
            // A dedicated thread, not GCD: a parked open must not occupy a
            // shared worker.
            Thread.detachNewThread {
                let code = openRoot(path)
                release()
                once.resume(code == 0 ? .opened : code == ETIMEDOUT ? .timedOut : .failed(errno: code))
            }
            DispatchQueue.global(qos: .utility).asyncAfter(deadline: .now() + timeout) {
                once.resume(.timedOut)
            }
        }
    }
}
