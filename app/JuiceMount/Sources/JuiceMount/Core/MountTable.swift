import Darwin
import Foundation

/// Kernel mount table, read with getfsstat(MNT_NOWAIT): the kernel's cached
/// mount list, without calling into any mounted filesystem, so a wedged
/// mount cannot block it.
enum MountTable {
    static func isMounted(_ path: String) -> Bool {
        fsid(of: path) != nil
    }

    /// isMounted with a time limit; nil when the kernel does not answer in
    /// time, which a half-made macFUSE mount can cause. Blocking.
    static func isMounted(_ path: String, within seconds: TimeInterval) -> Bool? {
        let answer = LockedAnswer()
        let done = DispatchSemaphore(value: 0)
        Thread.detachNewThread {
            answer.set(isMounted(path))
            done.signal()
        }
        return done.wait(timeout: .now() + seconds) == .success ? answer.get() : nil
    }

    private final class LockedAnswer: @unchecked Sendable {
        private let lock = NSLock()
        private var value: Bool?
        func set(_ v: Bool) { lock.lock(); value = v; lock.unlock() }
        func get() -> Bool? { lock.lock(); defer { lock.unlock() }; return value }
    }

    /// The fsid of the mount whose mount-on path is exactly `path`.
    static func fsid(of path: String) -> fsid_t? {
        let want = path.count > 1 && path.hasSuffix("/") ? String(path.dropLast()) : path
        let count = getfsstat(nil, 0, MNT_NOWAIT)
        guard count > 0 else { return nil }
        let capacity = Int(count) + 8 // mounts may appear between the calls
        let buf = UnsafeMutablePointer<statfs>.allocate(capacity: capacity)
        defer { buf.deallocate() }
        let got = getfsstat(buf, Int32(MemoryLayout<statfs>.stride * capacity), MNT_NOWAIT)
        guard got > 0 else { return nil }
        for i in 0..<Int(got) {
            let onName = withUnsafeBytes(of: buf[i].f_mntonname) { raw in
                String(cString: raw.bindMemory(to: CChar.self).baseAddress!)
            }
            if onName == want { return buf[i].f_fsid }
        }
        return nil
    }
}
