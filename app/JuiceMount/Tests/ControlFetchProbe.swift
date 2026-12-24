import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif
#if canImport(Glibc)
import Glibc
#endif

/// The menu asks a service that stands still: it takes the connection and never
/// answers. Each question ends within its limit, and they do not pile up.
@main
struct ControlFetchProbe {
    static func main() {
        var failures = 0
        func check(_ ok: Bool, _ what: String) {
            if !ok { failures += 1; print("FAIL: \(what)") }
        }
        let port = silentServer()
        let url = URL(string: "http://127.0.0.1:\(port)/health")!
        var began = Date()
        check(ControlFetch.data(url, limit: 0.5) == nil, "no answer is nil")
        check(Date().timeIntervalSince(began) < 2, "a silent service holds a question for \(Date().timeIntervalSince(began)) s")
        check(ControlFetch.limit <= 5, "the limit of the menu's questions")

        let gate = OneAtATime(), counter = Counter()
        began = Date()
        for _ in 1...50 {
            gate.run { counter.add(1); _ = ControlFetch.data(url, limit: 1); counter.add(-1) }
            Thread.sleep(forTimeInterval: 0.02)
        }
        check(counter.most == 1, "\(counter.most) questions at once")
        Thread.sleep(forTimeInterval: 1.5)
        check(gate.run {}, "the next question may go when the last one has ended")
        if failures > 0 { exit(1) }
        print("PASS: control fetch")
    }

    final class Counter: @unchecked Sendable {
        private let lock = NSLock()
        private var now = 0
        private(set) var most = 0
        func add(_ n: Int) { lock.lock(); now += n; most = max(most, now); lock.unlock() }
    }

    /// A listener whose connections stay in the backlog of the kernel.
    static func silentServer() -> UInt16 {
        #if canImport(Glibc)
        let fd = socket(AF_INET, Int32(SOCK_STREAM.rawValue), 0)
        #else
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        #endif
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        var size = socklen_t(MemoryLayout<sockaddr_in>.size)
        withUnsafeMutablePointer(to: &address) { p in
            p.withMemoryRebound(to: sockaddr.self, capacity: 1) { a in
                precondition(bind(fd, a, size) == 0 && listen(fd, 64) == 0 && getsockname(fd, a, &size) == 0)
            }
        }
        return UInt16(bigEndian: address.sin_port)
    }
}
