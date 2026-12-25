import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

/// One question to the local control port of the background service, for the
/// queries that the open menu repeats every two seconds. A service that stands
/// still takes the connection and never answers.
enum ControlFetch {
    static let limit: TimeInterval = 3

    /// Never on the main thread. nil: no answer within the limit.
    static func data(_ url: URL, limit: TimeInterval = limit) -> Data? {
        var request = URLRequest(url: url)
        request.timeoutInterval = limit
        request.cachePolicy = .reloadIgnoringLocalCacheData
        let answer = Answer(), done = DispatchSemaphore(value: 0)
        let task = URLSession.shared.dataTask(with: request) { data, _, _ in
            answer.data = data
            done.signal()
        }
        task.resume()
        // The request's own limit starts again with each byte.
        guard done.wait(timeout: .now() + limit) == .success else {
            task.cancel()
            return nil
        }
        return answer.data
    }

    private final class Answer: @unchecked Sendable { var data: Data? }
}

/// Lets a repeated query run only once at a time. Without it, a service that does
/// not answer gets one more waiting thread every two seconds, until the app has
/// none left for a click on its icon.
final class OneAtATime: @unchecked Sendable {
    private let lock = NSLock()
    private var runs = false

    /// Runs the work in the background, or drops it while the last one still runs.
    @discardableResult
    func run(_ work: @escaping @Sendable () -> Void) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        if runs { return false }
        runs = true
        DispatchQueue.global(qos: .utility).async { [self] in
            work()
            lock.lock()
            runs = false
            lock.unlock()
        }
        return true
    }
}
