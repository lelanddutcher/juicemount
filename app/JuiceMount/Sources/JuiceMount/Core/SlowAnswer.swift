import Foundation

/// Asks one slow question off the caller's thread. SMAppService answers can
/// take minutes while macOS checks a new app. While an answer is under way,
/// later callers wait for that same one, so a stuck question costs one thread.
final class SlowAnswer<Value: Sendable>: @unchecked Sendable {
    private final class Pending {
        let done = DispatchGroup()
        var value: Value?
    }
    private let lock = NSLock()
    private var pending: Pending?
    private let ask: @Sendable () -> Value

    init(_ ask: @escaping @Sendable () -> Value) { self.ask = ask }

    /// nil when there is no answer within the limit. The question stays open.
    func value(within seconds: Double) -> Value? {
        lock.lock()
        let mine: Pending
        if let pending {
            mine = pending
        } else {
            mine = Pending()
            mine.done.enter()
            pending = mine
            DispatchQueue.global(qos: .userInitiated).async {
                let answer = self.ask()
                self.lock.lock()
                mine.value = answer
                self.pending = nil
                self.lock.unlock()
                mine.done.leave()
            }
        }
        lock.unlock()
        guard mine.done.wait(timeout: .now() + seconds) == .success else { return nil }
        lock.lock()
        defer { lock.unlock() }
        return mine.value
    }
}
