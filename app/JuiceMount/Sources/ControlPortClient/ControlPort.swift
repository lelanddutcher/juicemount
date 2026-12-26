import Darwin
import Foundation

/// Calls to the service's local control port, with the user's token. The
/// service writes a new token at each start into a file that only this user
/// can read; internal/controlport is its side of the rule. The app and the
/// thumbnail extension both use this file.
///
/// The file is read for every call, so a service that restarted under a
/// running app is no special case. Without a file (an older service, or none)
/// the call goes out as it is. Never log the token.
public enum ControlPort {
    static let header = "X-JM-Control-Token"
    static let refusedHeader = "X-JM-Control-Refused"

    /// What the user reads when the service refuses the app.
    public static let refusedText = "JuiceMount's background service did not accept this app's request, so it did nothing. Click Stop, then Start. If this comes back, make sure that this Mac's disk has free space and that no other user of this Mac runs JuiceMount."

    /// The refusal as an answer, in the shape of the service's own errors. A
    /// caller that decodes the answer finds "ok" false and this text.
    static let refusedAnswer = (try? JSONSerialization.data(withJSONObject: ["ok": false, "error": refusedText])) ?? Data()

    /// Used in place of URLSession.shared, which may write a request with its
    /// headers to the cache on disk.
    static let session: URLSession = {
        let config = URLSessionConfiguration.ephemeral
        config.urlCache = nil
        config.waitsForConnectivity = false
        return URLSession(configuration: config)
    }()

    /// The body of a GET, whatever its status; nil when nothing answered.
    /// Blocking: call off the main thread.
    public static func body(of url: URL) -> Data? {
        let done = DispatchSemaphore(value: 0)
        let reply = Reply()
        session.controlTask(with: URLRequest(url: url, timeoutInterval: 5)) { data, _, _ in
            reply.set(data)
            done.signal()
        }.resume()
        _ = done.wait(timeout: .now() + 11) // two calls of 5 s at most
        return reply.get()
    }

    /// A command (POST) and its JSON answer. A refusal, an "error" from the
    /// service and an answer that is not JSON are all failures, so no caller can
    /// show them as done. Blocking: call off the main thread.
    public static func command(_ url: URL) -> Result<[String: Any], Error> {
        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.setValue("1", forHTTPHeaderField: "X-JM-Control")
        let done = DispatchSemaphore(value: 0)
        let reply = Reply()
        session.controlTask(with: request) { data, response, error in
            reply.set(data, status: (response as? HTTPURLResponse)?.statusCode ?? 0, error: error)
            done.signal()
        }.resume()
        done.wait()
        if let error = reply.error { return .failure(error) }
        guard let data = reply.get(),
              let answer = try? JSONSerialization.jsonObject(with: data) as? [String: Any] else {
            return .failure(ControlPortError(text: "JuiceMount's background service sent an answer that this app can't read (HTTP \(reply.status))."))
        }
        if let text = answer["error"] as? String, !text.isEmpty {
            return .failure(ControlPortError(text: text))
        }
        return .success(answer)
    }

    static func token(for url: URL?) -> String? {
        // Only to 127.0.0.1: another user can hold the same port at ::1 or at
        // another 127.x address, and the name "localhost" can lead there.
        guard let url, url.scheme == "http", let port = url.port, url.host == "127.0.0.1",
              let path = tokenFile(port: port) else { return nil }
        let fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK)
        guard fd >= 0 else { return nil }
        defer { close(fd) }
        var info = stat()
        guard fstat(fd, &info) == 0, info.st_mode & S_IFMT == S_IFREG,
              info.st_uid == geteuid(), info.st_mode & 0o077 == 0 else { return nil }
        var buffer = [UInt8](repeating: 0, count: 256)
        let count = read(fd, &buffer, buffer.count)
        guard count > 0 else { return nil }
        let line = String(decoding: buffer[..<count], as: UTF8.self)
            .trimmingCharacters(in: .whitespacesAndNewlines)
        guard line.hasPrefix(header + ": ") else { return nil }
        let token = line.dropFirst(header.count + 2)
        return token.count == 64 && token.allSatisfy(\.isHexDigit) ? String(token) : nil
    }

    private static func tokenFile(port: Int) -> String? {
        let name = "control-\(port).token"
        if let root = ProcessInfo.processInfo.environment["JM_APP_ISOLATION_ROOT"] {
            return root + "/" + name
        }
        // Not NSHomeDirectory(): in the sandboxed extension that is the
        // container. Its entitlement names this file for port 11050.
        guard let account = getpwuid(geteuid()) else { return nil }
        return String(cString: account.pointee.pw_dir)
            + "/Library/Application Support/JuiceMount/service/" + name
    }

    private final class Reply: @unchecked Sendable {
        private let lock = NSLock()
        private var data: Data?
        // Written before the semaphore is signalled and read after it.
        private(set) var status = 0
        private(set) var error: Error?
        func set(_ value: Data?, status: Int = 0, error: Error? = nil) {
            lock.lock()
            data = value
            self.status = status
            self.error = error
            lock.unlock()
        }
        func get() -> Data? { lock.lock(); defer { lock.unlock() }; return data }
    }
}

/// A call that the service answered, and that failed.
public struct ControlPortError: LocalizedError {
    public let text: String
    public var errorDescription: String? { text }
}

extension URLSession {
    /// dataTask with the token. If the service restarted between reading the
    /// file and the call, it refused before it did anything; the call is then
    /// repeated once with the new token. A call on URLSession.shared runs on
    /// ControlPort.session.
    ///
    /// A call that stays refused ends with an Error whose text the user can
    /// read. The response is the 403, and the data says the same text as JSON.
    public func controlTask(
        with request: URLRequest,
        completionHandler: @escaping (Data?, URLResponse?, Error?) -> Void
    ) -> URLSessionDataTask {
        let finish = Completion(call: completionHandler)
        let sent = ControlPort.token(for: request.url)
        let session = self === URLSession.shared ? ControlPort.session : self
        return session.dataTask(with: request.withControlToken(sent)) { data, response, error in
            guard refused(response) else {
                finish.call(data, response, error)
                return
            }
            guard let now = ControlPort.token(for: request.url), now != sent else {
                finish.refused(response)
                return
            }
            // Not on the caller's session: its owner may have closed it by now.
            ControlPort.session.dataTask(with: request.withControlToken(now)) { data, response, error in
                if refused(response) {
                    finish.refused(response)
                } else {
                    finish.call(data, response, error)
                }
            }.resume()
        }
    }
}

private func refused(_ response: URLResponse?) -> Bool {
    (response as? HTTPURLResponse)?.value(forHTTPHeaderField: ControlPort.refusedHeader) != nil
}

private struct Completion: @unchecked Sendable {
    let call: (Data?, URLResponse?, Error?) -> Void
    func refused(_ response: URLResponse?) {
        call(ControlPort.refusedAnswer, response, ControlPortError(text: ControlPort.refusedText))
    }
}

private extension URLRequest {
    func withControlToken(_ token: String?) -> URLRequest {
        guard let token else { return self }
        var request = self
        request.setValue(token, forHTTPHeaderField: ControlPort.header)
        return request
    }
}
