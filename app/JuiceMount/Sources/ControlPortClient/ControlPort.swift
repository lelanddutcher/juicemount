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

    static func token(for url: URL?) -> String? {
        // "localhost" can lead to ::1, where another user may hold the port.
        guard let url, url.scheme == "http", let port = url.port,
              url.host == "127.0.0.1" || url.host == "::1" || url.host == "[::1]",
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
        func set(_ value: Data?) { lock.lock(); data = value; lock.unlock() }
        func get() -> Data? { lock.lock(); defer { lock.unlock() }; return data }
    }
}

extension URLSession {
    /// dataTask with the token. If the service restarted between reading the
    /// file and the call, it refused before it did anything; the call is then
    /// repeated once with the new token. A call on URLSession.shared runs on
    /// ControlPort.session.
    public func controlTask(
        with request: URLRequest,
        completionHandler: @escaping (Data?, URLResponse?, Error?) -> Void
    ) -> URLSessionDataTask {
        let finish = Completion(call: completionHandler)
        let sent = ControlPort.token(for: request.url)
        let session = self === URLSession.shared ? ControlPort.session : self
        return session.dataTask(with: request.withControlToken(sent)) { data, response, error in
            guard let http = response as? HTTPURLResponse,
                  http.value(forHTTPHeaderField: ControlPort.refusedHeader) != nil,
                  let now = ControlPort.token(for: request.url), now != sent else {
                finish.call(data, response, error)
                return
            }
            // Not on the caller's session: its owner may have closed it by now.
            ControlPort.session.dataTask(with: request.withControlToken(now)) { data, response, error in
                finish.call(data, response, error)
            }.resume()
        }
    }
}

private struct Completion: @unchecked Sendable {
    let call: (Data?, URLResponse?, Error?) -> Void
}

private extension URLRequest {
    func withControlToken(_ token: String?) -> URLRequest {
        guard let token else { return self }
        var request = self
        request.setValue(token, forHTTPHeaderField: ControlPort.header)
        return request
    }
}
