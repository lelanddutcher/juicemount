import Foundation

// The Swift half of TestSwiftShowsARefusal (internal/controlport): the calls
// behind Clear cache, Reclaim, the upload numbers, Quit and the eject warning,
// against a service that refuses the app ("refused") or accepts it ("accepted").
// Usage: refusal-probe refused|accepted HOST:PORT. CI has the build command.

// SpoolStatus.swift extends NFSBridge, whose own file needs the Go library.
public enum NFSBridge {
    public enum SpoolSafetyState { case verifiedEmpty, pending, unknown }
}

@main
struct ControlRefusalProbe {
    nonisolated(unsafe) static var failures = 0

    static func check(_ what: String, _ ok: Bool, _ got: Any) {
        print(ok ? "PASS \(what)" : "FAIL \(what): \(got)")
        if !ok { failures += 1 }
    }

    final class Answer: @unchecked Sendable {
        var spool: NFSBridge.SpoolStatus?
        var error: Error?
    }

    /// As NFSBridge.spoolStatus reads the answer.
    static func spool(_ address: String) -> Answer {
        let answer = Answer()
        let done = DispatchSemaphore(value: 0)
        URLSession.shared.controlTask(with: URLRequest(url: URL(string: "http://\(address)/spool")!)) { data, response, error in
            answer.spool = data.flatMap { try? JSONDecoder().decode(NFSBridge.SpoolStatus.self, from: $0) }
            answer.spool?.httpStatusCode = (response as? HTTPURLResponse)?.statusCode
            answer.error = error
            done.signal()
        }.resume()
        done.wait()
        return answer
    }

    static func text(_ result: Result<[String: Any], Error>) -> String? {
        if case .failure(let error) = result { return error.localizedDescription }
        return nil
    }

    static func main() {
        let address = CommandLine.arguments[2]
        func command(_ path: String) -> Result<[String: Any], Error> {
            ControlPort.command(URL(string: "http://\(address)\(path)")!)
        }
        let queue = spool(address)
        let withdrawn = EjectNowHTTP.withdraw(metricsAddr: address)
        let ejected = EjectNowHTTP.post(metricsAddr: address, phase: .start)
        let canForce = EjectNowHTTP.capability(metricsAddr: address)
        switch CommandLine.arguments[1] {
        case "refused":
            for path in ["/cache-clear?keep-pinned=true", "/reclaim", "/verify-pins"] {
                let got = text(command(path))
                check(path, got == ControlPort.refusedText, got ?? "shown as done")
            }
            check("upload numbers", queue.spool?.refusal == ControlPort.refusedText, queue.spool as Any)
            check("no old or zero numbers", queue.spool?.enabled == false && queue.spool?.effectiveEnabledForCurrentResponse == nil, queue.spool as Any)
            check("quit warns", queue.spool?.safetyState == .unknown, queue.spool as Any)
            check("error text", queue.error?.localizedDescription == ControlPort.refusedText, queue.error as Any)
            check("eject", ejected == .failed(ControlPort.refusedText), ejected)
            check("withdraw", withdrawn == .failed(ControlPort.refusedText), withdrawn)
            check("no promise to force", !canForce, canForce)
        case "accepted":
            if case .success(let answer) = command("/cache-clear?keep-pinned=true") {
                check("/cache-clear", answer["files_removed"] as? Int == 3, answer)
            } else {
                check("/cache-clear", false, "failed")
            }
            let failed = text(command("/reclaim"))
            check("the service's own error", failed == "tmutil failed", failed ?? "shown as done")
            let unreadable = text(command("/verify-pins"))
            check("an answer that is not JSON", unreadable?.contains("HTTP 500") == true, unreadable ?? "shown as done")
            check("upload numbers", queue.spool?.pendingFiles == 2 && queue.spool?.safetyState == .pending && queue.spool?.refusal == nil, queue.spool as Any)
            check("no error", queue.error == nil, queue.error as Any)
            check("eject", ejected == .ejected, ejected)
            check("force", canForce, canForce)
        default:
            check("mode", false, CommandLine.arguments[1])
        }
        exit(failures == 0 ? 0 : 1)
    }
}
