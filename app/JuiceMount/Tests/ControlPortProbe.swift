import Foundation

// The Swift half of internal/controlport/swift_client_test.go. It calls the
// URL in argv[1] with the real client once for every line on stdin and prints
// "STATUS BODY", or "STATUS error TEXT" (a refusal is "403 error ..."). CI also runs it in the thumbnail extension's sandbox.
// Build: swiftc -parse-as-library app/JuiceMount/Tests/ControlPortProbe.swift \
//   app/JuiceMount/Sources/ControlPortClient/ControlPort.swift

final class Answer: @unchecked Sendable { var text = "" }

@main
struct ControlPortProbe {
    static func main() {
        setvbuf(stdout, nil, _IOLBF, 0)
        let url = URL(string: CommandLine.arguments[1])!
        while readLine() != nil {
            let answer = Answer()
            let done = DispatchSemaphore(value: 0)
            URLSession.shared.controlTask(with: URLRequest(url: url, timeoutInterval: 5)) { data, response, error in
                let status = (response as? HTTPURLResponse)?.statusCode ?? 0
                let text = error.map { "error \($0.localizedDescription)" }
                    ?? String(String(decoding: data ?? Data(), as: UTF8.self).prefix(20))
                answer.text = "\(status) \(text)"
                done.signal()
            }.resume()
            done.wait()
            print(answer.text.trimmingCharacters(in: .newlines))
        }
    }
}
