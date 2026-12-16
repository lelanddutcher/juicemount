import Foundation

// Compile with the production Core/IsolationContract.swift:
//   swiftc -parse-as-library app/JuiceMount/Sources/JuiceMount/Core/IsolationContract.swift \
//     app/JuiceMount/Tests/IsolationContractProbe.swift -o <scratch>/probe && <scratch>/probe
@main
struct IsolationContractProbe {
    struct Boom: Error {}

    static func main() {
        var failures = 0
        func check(_ plist: Any?, _ inspection: Result<Int?, Error>, refuses: Bool, _ what: String) {
            let got = IsolationContract.decide(requireIsolationPlistValue: plist, inspection: inspection)
            let refused: Bool
            if case .refuse = got { refused = true } else { refused = false }
            if refused != refuses { print("FAIL: \(what): got \(got), want \(refuses ? "refuse" : "proceed")"); failures += 1 }
        }
        let none: Result<Int?, Error> = .success(nil)
        let scope: Result<Int?, Error> = .success(1)
        let bad: Result<Int?, Error> = .failure(Boom())

        // Ordinary build: key absent or explicitly false.
        check(nil, none, refuses: false, "no key, no isolation")
        check(false, none, refuses: false, "false, no isolation")
        check(NSNumber(value: false), none, refuses: false, "NSNumber false, no isolation")
        check(nil, scope, refuses: false, "no key, valid isolation")
        check(nil, bad, refuses: true, "no key, invalid isolation env fails closed")
        check(false, bad, refuses: true, "false, invalid isolation env fails closed")

        // Test/acceptance bundle: anything but false requires a valid scope.
        check(true, none, refuses: true, "true, no isolation")
        check(NSNumber(value: true), none, refuses: true, "NSNumber true, no isolation")
        check(true, scope, refuses: false, "true, valid isolation")
        check(true, bad, refuses: true, "true, invalid isolation env")
        check("false", none, refuses: true, "string \"false\" is not false")
        check("", none, refuses: true, "empty string")
        check(0, none, refuses: true, "integer 0 is not a boolean false")
        check(NSNumber(value: 0), none, refuses: true, "NSNumber 0 is not a boolean false")
        check([Any](), none, refuses: true, "array")
        check(["a": 1], none, refuses: true, "dictionary")
        check(NSNull(), none, refuses: true, "null")
        check("1", scope, refuses: false, "string value with valid isolation")

        if IsolationContract.refusalExitCode != 78 { print("FAIL: exit code must be EX_CONFIG 78"); failures += 1 }
        if failures > 0 { exit(1) }
        print("PASS: isolation contract")
    }
}
