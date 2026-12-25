import Foundation

@main
struct HelperLogProbe {
    static func main() {
        var failures = 0
        func check(_ ok: Bool, _ what: String) {
            if !ok { print("FAIL: \(what)"); failures += 1 }
        }
        let head = "2026-12-24 09:00:00.000 Df juicemount-unmountd[310:1a2b] [com.juicemount.unmountd:unmount] "
        func report(_ out: String, _ code: Int32 = 0, _ err: String = "") -> String {
            HelperLog.report(stdout: out, stderr: err, exitCode: code) { CredentialMarkers.found(in: $0) }
        }
        let shown = report("Timestamp               Ty Process[PID:TID]\n\(head)unmount of volume \"/Volumes/Work\" begins\n\(head)a token\n\(head)forcing\n")
        check(shown.contains("/Volumes/Work") && shown.contains("forcing"), "the helper's lines are in the report")
        check(!shown.contains("a token") && shown.contains("1 lines left out"), "only the unsafe line goes: \(shown)")
        // The report writes the text through redact, which drops a file with a marker word.
        let named = CredentialMarkers.redact(report("\(head)unmount of volume \"/Volumes/Work\" begins\n\(head)unmount of volume \"/Volumes/Token Films\" begins\n"))
        check(named.contains("/Volumes/Work") && named.contains("1 lines left out") && !named.contains("Films"), "a volume named Token Films costs its own line only: \(named)")
        let refused = CredentialMarkers.redact(report("\(head)forcing\n", 77, "no token"))
        check(refused.contains("forcing") && refused.contains("Only an administrator"), "a refusal keeps the lines: \(refused)")
        check(!shown.contains("Timestamp"), "no column titles")
        check(report("Timestamp  Ty\n").contains("no line of the eject helper"), "an empty log says so")
        check(report("", 77, "log: must be admin").contains("Only an administrator") , "a refusal says so")
        let late = report("\(head)forcing\n", -1)
        check(late.contains("forcing") && late.contains("in time") && !late.contains("administrator"), "a log that took too long is no refusal: \(late)")
        let many = report((1...5000).map { "\(head)line \($0)" }.joined(separator: "\n"))
        check(many.contains("line 5000") && !many.contains("line 1000\n"), "a long log keeps its end")
        if failures > 0 { exit(1) }
        print("PASS: helper log")
    }
}
