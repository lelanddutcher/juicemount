import Foundation

/// The eject helper's lines in the macOS system log, for a problem report: which
/// volume it unmounted, when, and why. Pure, so Tests/HelperLogProbe.swift checks
/// it without a helper.
enum HelperLog {
    static let command = ["/usr/bin/log", "show", "--last", "3d", "--style", "compact",
                          "--predicate", "subsystem == \"com.juicemount.unmountd\""]
    private static let limit = 4000

    /// What the report says. Each line of the helper stands alone, so a line that
    /// may hold a credential goes and the others stay. The words here must not be
    /// markers of CredentialMarkers, or the whole file stays out of the report.
    static func report(stdout: String, stderr: String, exitCode: Int32, isUnsafe: (String) -> Bool) -> String {
        var dropped = 0
        let lines = stdout.split(separator: "\n").map(String.init).filter { line in
            guard line.contains("com.juicemount.unmountd") else { return false } // the column titles
            if isUnsafe(line) { dropped += 1; return false }
            return true
        }
        var text = lines.suffix(limit).joined(separator: "\n") + "\n"
        if lines.isEmpty { text = "(no line of the eject helper in the last three days)\n" }
        if dropped > 0 { text += "(\(dropped) lines left out: a word in them could belong to a login)\n" }
        if exitCode < 0 { // the exporter ended it, or it could not start
            text += "(macOS did not give the whole log in time)\n"
        } else if exitCode != 0 {
            text += "(macOS did not give the whole log. Only an administrator can read it: \(isUnsafe(stderr) ? "" : stderr.prefix(300)))\n"
        }
        return text
    }
}
