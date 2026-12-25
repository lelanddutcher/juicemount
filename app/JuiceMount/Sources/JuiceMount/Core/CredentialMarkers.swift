import Foundation

/// Words that may stand beside a credential. What holds one is left out of a
/// problem report: the entry of a log (LogExcerpt), the line of a list whose lines
/// stand alone, else the whole file. Pure, so Tests/HelperLogProbe.swift uses the
/// real list.
enum CredentialMarkers {
    // "fingerprint": the enrollment fingerprint is a function of this Mac's
    // secret, and the Mac accepts it as proof that a server knows that
    // secret, so it must not reach a diagnostics zip attached to an issue.
    private static let markers =
        ["password", "passwd", "secret", "token", "credential",
         "authorization", "cookie", "api_key", "apikey",
         "access_key", "private_key", "signature", "bearer",
         "x-amz", "redis_url", "fingerprint", "://",
         // The first and last line of a key file: "BEGIN RSA PRIVATE KEY".
         "private key"]

    static func found(in text: String) -> Bool {
        let lowered = text.lowercased()
        // .literal: an accent typed after a marker must not hide it.
        return markers.contains { lowered.range(of: $0, options: .literal) != nil }
    }

    /// Omit the entire artifact when a marker appears: values in JSON can be on
    /// later lines and cannot be safely redacted line by line.
    static func redact(_ text: String) -> String {
        found(in: text) ? "(content omitted: credential-bearing content)\n" : text
    }
}
