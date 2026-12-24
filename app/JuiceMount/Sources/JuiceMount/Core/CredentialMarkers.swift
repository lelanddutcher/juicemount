import Foundation

/// Words that may stand beside a credential. A file of a problem report that holds
/// one is left out. Pure, so Tests/HelperLogProbe.swift uses the real list.
enum CredentialMarkers {
    // "fingerprint": the enrollment fingerprint is a function of this Mac's
    // secret, and the Mac accepts it as proof that a server knows that
    // secret, so it must not reach a diagnostics zip attached to an issue.
    private static let markers =
        ["password", "passwd", "secret", "token", "credential",
         "authorization", "cookie", "api_key", "apikey",
         "access_key", "private_key", "signature", "bearer",
         "x-amz", "redis_url", "fingerprint", "://"]

    static func found(in text: String) -> Bool {
        let lowered = text.lowercased()
        return markers.contains(where: lowered.contains)
    }

    /// Omit the entire artifact when a marker appears: values in JSON or logs
    /// can be on later lines and cannot be safely redacted line by line.
    static func redact(_ text: String) -> String {
        found(in: text) ? "(content omitted: credential-bearing content)\n" : text
    }
}
