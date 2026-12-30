import Foundation

/// Typed reason behind a shutdown that the engine reported as incomplete.
/// Raw values are the Go constants in bridge/cbridge.go (shutdownReason*),
/// forwarded by NFSServerLastShutdownOutcome. Pure, so the mapping is checked
/// by Tests/ShutdownOutcomeProbe.swift without a running engine.
enum ShutdownReason: Equatable {
    case complete
    case incomplete
    case uploadsPending
    case nfsMountRetained
    case fuseOrLinkRetained
    case fuseAdmissionPending
    case networkVolumesPermissionDenied
    case volumeBusy
    case unmountRefused
    /// The engine sent a reason this build does not know, or none at all.
    case unknown(String)

    init(raw: String) {
        switch raw {
        case "complete": self = .complete
        case "incomplete": self = .incomplete
        case "uploads_pending": self = .uploadsPending
        case "nfs_mount_retained": self = .nfsMountRetained
        case "fuse_or_link_retained": self = .fuseOrLinkRetained
        case "fuse_admission_pending": self = .fuseAdmissionPending
        case "network_volumes_permission_denied": self = .networkVolumesPermissionDenied
        case "volume_busy": self = .volumeBusy
        case "unmount_refused": self = .unmountRefused
        default: self = .unknown(raw)
        }
    }
}

struct ShutdownOutcome: Equatable {
    /// True only when the engine's C call returned nonzero. Never taken from
    /// the fetched JSON: a stale or racing outcome must not turn a failed
    /// shutdown into a successful quit.
    let complete: Bool
    let reason: ShutdownReason
    let detail: String
    /// Owned mounts (NFS volume and/or inner macFUSE mount) still mounted when
    /// shutdown could not complete. Empty on a complete shutdown.
    let remainingMounts: [String]
    /// Distinct program names holding open files on the volume, when reported
    /// by the unmount path.
    let blockers: [String]

    init(complete: Bool, reason: ShutdownReason, detail: String, remainingMounts: [String] = [], blockers: [String] = []) {
        self.complete = complete
        self.reason = reason
        self.detail = detail
        self.remainingMounts = remainingMounts
        self.blockers = blockers
    }

    static let completed = ShutdownOutcome(complete: true, reason: .complete, detail: "", remainingMounts: [], blockers: [])

    /// Combine the authoritative C result with the fetched explanation.
    /// - cResult != 0: complete, whatever the JSON says.
    /// - cResult == 0: incomplete. The JSON supplies the reason only when it
    ///   also says incomplete; a fetched "complete" (or an unreadable reply)
    ///   contradicts the C result and degrades to the generic reason.
    static func resolve(cResult: Int32, fetchedJSON: String?) -> ShutdownOutcome {
        if cResult != 0 { return .completed }
        struct Wire: Decodable {
            let complete: Bool
            let reason: String
            let detail: String?
            let remainingMounts: [String]?
            let blockers: [String]?

            enum CodingKeys: String, CodingKey {
                case complete
                case reason
                case detail
                case remainingMounts = "remaining_mounts"
                case blockers
            }
        }
        guard let raw = fetchedJSON, !raw.hasPrefix("error:"),
              let wire = try? JSONDecoder().decode(Wire.self, from: Data(raw.utf8)),
              !wire.complete else {
            return ShutdownOutcome(complete: false, reason: .incomplete, detail: "")
        }
        let reason = ShutdownReason(raw: wire.reason)
        let mounts = wire.remainingMounts ?? []
        let blockers = (wire.blockers ?? []).filter { !$0.isEmpty }
        if reason == .complete {
            return ShutdownOutcome(complete: false, reason: .incomplete, detail: wire.detail ?? "", remainingMounts: mounts, blockers: blockers)
        }
        return ShutdownOutcome(complete: false, reason: reason, detail: wire.detail ?? "", remainingMounts: mounts, blockers: blockers)
    }
}

/// User-visible wording for an incomplete shutdown.
struct ShutdownMessage: Equatable {
    let title: String
    let body: String
    /// True when the remedy is a macOS privacy setting the user can open.
    let offersPrivacySettings: Bool

    static let networkVolumesDenied = "macOS Network Volumes access was not granted"
    static let admissionPending = "Waiting for macOS to open the volume — a pending Network Volumes prompt or an unresponsive filesystem"

    private static func mountSuffix(_ mounts: [String]) -> String {
        guard !mounts.isEmpty else { return "" }
        return " Still mounted: \(mounts.joined(separator: ", "))."
    }

    static func forOutcome(_ outcome: ShutdownOutcome) -> ShutdownMessage {
        let mounts = mountSuffix(outcome.remainingMounts)
        switch outcome.reason {
        case .networkVolumesPermissionDenied:
            return ShutdownMessage(
                title: networkVolumesDenied,
                body: "JuiceMount cannot release its cache volume without that access, so it kept the volume connected for a safe retry. Allow Network Volumes for JuiceMount in System Settings → Privacy & Security → Files & Folders, then retry.\(mounts)",
                offersPrivacySettings: true)
        case .fuseAdmissionPending:
            return ShutdownMessage(
                title: admissionPending,
                body: "If macOS is showing a permission prompt, answer it, then retry. If no prompt is visible, the filesystem is not responding yet; JuiceMount kept its resources open for a safe retry.\(mounts)",
                offersPrivacySettings: true)
        case .uploadsPending:
            return ShutdownMessage(
                title: "JuiceMount kept the volume open for pending uploads",
                body: "Unfinished saves are waiting on this Mac, so JuiceMount did not disconnect.\(mounts) Wait for uploads to finish, or choose Quit anyway to keep them safe on this Mac for the next launch.",
                offersPrivacySettings: false)
        case .nfsMountRetained:
            return ShutdownMessage(
                title: "The volume is still mounted",
                body: "macOS could not unmount the volume (an app may still have a file open on it).\(mounts) Close apps using the volume and retry.",
                offersPrivacySettings: false)
        case .fuseOrLinkRetained:
            return ShutdownMessage(
                title: "JuiceMount could not finish disconnecting",
                body: "The cache filesystem or the JuiceMount Link connection is still in use. JuiceMount kept them open for a safe retry.\(mounts)",
                offersPrivacySettings: false)
        case .volumeBusy:
            let body: String
            if !outcome.blockers.isEmpty {
                let list = outcome.blockers.joined(separator: ", ")
                let verb = outcome.blockers.count == 1 ? "has" : "have"
                body = "macOS refused to disconnect because \(list) \(verb) open files on the volume. Close those files and retry. The volume stays connected."
            } else {
                body = "macOS refused to disconnect because another program has open files on the volume. Close open files and retry. The volume stays connected."
            }
            return ShutdownMessage(
                title: "Stop was refused — volume is in use",
                body: body,
                offersPrivacySettings: false)
        case .unmountRefused:
            let body = outcome.detail.isEmpty
                ? "macOS refused to disconnect the volume. The volume stays connected for a safe retry."
                : "macOS refused to disconnect the volume (\(outcome.detail)). The volume stays connected for a safe retry."
            return ShutdownMessage(
                title: "Stop was refused — volume is still mounted",
                body: body,
                offersPrivacySettings: false)
        case .complete, .incomplete, .unknown:
            return ShutdownMessage(
                title: "JuiceMount could not finish disconnecting",
                body: "An upload, mount, or filesystem operation is still active. JuiceMount kept its resources open for a safe retry.\(mounts)",
                offersPrivacySettings: false)
        }
    }

    /// Short single-line status for the menu (ServerController.lastError).
    static func statusLine(_ outcome: ShutdownOutcome) -> String {
        let mounts = mountSuffix(outcome.remainingMounts)
        switch outcome.reason {
        case .networkVolumesPermissionDenied:
            return "Shutdown is incomplete: \(networkVolumesDenied). Retry Stop after allowing it.\(mounts)"
        case .fuseAdmissionPending:
            return "Shutdown is incomplete: waiting for macOS to open the volume (a pending Network Volumes prompt or an unresponsive filesystem). Retry Stop.\(mounts)"
        case .uploadsPending:
            return "Stop paused: unfinished saves are still waiting on this Mac.\(mounts)"
        case .nfsMountRetained:
            return "Shutdown is incomplete: the volume is still mounted.\(mounts) Close open files and retry Stop."
        case .fuseOrLinkRetained:
            return "Shutdown is incomplete: the cache filesystem or Link is still in use. Retry Stop before starting again.\(mounts)"
        case .volumeBusy:
            if !outcome.blockers.isEmpty {
                let list = outcome.blockers.joined(separator: ", ")
                let verb = outcome.blockers.count == 1 ? "has" : "have"
                return "Stop refused: \(list) \(verb) open files on the volume. Close them and retry."
            }
            return "Stop refused: a program has open files on the volume. Close them and retry."
        case .unmountRefused:
            if !outcome.detail.isEmpty {
                return "Stop refused: \(outcome.detail)"
            }
            return "Stop refused: macOS kept the volume mounted. Retry Stop."
        case .complete, .incomplete, .unknown:
            return "Shutdown is incomplete. Retry Stop before starting again.\(mounts)"
        }
    }
}
