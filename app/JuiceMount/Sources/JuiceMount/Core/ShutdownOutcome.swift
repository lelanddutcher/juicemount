import Foundation

/// Typed reason behind a shutdown that the engine reported as incomplete.
/// Raw values are the Go constants in bridge/cbridge.go (shutdownReason*),
/// forwarded by NFSServerLastShutdownOutcome. Pure, so the mapping is checked
/// by Tests/ShutdownOutcomeProbe.swift without a running engine.
enum ShutdownReason: Equatable {
    case complete
    case incomplete
    case fuseOrLinkRetained
    case fuseAdmissionPending
    case networkVolumesPermissionDenied
    /// Refused before anything changed: the volume is still on.
    case uploadsPending
    /// macOS refused to unmount, because something uses the volume. The volume
    /// is on, and everything is as before the Stop.
    case volumeKept
    /// macOS did not confirm the unmount, and nobody could see if the volume is
    /// still there. The Stop counts: the volume does not come back by itself.
    case volumeUnknown
    /// An earlier session ended without cleaning up, and something of it is
    /// still open. Trying again rarely helps; a restart does.
    case earlierSessionAlive
    /// The engine sent a reason this build does not know, or none at all.
    case unknown(String)

    init(raw: String) {
        switch raw {
        case "complete": self = .complete
        case "incomplete": self = .incomplete
        case "fuse_or_link_retained": self = .fuseOrLinkRetained
        case "fuse_admission_pending": self = .fuseAdmissionPending
        case "network_volumes_permission_denied": self = .networkVolumesPermissionDenied
        case "uploads_pending": self = .uploadsPending
        case "volume_kept": self = .volumeKept
        case "volume_unknown": self = .volumeUnknown
        case "earlier_session_alive": self = .earlierSessionAlive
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

    static let completed = ShutdownOutcome(complete: true, reason: .complete, detail: "")

    /// Combine the authoritative C result with the fetched explanation.
    /// - cResult != 0: complete, whatever the JSON says.
    /// - cResult == 0: incomplete. The JSON supplies the reason only when it
    ///   also says incomplete; a fetched "complete" (or an unreadable reply)
    ///   contradicts the C result and degrades to the generic reason.
    static func resolve(cResult: Int32, fetchedJSON: String?) -> ShutdownOutcome {
        if cResult != 0 { return .completed }
        struct Wire: Decodable { let complete: Bool; let reason: String; let detail: String? }
        guard let raw = fetchedJSON, !raw.hasPrefix("error:"),
              let wire = try? JSONDecoder().decode(Wire.self, from: Data(raw.utf8)),
              !wire.complete else {
            return ShutdownOutcome(complete: false, reason: .incomplete, detail: "")
        }
        let reason = ShutdownReason(raw: wire.reason)
        if reason == .complete {
            return ShutdownOutcome(complete: false, reason: .incomplete, detail: wire.detail ?? "")
        }
        return ShutdownOutcome(complete: false, reason: reason, detail: wire.detail ?? "")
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

    static func forOutcome(_ outcome: ShutdownOutcome) -> ShutdownMessage {
        switch outcome.reason {
        case .networkVolumesPermissionDenied:
            return ShutdownMessage(
                title: networkVolumesDenied,
                body: "JuiceMount cannot release its cache volume without that access, so it kept the volume connected for a safe retry. Allow Network Volumes for JuiceMount in System Settings → Privacy & Security → Files & Folders, then retry.",
                offersPrivacySettings: true)
        case .fuseAdmissionPending:
            return ShutdownMessage(
                title: admissionPending,
                body: "If macOS is showing a permission prompt, answer it, then retry. If no prompt is visible, the filesystem is not responding yet; JuiceMount kept its resources open for a safe retry.",
                offersPrivacySettings: true)
        case .fuseOrLinkRetained:
            return ShutdownMessage(
                title: "JuiceMount could not finish disconnecting",
                body: "The cache filesystem or the JuiceMount Link connection is still in use. \(goesOn)",
                offersPrivacySettings: false)
        case .uploadsPending:
            return ShutdownMessage(
                title: "Uploads are not finished",
                body: "Saved files are still on their way to the server. The volume stays on. Wait for the uploads, or use Stop everything: the files stay queued on this Mac and upload after the next Start.",
                offersPrivacySettings: false)
        case .volumeKept:
            return ShutdownMessage(
                title: "The volume is still in use",
                body: volumeKept(fileApps: [], folderApps: []),
                offersPrivacySettings: false)
        case .volumeUnknown:
            return ShutdownMessage(
                title: "The state of the volume is not known",
                body: volumeUnknown,
                offersPrivacySettings: false)
        case .earlierSessionAlive:
            return ShutdownMessage(
                title: "An earlier JuiceMount session is still open",
                body: "It ended without cleaning up, and its cache filesystem or one of its processes is still active. JuiceMount leaves it alone. Wait a minute, then try again. If this repeats, restart the Mac. Files that wait for upload are safe on this Mac.",
                offersPrivacySettings: false)
        case .complete, .incomplete, .unknown:
            return ShutdownMessage(
                title: "JuiceMount could not finish disconnecting",
                body: "An upload, mount, or filesystem operation is still active. \(goesOn)",
                offersPrivacySettings: false)
        }
    }

    /// The service finishes such a stop itself (bridge/unfinished_stop.go).
    static let goesOn = "JuiceMount goes on finishing this by itself. Files that wait for upload are safe on this Mac."

    /// What the two ways out of the message after a failed Quit mean.
    static func quitChoices(_ outcome: ShutdownOutcome) -> String {
        switch outcome.reason {
        case .volumeKept, .uploadsPending:
            return "Quit anyway ends the app and leaves the volume on in the background."
        case .earlierSessionAlive:
            return "Quit anyway ends the app now, and the uploads go on after the next start."
        default:
            return "With Cancel, or when you leave this message open, the volume comes back as soon as that works, and the uploads go on. "
                + "Quit anyway ends the app now, and the uploads go on after the next start."
        }
    }

    static let volumeUnknown = "The state of the volume is not known, because macOS did not answer. It may be off already. Look in Finder, then try Stop again."

    /// Why a Stop left the volume on, with the apps that use it (VolumeHolders).
    static func volumeKept(fileApps: [String], folderApps: [String]) -> String {
        let on = "The volume stays on and works as before"
        func list(_ apps: [String]) -> String {
            apps.count > 3 ? apps.prefix(3).joined(separator: ", ") + " and others" : apps.joined(separator: ", ")
        }
        if !fileApps.isEmpty {
            return "\(on). Files on it are open in: \(list(fileApps)). Close them, then try again."
        }
        if !folderApps.isEmpty {
            return "\(on). A folder on it is in use by: \(list(folderApps)). Leave that folder, then try again."
        }
        return "\(on), because macOS did not release it. Close the files that are open on it, then try again."
    }

    /// Short single-line status for the menu (ServerController.lastError).
    static func statusLine(_ outcome: ShutdownOutcome) -> String {
        switch outcome.reason {
        case .networkVolumesPermissionDenied:
            return "Shutdown is incomplete: \(networkVolumesDenied). Retry Stop after allowing it."
        case .fuseAdmissionPending:
            return "Shutdown is incomplete: waiting for macOS to open the volume (a pending Network Volumes prompt or an unresponsive filesystem). Retry Stop."
        case .fuseOrLinkRetained:
            return "The stop is not finished: the cache filesystem or Link is still in use. JuiceMount goes on with it by itself."
        case .uploadsPending:
            return "Uploads are not finished. The volume stays on."
        case .volumeKept:
            return volumeKept(fileApps: [], folderApps: [])
        case .volumeUnknown:
            return volumeUnknown
        case .earlierSessionAlive:
            return "An earlier JuiceMount session is still open. Wait a minute, then try again. If this repeats, restart the Mac."
        case .complete, .incomplete, .unknown:
            return "The stop is not finished. JuiceMount goes on with it by itself."
        }
    }
}
