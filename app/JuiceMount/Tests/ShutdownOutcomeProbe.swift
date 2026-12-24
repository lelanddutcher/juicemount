import Foundation

// Compile with the production Core/ShutdownOutcome.swift:
//   swiftc -parse-as-library app/JuiceMount/Sources/JuiceMount/Core/ShutdownOutcome.swift \
//     app/JuiceMount/Tests/ShutdownOutcomeProbe.swift -o <scratch>/probe && <scratch>/probe
@main
struct ShutdownOutcomeProbe {
    static func main() {
        var failures = 0
        func check(_ ok: Bool, _ what: String) {
            if !ok { print("FAIL: \(what)"); failures += 1 }
        }
        func outcome(_ reason: String) -> ShutdownOutcome {
            ShutdownOutcome.resolve(cResult: 0, fetchedJSON: #"{"complete":false,"reason":"\#(reason)","detail":"d"}"#)
        }

        // The C result is authoritative in both directions.
        check(ShutdownOutcome.resolve(cResult: 1, fetchedJSON: #"{"complete":false,"reason":"incomplete"}"#).complete, "nonzero C result is complete")
        let contradicted = ShutdownOutcome.resolve(cResult: 0, fetchedJSON: #"{"complete":true,"reason":"complete"}"#)
        check(!contradicted.complete && contradicted.reason == .incomplete, "stale 'complete' JSON must not turn a failed shutdown into success")
        let lost = ShutdownOutcome.resolve(cResult: 0, fetchedJSON: "error: serving service unavailable")
        check(!lost.complete && lost.reason == .incomplete, "lost reply degrades to generic incomplete")
        check(ShutdownOutcome.resolve(cResult: 0, fetchedJSON: nil).reason == .incomplete, "nil reply degrades to generic incomplete")
        check(ShutdownOutcome.resolve(cResult: 0, fetchedJSON: "{").reason == .incomplete, "garbage reply degrades to generic incomplete")
        check(outcome("network_volumes_permission_denied").reason == .networkVolumesPermissionDenied, "decode NV denied")
        check(outcome("fuse_admission_pending").reason == .fuseAdmissionPending, "decode admission pending")
        check(outcome("fuse_or_link_retained").reason == .fuseOrLinkRetained, "decode retained")
        check(outcome("uploads_pending").reason == .uploadsPending, "decode uploads pending")
        check(ShutdownMessage.forOutcome(outcome("uploads_pending")).body.contains("The volume stays on"), "uploads pending says nothing was changed")
        check(outcome("earlier_session_alive").reason == .earlierSessionAlive, "decode earlier session")
        for text in [ShutdownMessage.forOutcome(outcome("earlier_session_alive")).body, ShutdownMessage.statusLine(outcome("earlier_session_alive"))] {
            check(text.contains("Wait a minute, then try again") && text.contains("restart the Mac"), "an earlier session names the next step, then the restart: \(text)")
        }
        check(outcome("volume_kept").reason == .volumeKept, "decode volume kept")
        for text in [ShutdownMessage.forOutcome(outcome("volume_kept")).body, ShutdownMessage.statusLine(outcome("volume_kept"))] {
            check(text.contains("The volume stays on") && text.contains("then try again"), "a refused Stop says that the volume is on, and what helps: \(text)")
        }
        check(outcome("volume_unknown").reason == .volumeUnknown, "decode volume unknown")
        for text in [ShutdownMessage.forOutcome(outcome("volume_unknown")).body, ShutdownMessage.statusLine(outcome("volume_unknown"))] {
            check(text.contains("state of the volume is not known") && text.contains("try Stop again") && !text.contains("stays on"), "a Stop that nobody could check says so: \(text)")
        }
        let files = ShutdownMessage.volumeKept(fileApps: ["Resolve", "Preview"], folderApps: ["Terminal"])
        check(files.contains("open in: Resolve, Preview.") && !files.contains("Terminal"), "a refused Stop names the apps with open files: \(files)")
        let folder = ShutdownMessage.volumeKept(fileApps: [], folderApps: ["Terminal"])
        check(folder.contains("in use by: Terminal.") && !folder.contains("open"), "a refused Stop names the app that is in a folder: \(folder)")
        check(ShutdownMessage.volumeKept(fileApps: ["A", "B", "C", "D"], folderApps: []).contains("A, B, C and others."), "a long list is cut")
        check(outcome("brand_new").reason == .unknown("brand_new"), "unknown reason kept as unknown")
        for reason in ["incomplete", "fuse_or_link_retained"] {
            for text in [ShutdownMessage.forOutcome(outcome(reason)).body, ShutdownMessage.statusLine(outcome(reason))] {
                check(text.contains("by itself") && !text.contains("Retry Stop"), "\(reason): nobody has to stop it again: \(text)")
            }
            check(ShutdownMessage.quitChoices(outcome(reason)).contains("the volume comes back"), "\(reason): what happens without a click")
        }
        check(ShutdownMessage.quitChoices(outcome("volume_kept")).contains("leaves the volume on"), "Quit anyway with an open file")
        check(!ShutdownMessage.quitChoices(outcome("earlier_session_alive")).contains("comes back"), "no promise for an earlier session")
        check(outcome("network_volumes_permission_denied").detail == "d", "detail carried")

        // The "not granted" wording appears ONLY for the denied reason.
        let denied = "macOS Network Volumes access was not granted"
        for reason in ["fuse_admission_pending", "fuse_or_link_retained", "incomplete", "", "brand_new"] {
            let m = ShutdownMessage.forOutcome(outcome(reason))
            check(!m.title.contains("not granted") && !m.body.contains("not granted"), "\(reason): must not claim Network Volumes was not granted")
            check(!ShutdownMessage.statusLine(outcome(reason)).contains("not granted"), "\(reason): status line must not claim denial")
        }
        let nv = ShutdownMessage.forOutcome(outcome("network_volumes_permission_denied"))
        check(nv.title == denied, "NV denied title")
        check(nv.offersPrivacySettings, "NV denied offers the settings link")
        check(ShutdownMessage.statusLine(outcome("network_volumes_permission_denied")).contains(denied), "NV denied status line")
        let pending = ShutdownMessage.forOutcome(outcome("fuse_admission_pending"))
        check(pending.title.contains("waiting for macOS to open the volume") || pending.title.contains("Waiting for macOS to open the volume"), "pending names the wait")
        check(pending.title.contains("a pending Network Volumes prompt or an unresponsive filesystem"), "pending wording stays neutral")
        check(!ShutdownMessage.forOutcome(outcome("incomplete")).offersPrivacySettings, "generic incomplete does not send the user to privacy settings")

        if failures > 0 { exit(1) }
        print("PASS: shutdown outcome mapping")
    }
}
