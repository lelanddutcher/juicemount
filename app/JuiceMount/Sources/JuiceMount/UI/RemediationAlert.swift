import AppKit

/// RemediationAlert (B.3, 2026-05-17) replaces raw
/// `showAlert(error.localizedDescription)` patterns with a structured
/// dialog that gives the user:
///
///   1. What failed (one short line)
///   2. Why it likely failed (best-guess cause from the category +
///      raw error string heuristics)
///   3. What to try (a concrete next step, sometimes a command)
///   4. A "Copy diagnostic" button that copies the raw error +
///      JuiceMount version + timestamp to the clipboard for bug
///      reports.
///
/// The motivation: half the QA findings in Loop A turned out to be
/// environmental (Redis unreachable, FUSE dead, auto-offline engaged)
/// — symptoms that looked like product bugs because the app surfaced
/// only the cryptic NSError. The user couldn't tell "I should restart
/// the mount" from "this is a JuiceMount bug to file."
///
/// Add a new category here for every new error path in the app.
/// Categories without an entry fall back to a generic "Try restart"
/// remediation; the dialog still renders cleanly, just less
/// helpfully.
public enum RemediationCategory {
    case pinFailed
    case unpinFailed
    case reclaimFailed
    case clearCacheFailed
    case diagnosticsExportFailed
    case syncNowFailed
    case startFailed
    case stopFailed
    /// LB-2 "Mount Now" (POST-start re-mount of the user-visible NFS
    /// volume) failed.
    case mountFailed(MountStatus.Problem?)
    /// Generic fallback when the call site doesn't have a specific
    /// remediation script. Better than nothing; consider adding a
    /// dedicated case if a specific category becomes common.
    case generic(action: String)

    fileprivate var title: String {
        switch self {
        case .pinFailed: return "Pin failed"
        case .unpinFailed: return "Un-pin failed"
        case .reclaimFailed: return "Reclaim failed"
        case .clearCacheFailed: return "Clear cache failed"
        case .diagnosticsExportFailed: return "Diagnostics export failed"
        case .syncNowFailed: return "Sync Now failed"
        case .startFailed: return "Start failed"
        case .stopFailed: return "Stop failed"
        case .mountFailed: return "Mount failed"
        case .generic(let action): return "\(action) failed"
        }
    }

    /// Best-guess cause line based on the raw error string. Per-
    /// category heuristics layered on top of common patterns
    /// (network errors, permission denials, missing files). When
    /// nothing matches the heuristic, returns a category-specific
    /// generic explanation.
    fileprivate func cause(for rawError: String) -> String {
        let lower = rawError.lowercased()

        // Cross-cutting patterns checked first — they apply to any
        // category.
        if lower.contains("no route to host") {
            return "The backend server is unreachable from this Mac. " +
                   "Wi-Fi may have dropped, or the server's IP changed."
        }
        if lower.contains("connection refused") {
            return "The backend service is reachable but not " +
                   "accepting connections. The server-side container " +
                   "may be stopped or restarting."
        }
        if case .mountFailed(let problem?) = self, problem.kind == "files" { return problem.text }
        if lower.contains("permission denied") || lower.contains("eacces") {
            return "Permission denied. Creating the mount folder needs " +
                   "your administrator approval, and macOS separately " +
                   "asks JuiceMount for access to network volumes."
        }

        // Category-specific.
        switch self {
        case .pinFailed:
            if lower.contains("not initialized") {
                return "The pin store isn't ready yet — the server " +
                       "may still be starting, or the pin database " +
                       "got into a bad state."
            }
            return "The pin store rejected the request. Common " +
                   "causes: server not fully started, or the path " +
                   "isn't under the JuiceMount mount."
        case .unpinFailed:
            return "The pin store couldn't remove the entry. The " +
                   "path may already be un-pinned, or the pin " +
                   "database is locked by another operation."
        case .reclaimFailed:
            return "macOS reports purgeable space but tmutil " +
                   "couldn't free any. The reclaimable space may be " +
                   "in iCloud Drive or system caches that the OS " +
                   "manages on its own under disk pressure."
        case .clearCacheFailed:
            return "Some chunk files couldn't be removed. The cache " +
                   "directory may have permission issues, or the " +
                   "JuiceFS daemon has file descriptors holding them."
        case .diagnosticsExportFailed:
            return "Couldn't write the diagnostic zip. Check that " +
                   "the destination has write permission and free space."
        case .syncNowFailed:
            return "The /verify-pins endpoint didn't respond. The " +
                   "NFS server may be shutting down or already stopped."
        case .startFailed:
            if let names = StartRefusal.environmentNames(rawError) { return StartRefusal.environmentCause(names) }
            if lower.contains("belongs to another app build") {
                return "Another JuiceMount copy or a stale Login Item " +
                       "registration may be holding the background " +
                       "service, so this copy can't use it. Your " +
                       "existing storage was left untouched."
            }
            if rawError.contains(ServingAgentPlist.wrongPlacePrefix) {
                return ServingAgentPlist.wrongPlacePrefix + " Its " +
                       "background service would be gone with it."
            }
            if lower.contains("macos is still checking") {
                return "macOS checks a new app before its first start " +
                       "and has not finished."
            }
            if lower.contains("shutdown is incomplete") || lower.contains("session is not over") {
                return "An earlier JuiceMount session on this Mac has " +
                       "not ended yet. Nothing was changed."
            }
            return "The NFS server couldn't initialize. The most " +
                   "common cause is a configuration error: wrong " +
                   "Redis URL, wrong bucket, or wrong credentials."
        case .stopFailed:
            return "The teardown sequence hit an error. The mount " +
                   "may be in an inconsistent state — check " +
                   "Activity Monitor for stray juicefs processes."
        case .mountFailed:
            if lower.contains("mount already in flight") {
                return "A mount, or a macOS administrator permission " +
                       "prompt for one, is already waiting. The password " +
                       "dialog may be hidden behind other windows."
            }
            if case .mountFailed(let problem?) = self { return problem.text }
            return "macOS couldn't mount the NFS volume. Common " +
                   "causes: the admin-password prompt was cancelled, " +
                   "or something else is occupying the mount point."
        case .generic:
            return "An unexpected error occurred."
        }
    }

    /// Concrete next-step instructions for the user. Per-category
    /// scripts; intentionally specific rather than generic
    /// "try restarting" advice.
    fileprivate func tryThis(for rawError: String) -> String {
        let lower = rawError.lowercased()
        switch self {
        case .pinFailed:
            return "Open Preferences and confirm the server is " +
                   "showing the green dots in the popover. If not, " +
                   "click Stop everything, wait 5s, then Start."
        case .unpinFailed:
            return "Restart JuiceMount: Stop mount and finish sync → " +
                   "Start. If the pin still appears, file an issue " +
                   "with the diagnostic below."
        case .reclaimFailed:
            return "Wait an hour and try again — macOS purges " +
                   "snapshots on its own schedule. If the disk-free " +
                   "row still shows reclaimable space, file an issue."
        case .clearCacheFailed:
            return "Stop mount and finish sync, then run from terminal:\n" +
                   "  rm -rf ~/.juicefs/cache/*/raw/chunks/*\n" +
                   "Then Start again."
        case .diagnosticsExportFailed:
            return "Try a different destination (Desktop usually " +
                   "works). Confirm at least 100 MB free disk space."
        case .syncNowFailed:
            return "Open the popover and check the 4 health dots. " +
                   "If any are red, fix the backend first " +
                   "(usually a network issue)."
        case .startFailed:
            if let names = StartRefusal.environmentNames(rawError) { return StartRefusal.environmentStep(names) }
            if rawError.contains(ServingAgentPlist.wrongPlacePrefix) {
                return "Move JuiceMount to the Applications folder, open " +
                       "it there, then click Start."
            }
            if lower.contains("macos is still checking") {
                return "Wait a minute, then click Start JuiceMount. If " +
                       "this repeats, restart the Mac."
            }
            if lower.contains("shutdown is incomplete") || lower.contains("session is not over") {
                return "Click Stop everything in the menu, then Start " +
                       "JuiceMount. If this repeats, restart the Mac. " +
                       "Files that wait for upload are safe on this Mac."
            }
            if lower.contains("belongs to another app build") {
                return "Quit any other JuiceMount copy, then open System " +
                       "Settings → General → Login Items & Extensions, " +
                       "toggle JuiceMount off and on, and click Start again."
            }
            return "Open Preferences, verify the active profile's " +
                   "Redis URL and bucket URL. Test them from " +
                   "terminal with:\n" +
                   "  redis-cli -u <your-redis-url> ping\n" +
                   "  curl <your-bucket-url>"
        case .stopFailed:
            return "Quit JuiceMount entirely (status bar → Quit), " +
                   "wait 5s, then reopen the app. Check Activity " +
                   "Monitor for stray 'juicefs' processes and kill " +
                   "any you find."
        case .mountFailed:
            if lower.contains("mount already in flight") {
                return "Look for the macOS password dialog (check behind " +
                       "other windows or the Dock) and approve it. If it " +
                       "already closed, wait a moment while the mount " +
                       "finishes, then check the menu bar before trying again."
            }
            if case .mountFailed(let problem) = self, let step = MountRowDecision.nextStep(problem) { return step }
            return "Click Mount Now again and approve the password " +
                   "prompt. If a stuck volume still occupies the mount " +
                   "point, quit JuiceMount and restart the Mac. " +
                   "JuiceMount never ejects a volume by its folder path, " +
                   "because that could eject a different volume."
        case .generic:
            return "Try Stop everything → Start. If the error " +
                   "repeats, file an issue with the diagnostic " +
                   "below."
        }
    }
}

/// Presents the remediation alert on the main thread. Safe to call
/// from any queue — internally hops to main if needed.
///
/// Returns nothing; this is purely user-facing. The "Copy diagnostic"
/// button puts a plain-text snippet on the general pasteboard.
public func presentRemediation(
    _ category: RemediationCategory,
    rawError: String,
    extraContext: String? = nil
) {
    // Founder Q1 gate: Start was refused because the privileged eject
    // helper is not approved or not answering. That is not a configuration
    // error, so it gets its own alert with the one fix that works.
    if UnmountHelperDecision.isStartGateRefusal(rawError) {
        presentLoginItems(category, title: "Turn on JuiceMount's background helper", message: rawError, extraContext: extraContext)
        return
    }
    // macOS did not run the background service: only Login Items or a restart
    // helps, so the alert has that button.
    if ServingAgentDecision.offersLoginItems(rawError) {
        presentLoginItems(category, title: "JuiceMount's background service did not start", message: rawError, extraContext: extraContext)
        return
    }
    let work = {
        let alert = NSAlert()
        alert.messageText = category.title
        alert.informativeText = """
            \(category.cause(for: rawError))

            Try this:
            \(category.tryThis(for: rawError))
            """
        alert.alertStyle = .warning

        let okButton = alert.addButton(withTitle: "OK")
        okButton.keyEquivalent = "\r"
        let copyButton = alert.addButton(withTitle: "Copy diagnostic")
        // Make Copy non-default so accidental Enter dismisses without
        // overwriting whatever was on the clipboard.
        copyButton.keyEquivalent = ""

        let response = alert.runModal()
        if response == .alertSecondButtonReturn {
            let snippet = buildDiagnostic(
                category: category,
                rawError: rawError,
                extraContext: extraContext
            )
            let pb = NSPasteboard.general
            pb.clearContents()
            pb.setString(snippet, forType: .string)
        }
    }
    if Thread.isMainThread {
        work()
    } else {
        DispatchQueue.main.async(execute: work)
    }
}

/// Start refused by the helper gate: say why, offer the Login Items pane.
/// Nothing was mounted or changed. Safe to call from any queue.
private func presentLoginItems(_ category: RemediationCategory, title: String, message: String, extraContext: String?) {
    let work = {
        let alert = NSAlert()
        alert.messageText = title
        alert.informativeText = message
        alert.alertStyle = .warning
        let open = alert.addButton(withTitle: "Open Login Items…")
        open.keyEquivalent = "\r"
        alert.addButton(withTitle: "Not Now")
        let copy = alert.addButton(withTitle: "Copy diagnostic")
        copy.keyEquivalent = ""
        switch alert.runModal() {
        case .alertFirstButtonReturn:
            UnmountHelperService.openLoginItems()
        case .alertThirdButtonReturn:
            let pb = NSPasteboard.general
            pb.clearContents()
            pb.setString(buildDiagnostic(category: category, rawError: message, extraContext: extraContext), forType: .string)
        default:
            break
        }
    }
    if Thread.isMainThread {
        work()
    } else {
        DispatchQueue.main.async(execute: work)
    }
}

/// Files that were in the volume's folder moved to a folder in the user's home.
/// `seen` runs off the main thread after the user has read it.
func presentKeptFiles(_ kept: MountStatus.Kept, seen: @escaping @Sendable () -> Void) {
    DispatchQueue.main.async {
        let alert = NSAlert()
        alert.messageText = KeptFilesNotice.title(kept)
        alert.informativeText = KeptFilesNotice.text(kept)
        alert.addButton(withTitle: "Open Folder")
        alert.addButton(withTitle: "OK")
        NSApp.activate(ignoringOtherApps: true)
        if alert.runModal() == .alertFirstButtonReturn {
            NSWorkspace.shared.open(URL(fileURLWithPath: kept.folder, isDirectory: true))
        }
        DispatchQueue.global(qos: .utility).async(execute: seen)
    }
}

/// Presents the "Why is it slow?" self-diagnosis report (INSTANT-NAV
/// #14) — the /diagnose endpoint's six checks — in the same NSAlert
/// style as presentRemediation: what the verdict is, a compact per-
/// check list (status glyph + title; detail + fix for anything non-ok),
/// and a "Copy diagnostic" button for bug reports. Safe to call from
/// any queue — internally hops to main if needed.
public func presentDiagnosis(_ report: NFSBridge.DiagnoseReport) {
    let work = {
        let alert = NSAlert()
        switch report.overall {
        case "ok":
            alert.messageText = "Everything looks healthy"
            alert.alertStyle = .informational
        case "degraded":
            alert.messageText = "Found likely causes of slowness"
            alert.alertStyle = .warning
        default: // "broken" (or unknown — treat as attention-worthy)
            alert.messageText = "Found problems that need attention"
            alert.alertStyle = .warning
        }
        alert.informativeText = diagnosisSummaryText(report)

        let okButton = alert.addButton(withTitle: "OK")
        okButton.keyEquivalent = "\r"
        let copyButton = alert.addButton(withTitle: "Copy diagnostic")
        // Non-default, same rationale as presentRemediation: accidental
        // Enter must not overwrite the clipboard.
        copyButton.keyEquivalent = ""

        let response = alert.runModal()
        if response == .alertSecondButtonReturn {
            let pb = NSPasteboard.general
            pb.clearContents()
            pb.setString(buildDiagnosisDiagnostic(report), forType: .string)
        }
    }
    if Thread.isMainThread {
        work()
    } else {
        DispatchQueue.main.async(execute: work)
    }
}

/// Status glyph for a check line. Plain text glyphs (not emoji) so the
/// alert reads cleanly at any size.
private func diagnosisGlyph(_ status: String) -> String {
    switch status {
    case "ok":   return "✓"
    case "warn": return "!"
    default:     return "✕" // fail / unknown
    }
}

/// The compact list shown in the alert body: one line per check; non-ok
/// checks get their detail and the concrete fix indented beneath.
private func diagnosisSummaryText(_ report: NFSBridge.DiagnoseReport) -> String {
    var lines: [String] = []
    for check in report.checks {
        lines.append("\(diagnosisGlyph(check.status)) \(check.title)")
        if !check.isOK {
            if !check.detail.isEmpty {
                lines.append("    \(check.detail)")
            }
            if !check.remedy.isEmpty {
                lines.append("    Fix: \(check.remedy)")
            }
        }
        lines.append("")
    }
    if report.checks.allSatisfy({ $0.isOK }) {
        lines.append("Nothing to fix — if it still feels slow, run Export Diagnostics… and file an issue.")
    }
    return lines.joined(separator: "\n")
        .trimmingCharacters(in: .whitespacesAndNewlines)
}

/// Plain-text snippet for "Copy diagnostic" — same header style as
/// buildDiagnostic, with every check's full detail and remedy so a bug
/// report carries the whole picture, including the ok checks.
private func buildDiagnosisDiagnostic(_ report: NFSBridge.DiagnoseReport) -> String {
    let ts = ISO8601DateFormatter().string(from: Date())
    let bundle = Bundle.main
    let version = bundle.infoDictionary?["CFBundleShortVersionString"] as? String ?? "?"
    let build = bundle.infoDictionary?["CFBundleVersion"] as? String ?? "?"
    var lines: [String] = [
        "JuiceMount self-diagnosis report",
        "  overall    : \(report.overall)",
        "  timestamp  : \(ts)",
        "  version    : \(version) (build \(build))",
    ]
    for check in report.checks {
        lines.append("  [\(check.status)] \(check.id) — \(check.title)")
        if !check.detail.isEmpty {
            lines.append("      detail : \(check.detail)")
        }
        if !check.remedy.isEmpty {
            lines.append("      remedy : \(check.remedy)")
        }
    }
    return lines.joined(separator: "\n")
}

/// Builds the plain-text snippet placed on the clipboard when the
/// user clicks "Copy diagnostic". One header line + the raw error +
/// JuiceMount version + timestamp + any per-call extra context.
/// Format is intentionally human-readable rather than JSON so it
/// pastes well into chat, email, or a GitHub issue body.
private func buildDiagnostic(
    category: RemediationCategory,
    rawError: String,
    extraContext: String?
) -> String {
    let ts = ISO8601DateFormatter().string(from: Date())
    let bundle = Bundle.main
    let version = bundle.infoDictionary?["CFBundleShortVersionString"] as? String ?? "?"
    let build = bundle.infoDictionary?["CFBundleVersion"] as? String ?? "?"
    var lines: [String] = [
        "JuiceMount remediation report",
        "  category   : \(category.title)",
        "  timestamp  : \(ts)",
        "  version    : \(version) (build \(build))",
        "  raw error  : \(rawError)",
    ]
    if let extra = extraContext, !extra.isEmpty {
        lines.append("  context    : \(extra)")
    }
    return lines.joined(separator: "\n")
}
