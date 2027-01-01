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
    case mountFailed
    /// Generic fallback when the call site doesn't have a specific
    /// remediation script. Better than nothing; consider adding a
    /// dedicated case if a specific category becomes common.
    case generic(action: String)

    fileprivate var kind: RemediationKind {
        switch self {
        case .pinFailed: return .pinFailed
        case .unpinFailed: return .unpinFailed
        case .reclaimFailed: return .reclaimFailed
        case .clearCacheFailed: return .clearCacheFailed
        case .diagnosticsExportFailed: return .diagnosticsExportFailed
        case .syncNowFailed: return .syncNowFailed
        case .startFailed: return .startFailed
        case .stopFailed: return .stopFailed
        case .mountFailed: return .mountFailed
        case .generic(let action): return .generic(action: action)
        }
    }

    fileprivate var title: String { kind.title }

    fileprivate func advice(for rawError: String) -> RemediationAdvice.Content {
        RemediationAdvice.build(kind: kind, rawError: rawError)
    }
}

/// Guides the user to move JuiceMount.app into /Applications (E-25) when it
/// was launched from ~/Downloads, a disk image, or Gatekeeper App Translocation.
/// Never silently overwrites an existing /Applications/JuiceMount.app copy.
@MainActor
enum AppBundleMover {
    /// Set immediately before terminating this process to hand off to the
    /// freshly launched `/Applications/JuiceMount.app` copy. Checked at the
    /// top of `AppDelegate.applicationShouldTerminate` so AppKit exits at once
    /// without probing `/spool`, showing quit dialogs, or calling
    /// `NFSBridge.shutdown()` against the newly launched app's service.
    static private(set) var terminatingForRelaunch = false
    private static var moveInFlight = false

    static var currentIssue: AppLocationGuard.Issue? {
        AppLocationGuard.issue(
            forBundlePath: Bundle.main.bundlePath,
            isolated: AppIsolation.active != nil
        )
    }

    static func guideOrMoveToApplications() {
        guard !moveInFlight, let issue = currentIssue else { return }
        // Never move a running app bundle out from under an active serving
        // process or mounted volume.
        if NFSBridge.isRunning {
            showGuidanceAlert(
                title: "Stop JuiceMount before moving it",
                message: "JuiceMount's background service or mounted volume is currently running. Click Stop everything in the menu first, then move JuiceMount to Applications."
            )
            return
        }
        let currentURL = Bundle.main.bundleURL
        let applicationsURL = URL(fileURLWithPath: "/Applications", isDirectory: true)
        let destURL = applicationsURL.appendingPathComponent("JuiceMount.app", isDirectory: true)

        // Translocated bundles live on a read-only randomized mount whose copy
        // keeps quarantine; Finder drag from Downloads into Applications clears it.
        guard issue.canOfferAutomaticMove else {
            revealApplicationsAndSource(currentURL: currentURL, applicationsURL: applicationsURL, isTranslocated: true)
            showGuidanceAlert(
                title: issue.headline,
                message: "\(issue.shortExplanation)\n\n\(issue.guidance)"
            )
            return
        }

        if FileManager.default.fileExists(atPath: destURL.path) {
            let alert = NSAlert()
            alert.messageText = "JuiceMount is already in Applications"
            alert.informativeText = "An existing copy of JuiceMount.app is already in /Applications. Open Applications in Finder to replace it or launch the installed copy."
            alert.alertStyle = .informational
            let openButton = alert.addButton(withTitle: "Open Applications Folder")
            openButton.keyEquivalent = "\r"
            alert.addButton(withTitle: "Cancel")
            NSApp.activate(ignoringOtherApps: true)
            if alert.runModal() == .alertFirstButtonReturn {
                revealApplicationsAndSource(currentURL: currentURL, applicationsURL: applicationsURL, isTranslocated: false)
            }
            return
        }

        moveInFlight = true
        var stagingURL: URL?
        do {
            if issue.copiesInsteadOfMoves {
                // Stage copy to a hidden sibling in /Applications first so a
                // failed or interrupted copy never leaves a broken bundle.
                let staged = applicationsURL.appendingPathComponent(
                    ".JuiceMount.app.staging-\(UUID().uuidString)",
                    isDirectory: true
                )
                stagingURL = staged
                try FileManager.default.copyItem(at: currentURL, to: staged)
                try FileManager.default.moveItem(at: staged, to: destURL)
                stagingURL = nil
            } else {
                try FileManager.default.moveItem(at: currentURL, to: destURL)
            }
            let config = NSWorkspace.OpenConfiguration()
            config.activates = true
            // Launch a distinct instance at /Applications/JuiceMount.app so
            // macOS does not simply activate the current PID before terminate.
            config.createsNewApplicationInstance = true
            NSWorkspace.shared.openApplication(at: destURL, configuration: config) { _, error in
                Task { @MainActor in
                    if let error {
                        moveInFlight = false
                        showGuidanceAlert(
                            title: "Moved to Applications",
                            message: "JuiceMount was placed in /Applications, but could not be opened automatically (\(error.localizedDescription)). Open JuiceMount from Applications."
                        )
                    } else {
                        terminatingForRelaunch = true
                        (NSApp.delegate as? AppDelegate)?.menuBarController?.closeWindowsForRelaunch()
                        NSApp.terminate(nil)
                    }
                }
            }
        } catch {
            moveInFlight = false
            if let stagingURL {
                try? FileManager.default.removeItem(at: stagingURL)
            }
            revealApplicationsAndSource(currentURL: currentURL, applicationsURL: applicationsURL, isTranslocated: false)
            showGuidanceAlert(
                title: issue.headline,
                message: "macOS didn't allow moving JuiceMount automatically (\(error.localizedDescription)). Drag JuiceMount.app into Applications (or ~/Applications), then open it from there."
            )
        }
    }

    private static func revealApplicationsAndSource(currentURL: URL, applicationsURL: URL, isTranslocated: Bool) {
        NSWorkspace.shared.open(applicationsURL)
        if isTranslocated {
            let downloadsApp = FileManager.default.homeDirectoryForCurrentUser
                .appendingPathComponent("Downloads/JuiceMount.app")
            if FileManager.default.fileExists(atPath: downloadsApp.path) {
                NSWorkspace.shared.activateFileViewerSelecting([downloadsApp])
            } else {
                let downloads = FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent("Downloads")
                NSWorkspace.shared.open(downloads)
            }
        } else {
            NSWorkspace.shared.activateFileViewerSelecting([currentURL])
        }
    }

    private static func showGuidanceAlert(title: String, message: String) {
        let alert = NSAlert()
        alert.messageText = title
        alert.informativeText = message
        alert.alertStyle = .informational
        alert.addButton(withTitle: "OK")
        NSApp.activate(ignoringOtherApps: true)
        alert.runModal()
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
    // E-25: running from Downloads, a disk image, or App Translocation must
    // guide moving JuiceMount.app into /Applications before registering
    // helpers or Login Items.
    if AppLocationGuard.isLocationRefusal(rawError) {
        presentMoveToApplications(category, message: rawError, extraContext: extraContext)
        return
    }
    // Founder Q1 gate: Start was refused because the privileged eject
    // helper is not approved or not answering. That is not a configuration
    // error, so it gets its own alert with the one fix that works.
    if UnmountHelperDecision.isStartGateRefusal(rawError) {
        presentHelperApproval(category, message: rawError, extraContext: extraContext)
        return
    }
    let work = {
        let advice = category.advice(for: rawError)
        let alert = NSAlert()
        alert.messageText = advice.title
        alert.informativeText = advice.informativeText
        alert.alertStyle = .warning

        let okButton = alert.addButton(withTitle: "OK")
        okButton.keyEquivalent = "\r"
        let copyButton = alert.addButton(withTitle: "Copy diagnostic")
        // Make Copy non-default so accidental Enter dismisses without
        // overwriting whatever was on the clipboard.
        copyButton.keyEquivalent = ""

        NSApp.activate(ignoringOtherApps: true)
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

/// E-25 refusal: guide moving JuiceMount.app into /Applications before
/// registering background services or helpers. Safe to call from any queue.
private func presentMoveToApplications(_ category: RemediationCategory, message: String, extraContext: String?) {
    let work: @MainActor () -> Void = {
        let issue = AppBundleMover.currentIssue
        let alert = NSAlert()
        alert.messageText = issue?.headline ?? "Move JuiceMount to Applications"
        alert.informativeText = message
        alert.alertStyle = .warning
        let primaryTitle = (issue?.canOfferAutomaticMove == true)
            ? (issue?.copiesInsteadOfMoves == true ? "Copy to Applications…" : "Move to Applications…")
            : "Open Applications Folder"
        let moveBtn = alert.addButton(withTitle: primaryTitle)
        moveBtn.keyEquivalent = "\r"
        alert.addButton(withTitle: "Not Now")
        let copy = alert.addButton(withTitle: "Copy diagnostic")
        copy.keyEquivalent = ""
        NSApp.activate(ignoringOtherApps: true)
        switch alert.runModal() {
        case .alertFirstButtonReturn:
            AppBundleMover.guideOrMoveToApplications()
        case .alertThirdButtonReturn:
            let pb = NSPasteboard.general
            pb.clearContents()
            pb.setString(buildDiagnostic(category: category, rawError: message, extraContext: extraContext), forType: .string)
        default:
            break
        }
    }
    if Thread.isMainThread {
        MainActor.assumeIsolated { work() }
    } else {
        DispatchQueue.main.async {
            MainActor.assumeIsolated { work() }
        }
    }
}

/// Start refused by the helper gate: say why, offer the Login Items pane.
/// Nothing was mounted or changed. Safe to call from any queue.
private func presentHelperApproval(_ category: RemediationCategory, message: String, extraContext: String?) {
    let work = {
        let alert = NSAlert()
        alert.messageText = "Turn on JuiceMount's background helper"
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
