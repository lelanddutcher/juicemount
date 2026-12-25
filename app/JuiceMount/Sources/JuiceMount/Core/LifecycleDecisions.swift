import Foundation

/// What Quit does before it touches the volume. Pure, so the choice is checked
/// by Tests/LifecycleDecisionProbe.swift without a running app.
enum QuitStep: Equatable {
    /// Nothing of this app is connected. Quit at once, with no question.
    case quitNow
    /// No copy can be under way: release what is left, with no upload question.
    /// The service refuses by itself if it does find an unfinished upload.
    case disconnect
    /// The volume is on, or its state is not known: check the upload queue.
    case askAboutUploads
}

/// What NFSServerQuitState() reports (same raw values).
enum QuitState: Int32 {
    case unknown = 0
    case stopped = 1
    case active = 2
    case busy = 3
    case noService = 4
    case otherBuild = 5
}

enum QuitDecision {
    /// `volumeMounted` reads the mount table, nil when it gives no answer. It
    /// is asked only without a service: that read can hang on a half-made mount.
    static func next(state: QuitState, volumeMounted: () -> Bool?) -> QuitStep {
        switch state {
        case .stopped, .busy:
            return .disconnect
        case .noService:
            return volumeMounted() == false ? .quitNow : .askAboutUploads
        case .otherBuild:
            // The previous version's service keeps its volume and its queue.
            return .quitNow
        case .active, .unknown:
            return .askAboutUploads
        }
    }
}

/// What a Stop that did not complete means, and what helps after an error. A
/// person always has one button that helps, and the text names it.
enum StoppedDecision {
    /// Without a service and without a mounted volume there is nothing to stop:
    /// for example after a first Start whose service macOS never ran.
    static func nothingLeft(state: QuitState, volumeMounted: () -> Bool?) -> Bool {
        state == .noService && volumeMounted() == false
    }

    /// `stopsFailed`: Stops in a row that did not complete.
    static func help(error: String, stopsFailed: Int, loginItems: Bool, disconnected: Bool) -> String {
        if stopsFailed >= 2 {
            return "The earlier session does not end. Restart the Mac, then open JuiceMount. Files that wait for upload are safe on this Mac."
        }
        if stopsFailed == 1 {
            return "JuiceMount goes on finishing the stop by itself. To use the volume again, click \"Start JuiceMount\"."
        }
        if loginItems {
            return "Click \"Open Login Items…\" and switch JuiceMount off and on, or restart the Mac. Then click \"Start JuiceMount\"."
        }
        if disconnected {
            return "JuiceMount tries again by itself. If this lasts, click \"Stop everything\", then \"Start JuiceMount\"."
        }
        if let names = StartRefusal.environmentNames(error) { return StartRefusal.environmentStep(names) }
        if error.contains("is not finished yet") { return "JuiceMount tries again by itself every few seconds. If this lasts, restart the Mac." }
        if error.contains("shutdown is incomplete") || error.contains("cleanup is incomplete") || error.contains("still in use") {
            return "Click \"Stop everything\", then \"Start JuiceMount\"."
        }
        return "Click \"Start JuiceMount\" to try again."
    }
}

/// The answer of NFSServerMountStatus (bridge/kept_files.go): why the volume is
/// not mounted while the service runs, and which files moved out of its folder.
public struct MountStatus: Decodable, Equatable, Sendable {
    public struct Problem: Decodable, Equatable, Sendable {
        public var kind: String
        public var text: String
    }
    struct Kept: Decodable, Equatable, Sendable {
        var folder: String
        var count: Int
        var names: [String]?
    }
    var problem: Problem?
    var kept: [Kept]?

    static func decode(_ raw: String?) -> MountStatus {
        raw.flatMap { try? JSONDecoder().decode(MountStatus.self, from: Data($0.utf8)) } ?? MountStatus()
    }
}

/// A Start that the service refuses because of a JM_ variable in the app's
/// environment (unsupportedServingEnv in bridge/service_control.go).
enum StartRefusal {
    static let environmentPrefix = "JuiceMount does not start with these environment variables: "

    static func environmentNames(_ error: String) -> [String]? {
        guard let start = error.range(of: environmentPrefix)?.upperBound else { return nil }
        let names = error[start...].split(whereSeparator: { $0 == "," || $0.isWhitespace })
            .map(String.init).filter { $0.hasPrefix("JM_") }
        return names.isEmpty ? nil : names
    }

    static func environmentCause(_ names: [String]) -> String {
        "\(names.joined(separator: ", ")) \(names.count == 1 ? "is" : "are") set on this Mac. " +
            "JuiceMount's background service does not know \(names.count == 1 ? "it" : "them"), so JuiceMount does not start."
    }

    static func environmentStep(_ names: [String]) -> String {
        "Type in Terminal:\n" + names.map { "  launchctl unsetenv \($0)\n" }.joined() +
            "Then quit JuiceMount and open it again from the Applications folder."
    }
}

/// Why a Start failed, when nothing more special is known. The settings are to
/// blame only when a server refused them.
enum StartFailure {
    static func settingsRefused(_ error: String) -> Bool {
        let lower = error.lowercased()
        return ["wrongpass", "noauth", "invalid username-password", "user is disabled", "invalidaccesskeyid",
                "signaturedoesnotmatch", "accessdenied", "nosuchbucket", "parse config", "redis url"].contains { lower.contains($0) }
    }

    /// The process that holds the volume was slow or ended.
    static func backgroundProcess(_ error: String) -> Bool {
        ["selected owner", "volume owner", "the volume's background process", "serving service unavailable"].contains { error.contains($0) }
    }

    static func cause(_ error: String) -> String {
        if settingsRefused(error) {
            return "The server refused the settings: wrong Redis URL, wrong bucket, or wrong credentials."
        }
        if backgroundProcess(error) {
            return "JuiceMount's background process did not answer in time. This can happen when the Mac has just started."
        }
        let reason = error.hasPrefix("Failed to start: ") ? String(error.dropFirst("Failed to start: ".count)) : error
        return "JuiceMount gave this reason: \(reason)"
    }

    /// nil: check the settings.
    static func step(_ error: String) -> String? {
        settingsRefused(error) ? nil :
            "Click \"Start JuiceMount\" again. If this repeats, restart the Mac. Files that wait for upload are safe on this Mac."
    }
}

/// Whether the mounted volume answers, from the word of the service's own look
/// at it ("nfs" in /health, health/monitor.go). "busy (heavy ingest)" is a volume
/// that works.
enum VolumeAnswer {
    static func silent(_ word: String?) -> Bool {
        guard let word else { return false }
        return word.hasPrefix("stale") || word.hasPrefix("unresponsive")
    }

    static let headline = "Volume not answering"

    static func text(_ word: String) -> String {
        "The volume does not answer. " + (word.contains("unmount helper")
            ? "JuiceMount needs its background helper to bring it back. Turn on JuiceMount in System Settings → General → Login Items & Extensions."
            : "JuiceMount tries to bring it back by itself. If this lasts, click \"Stop everything\", then \"Start JuiceMount\".")
    }
}

/// Whether JuiceMount's background service answers at all. While it stands still
/// it says nothing about the volume, and the last state would stay on for ever.
/// It counts the app's looks, one every two seconds, and no time: a Mac that
/// wakes up has missed none.
struct ServiceSilence {
    static let looks = 5
    private var unanswered = 0

    mutating func asks() { unanswered += 1 }
    mutating func answers() { unanswered = 0 }
    var silent: Bool { unanswered >= Self.looks }

    /// The text of the transport when nothing came back (serviceUnreachedPrefix in
    /// bridge/service_control.go). Everything else is an answer.
    static func isAnswer(_ text: String) -> Bool { !text.hasPrefix("error: serving service unavailable") }

    /// Stands in for the service's own word about the volume.
    static let word = "no answer from the background service"
    static let headline = "Background service not answering"
    static let text = "JuiceMount's background service does not answer. Programs that use the volume wait for it. " +
        "If this lasts longer than some minutes, restart the Mac. Files that wait for upload are safe on this Mac."
}

/// What the menu says about a volume that is not mounted, or that does not
/// answer. The text always comes with a button that helps, or names it.
enum MountRowDecision {
    /// `silent`: the word of a volume that does not answer (VolumeAnswer), else nil.
    static func text(problem: MountStatus.Problem?, volumeMounted: Bool, silent: String?, serving: Bool) -> String? {
        if let problem { return problem.text }
        guard serving else { return nil }
        if !volumeMounted { return "Volume not mounted. Finder can't see your files." }
        return silent.map { $0 == ServiceSilence.word ? ServiceSilence.text : VolumeAnswer.text($0) }
    }

    /// Mount Now needs a service that serves the volume, and no volume in the
    /// way. While the service waits for the volume's last connection, the text
    /// names Start or a restart.
    static func offersMountNow(_ problem: MountStatus.Problem?, volumeMounted: Bool) -> Bool {
        problem.map { $0.kind != "earlier" && $0.kind != "restart" } ?? !volumeMounted
    }

    /// The short word for a volume that is not there or does not answer.
    /// Nil: nothing is wrong with it.
    static func headline(_ problem: MountStatus.Problem?, volumeMounted: Bool, silent: String?) -> String? {
        if problem?.kind == "ejected" { return "Ejected" }
        if problem != nil || !volumeMounted { return "Volume not mounted" }
        return silent.map { $0 == ServiceSilence.word ? ServiceSilence.headline : VolumeAnswer.headline }
    }

    /// The line "Volume" in the health details.
    static func detail(_ problem: MountStatus.Problem?, volumeMounted: Bool, silent: String?, serving: Bool) -> (word: String, ok: Bool) {
        guard serving else { return ("down", false) }
        switch headline(problem, volumeMounted: volumeMounted, silent: silent) {
        case nil: return ("OK", true)
        case "Ejected": return ("ejected", true) // what the person asked for
        case VolumeAnswer.headline: return ("not answering", false)
        case ServiceSilence.headline: return ("not known", false)
        default: return ("not mounted", false)
        }
    }

    /// The next step after a Mount Now that failed; nil: the usual advice.
    static func nextStep(_ problem: MountStatus.Problem?) -> String? {
        switch problem?.kind {
        case "password": return "Click Mount Now again and type the password of an administrator of this Mac."
        case "files": return "Move the files to another folder in Finder, then click Mount Now."
        default: return nil
        }
    }
}

/// Files that were in the volume's folder while the volume was away. The user
/// reads of each folder once.
enum KeptFilesNotice {
    static func next(_ kept: [MountStatus.Kept]?, shown: Set<String>) -> MountStatus.Kept? {
        kept?.first { !shown.contains($0.folder) }
    }

    static func title(_ kept: MountStatus.Kept) -> String {
        kept.count == 1 ? "1 file was saved to this Mac while the volume was away"
            : "\(kept.count) files were saved to this Mac while the volume was away"
    }

    static func text(_ kept: MountStatus.Kept) -> String {
        let names = kept.names ?? []
        let more = kept.count > names.count ? " and \(kept.count - names.count) more" : ""
        return "\(names.joined(separator: ", "))\(more)\n\nThey are not on the volume. JuiceMount moved them to this folder:\n\(kept.folder)\n\nCopy what you need to the volume."
    }
}

/// The answer of NFSServerHandOver (bridge/serving_handover.go).
struct HandOverReply: Decodable, Equatable {
    var state: String
    var waitingFor: String?
    var count: Int?
    var reason: String?

    /// The service tried to release the volume and could not. Versions before
    /// the reasons say "files" for every cause.
    var refusedRelease: Bool { state == "waiting" && ["files", "unmount", "check"].contains(waitingFor) }

    /// macOS itself said that the volume is in use. Versions before the reasons
    /// do not tell.
    var macOSSaysInUse: Bool { state == "waiting" && waitingFor == "files" && reason?.isEmpty == false }

    enum CodingKeys: String, CodingKey { case state, count, reason, waitingFor = "waiting_for" }

    static func decode(_ raw: String?) -> HandOverReply {
        raw.flatMap { try? JSONDecoder().decode(HandOverReply.self, from: Data($0.utf8)) }
            ?? HandOverReply(state: "unknown")
    }
}

enum HandOverStep: Equatable {
    /// The previous service ends by itself; macOS starts the new one.
    case waitForNewService
    /// The previous service is idle but cannot end by itself.
    case registerAgain
    /// It ends by itself, but macOS would start another copy or nothing: register
    /// this copy as soon as nothing answers.
    case registerWhenSilent
    /// It still serves a volume: check for open files, then ask it to release.
    case checkVolume
    case wait(String)
    case refuse
}

/// How the new version takes over from the previous version's service after an
/// update. It never replaces a service that may still hold a volume.
enum HandOverDecision {
    /// Another build answered instead of this one. With a second copy of the
    /// app open that is no update: its volume must not be taken from it.
    static func mayBegin(otherBuildAnswers: Bool, earlierExits: Int, otherCopies: Int) -> Bool {
        otherBuildAnswers && earlierExits < 3 && otherCopies == 0
    }

    /// `earlierExits`: how often a service already ended in this hand-over and
    /// another build answered again. Then macOS still starts the other copy.
    /// `ownFileRegistered` false: the service runs from the other agent file.
    static func next(_ reply: HandOverReply, earlierExits: Int, ownFileRegistered: Bool) -> HandOverStep {
        switch reply.state {
        case "leaving": return earlierExits == 0 && ownFileRegistered ? .waitForNewService : .registerWhenSilent
        case "replace": return .registerAgain
        case "waiting":
            switch reply.waitingFor {
            case "volume": return .checkVolume
            case "uploads": return .wait(uploadsMessage(reply.count ?? 0))
            case "files": return .wait(prefix + "release the volume. Close files and windows that are open on it.")
            case "unmount": return .wait(prefix + "release the volume. macOS did not unmount it. JuiceMount tries again by itself.")
            case "check": return .wait(prefix + "finish its check of the volume.")
            case "cache": return .wait(prefix + "close its cache. The volume is already disconnected and comes back afterwards. If this does not end, restart the Mac.")
            default: return .wait(prefix + "finish a start or a stop.")
            }
        default: return .refuse // our own busy service, or no clear answer
        }
    }

    /// nil when the previous version may be asked to release its volume. A
    /// queued upload continues in the new version; a running one is not cut.
    /// `apps` nil: the list of open files gives no answer. After a minute the
    /// ordinary unmount decides, which macOS refuses while a file is open.
    static func holdsVolume(runningUploads: Int?, openIn apps: [String]?, unknownFor seconds: Double = 0) -> String? {
        guard let runningUploads else { return prefix + "answer. If this does not end, restart the Mac." }
        if runningUploads > 0 { return uploadsMessage(runningUploads) }
        guard let apps else { return seconds < 60 ? prefix + "check for open files." : nil }
        if !apps.isEmpty { return prefix + "release the volume. Close its files in: \(apps.joined(separator: ", "))." }
        return nil
    }

    /// The previous version can be unable to let its volume go for ever: the new
    /// eject helper refuses a service whose program file was replaced, and a
    /// mount that is gone already never counted as released. After a minute of
    /// refusals its service is ended, and the new one clears up. Only when that
    /// loses nothing: every save is on the server (`savesWait`), and no app has a
    /// file open. When macOS says that the volume is in use, an empty list of apps
    /// is wrong: it does not show every process.
    /// `volumeMounted` false: there is no volume to have files open on.
    /// `lookTook`: macOS kills the service, so what was seen must be new.
    static func endsPrevious(refusedFor seconds: Double?, savesWait: Bool?, openIn apps: [String]?, volumeMounted: Bool?,
                             macOSSaysInUse: Bool, lookTook: Double) -> Bool {
        guard let seconds, seconds >= 60, savesWait == false, lookTook <= lookLimit else { return false }
        return volumeMounted == false || (apps?.isEmpty == true && !macOSSaysInUse)
    }

    /// The most seconds from the start of the last look at the open files, the
    /// mount and the saves to the request to macOS to end the service.
    static let lookLimit = 2.0

    /// Instead of the plain reason, when only saves keep the previous version.
    static let savesHold = prefix + "upload its last saves. It cannot release the volume. The saves are safe on this Mac. If this does not end, restart the Mac."

    static let endingPrevious = "Update almost done. Ending the previous version's background service…"

    private static let prefix = "Update almost done. Waiting for the previous version of JuiceMount to "
    private static func uploadsMessage(_ n: Int) -> String {
        prefix + "finish \(n) upload\(n == 1 ? "" : "s")."
    }
}
