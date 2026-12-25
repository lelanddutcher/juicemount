import Foundation

// Compile with the production Core/LifecycleDecisions.swift:
//   swiftc -parse-as-library app/JuiceMount/Sources/JuiceMount/Core/LifecycleDecisions.swift \
//     app/JuiceMount/Tests/LifecycleDecisionProbe.swift -o <scratch>/probe && <scratch>/probe
@main
struct LifecycleDecisionProbe {
    static func main() {
        var failures = 0
        func check(_ ok: Bool, _ what: String) {
            if !ok { print("FAIL: \(what)"); failures += 1 }
        }

        // Quit: every service state, with and without a mounted volume.
        let quit: [(QuitState, Bool?, QuitStep)] = [
            (.stopped, false, .disconnect), (.stopped, true, .disconnect),
            (.busy, false, .disconnect), (.busy, true, .disconnect),
            (.noService, false, .quitNow), (.noService, true, .askAboutUploads), (.noService, nil, .askAboutUploads),
            (.otherBuild, false, .quitNow), (.otherBuild, true, .quitNow),
            (.active, false, .askAboutUploads), (.active, true, .askAboutUploads),
            (.unknown, false, .askAboutUploads), (.unknown, true, .askAboutUploads),
        ]
        for (state, mounted, want) in quit {
            var reads = 0
            let got = QuitDecision.next(state: state, volumeMounted: { reads += 1; return mounted })
            check(got == want, "quit \(state) mounted=\(String(describing: mounted)): got \(got), want \(want)")
            check(reads == (state == .noService ? 1 : 0), "quit \(state) read the mount table \(reads) times")
        }
        check(QuitState(rawValue: 9) == nil, "a new raw value is not mistaken for a known one")

        // Hand-over: a clear answer moves on, a wait says why, the rest refuses.
        func next(_ json: String?, exits: Int = 0, own: Bool = true) -> HandOverStep {
            HandOverDecision.next(.decode(json), earlierExits: exits, ownFileRegistered: own)
        }
        check(next(#"{"state":"leaving"}"#) == .waitForNewService, "leaving")
        check(next(#"{"state":"leaving"}"#, exits: 1) == .registerWhenSilent, "the other copy came back once")
        check(next(#"{"state":"leaving"}"#, own: false) == .registerWhenSilent, "a service of the other agent file: the files change places")
        check(next(#"{"state":"replace"}"#, own: false) == .registerAgain, "0.5.2 of the other agent file")
        check(next(#"{"state":"waiting","waiting_for":"volume"}"#, own: false) == .checkVolume, "its volume and files are respected too")
        check(next(#"{"state":"replace"}"#) == .registerAgain, "idle service without the method")
        check(next(#"{"state":"waiting","waiting_for":"volume"}"#) == .checkVolume, "mounted volume")
        for (what, word) in [("uploads", "3 uploads"), ("files", "Close files"), ("cache", "restart the Mac"), ("busy", "start or a stop"), ("unmount", "tries again by itself"), ("check", "check of the volume"), ("later-reason", "finish")] {
            if case .wait(let message) = next(#"{"state":"waiting","waiting_for":"\#(what)","count":3}"#) {
                check(message.contains(word) && message.contains("previous version"), "\(what) names the wait: \(message)")
            } else {
                check(false, "\(what) must wait")
            }
        }
        if case .wait(let message) = next(#"{"state":"waiting","waiting_for":"cache"}"#) {
            check(!message.contains("Close files"), "a volume that is gone has no open files: \(message)")
        }
        for raw in [nil, "", "error: x", "{", #"{"state":"unknown"}"#, #"{"state":"same-build"}"#, #"{"state":"later"}"#] {
            check(next(raw) == .refuse, "unclear answer must not replace anything: \(raw ?? "nil")")
        }

        // A second open copy is not an update.
        check(HandOverDecision.mayBegin(otherBuildAnswers: true, earlierExits: 0, otherCopies: 0), "an update hands over")
        check(!HandOverDecision.mayBegin(otherBuildAnswers: true, earlierExits: 0, otherCopies: 1), "another open copy keeps its volume")
        check(!HandOverDecision.mayBegin(otherBuildAnswers: true, earlierExits: 3, otherCopies: 0), "it ends after three tries")
        check(!HandOverDecision.mayBegin(otherBuildAnswers: false, earlierExits: 0, otherCopies: 0), "no other build, no hand-over")

        // Before the previous version is asked to release its volume.
        check(HandOverDecision.holdsVolume(runningUploads: 0, openIn: nil, unknownFor: 59)?.contains("open files") == true, "unknown open files hold for a minute")
        check(HandOverDecision.holdsVolume(runningUploads: 0, openIn: nil, unknownFor: 60) == nil, "then the ordinary unmount decides")
        check(HandOverDecision.holdsVolume(runningUploads: 1, openIn: nil, unknownFor: 60) != nil, "a running upload still holds")
        check(HandOverDecision.holdsVolume(runningUploads: 0, openIn: []) == nil, "free volume")
        check(HandOverDecision.holdsVolume(runningUploads: nil, openIn: []) != nil, "an unknown queue holds")
        check(HandOverDecision.holdsVolume(runningUploads: 1, openIn: [])?.contains("1 upload.") == true, "a running upload is not cut")
        check(HandOverDecision.holdsVolume(runningUploads: 0, openIn: ["Premiere"])?.contains("Premiere") == true, "an open file is named")

        // A previous version that cannot let its volume go is ended, when that
        // loses nothing.
        for (what, refused) in [("files", true), ("unmount", true), ("check", true), ("volume", false), ("uploads", false), ("busy", false), ("cache", false)] {
            check(HandOverReply(state: "waiting", waitingFor: what).refusedRelease == refused, "\(what) is a refusal: \(refused)")
        }
        check(HandOverReply.decode(#"{"state":"waiting","waiting_for":"unmount","reason":"refused"}"#).reason == "refused", "the reason arrives")
        for (what, reason, inUse) in [("files", "resource busy", true), ("files", nil, false), ("files", "", false), ("unmount", "refused", false)] as [(String, String?, Bool)] {
            check(HandOverReply(state: "waiting", waitingFor: what, reason: reason).macOSSaysInUse == inUse, "macOS says in use: \(what) \(reason ?? "nil")")
        }
        for (seconds, wait, apps, mounted, inUse, took, want) in [
            (60, false, [], true, false, 0, true), (60, false, nil, false, false, 0, true), (600, false, [], nil, false, 2, true),
            (59, false, [], true, false, 0, false), (nil, false, [], true, false, 0, false),
            (60, true, [], true, false, 0, false), (60, true, nil, false, false, 0, false), (60, nil, [], false, false, 0, false),
            (60, false, ["Premiere"], true, false, 0, false), (60, false, nil, true, false, 0, false), (60, false, nil, nil, false, 0, false),
            // macOS knows of a user that the list of apps does not show.
            (600, false, [], true, true, 0, false), (600, false, [], nil, true, 0, false), (60, false, [], false, true, 0, true),
            // What was seen is too old.
            (600, false, [], true, false, 2.1, false), (600, false, nil, false, false, 2.1, false),
        ] as [(Double?, Bool?, [String]?, Bool?, Bool, Double, Bool)] {
            check(HandOverDecision.endsPrevious(refusedFor: seconds, savesWait: wait, openIn: apps, volumeMounted: mounted, macOSSaysInUse: inUse, lookTook: took) == want,
                  "end the previous service: \(String(describing: (seconds, wait, apps, mounted, inUse, took)))")
        }
        check(HandOverDecision.savesHold.contains("safe on this Mac") && HandOverDecision.savesHold.contains("restart the Mac"), "saves that hold it: \(HandOverDecision.savesHold)")

        // A Stop without a service and without a volume is over; anything else
        // that did not complete is not.
        for state in [QuitState.unknown, .stopped, .active, .busy, .noService, .otherBuild] {
            for mounted in [Bool?.none, false, true] {
                check(StoppedDecision.nothingLeft(state: state, volumeMounted: { mounted }) == (state == .noService && mounted == false),
                      "nothing left to stop: \(state) mounted=\(String(describing: mounted))")
            }
        }

        // Every error names one button, or the restart when no button helps.
        func help(_ error: String = "", stops: Int = 0, login: Bool = false, disconnected: Bool = false) -> String {
            StoppedDecision.help(error: error, stopsFailed: stops, loginItems: login, disconnected: disconnected)
        }
        check(help("wrong password") == "Click \"Start JuiceMount\" to try again.", "a failed start starts again")
        check(help(login: true).contains("Open Login Items…") && help(login: true).contains("restart the Mac"), "Login Items is named")
        check(help(stops: 1).contains("by itself") && help(stops: 1).contains("\"Start JuiceMount\""), "one failed stop: the service finishes it, and Start works")
        check(help("Failed to start: the last Stop or Quit is not finished yet. JuiceMount goes on").contains("by itself"), "a start that must wait for the last stop")
        check(help(stops: 2).contains("Restart the Mac") && help(stops: 5, login: true).contains("Restart the Mac"), "no loop between Stop and Start")
        check(help(disconnected: true).contains("tries again by itself"), "a lost connection comes back")
        check(help("Failed to start: previous shutdown is incomplete; retry Stop").contains("Stop everything"), "a retained session is stopped first")

        // A volume that is not mounted always has a text and Mount Now, at every
        // engine level and also while the menu says "Disconnected".
        let cancelled = MountStatus.decode(#"{"problem":{"kind":"password","text":"The volume is not mounted. macOS needs your password once to make its folder."}}"#)
        for (mounted, serving) in [(true, true), (true, false), (false, true), (false, false)] {
            check(MountRowDecision.text(problem: cancelled.problem, volumeMounted: mounted, silent: nil, serving: serving)?.contains("needs your password once") == true,
                  "a cancelled password window has a way on: mounted=\(mounted) serving=\(serving)")
        }
        check(MountRowDecision.text(problem: nil, volumeMounted: false, silent: nil, serving: true) != nil, "a volume that went away can be mounted")
        check(MountRowDecision.text(problem: nil, volumeMounted: true, silent: nil, serving: true) == nil, "a mounted volume has no row")
        check(MountRowDecision.text(problem: nil, volumeMounted: false, silent: nil, serving: false) == nil, "without a service Start is the button")
        check(MountRowDecision.nextStep(cancelled.problem)?.contains("Mount Now") == true, "password: the next step")
        check(MountRowDecision.nextStep(.init(kind: "files", text: "x"))?.contains("Finder") == true, "files: the next step")
        check(MountRowDecision.nextStep(.init(kind: "other", text: "x")) == nil && MountRowDecision.nextStep(nil) == nil, "else the usual advice")
        for (kind, button) in [("password", true), ("files", true), ("other", true), ("ejected", true), ("earlier", false), ("restart", false)] {
            check(MountRowDecision.offersMountNow(.init(kind: kind, text: "x"), volumeMounted: false) == button, "Mount Now for \(kind)")
        }
        check(MountRowDecision.offersMountNow(nil, volumeMounted: false), "Mount Now for a volume that went away")

        // A volume that is there and does not answer: said in plain words, not
        // green, and without a button that cannot help.
        let stale = "stale: stat /Volumes/x: device not configured", helper = "stale mount: recovery requires the JuiceMount unmount helper"
        for (word, silent) in [(stale, true), (helper, true), ("stale mount: macOS has given the volume up; JuiceMount mounts it again", true),
                               ("unresponsive (stat timeout)", true), ("unresponsive (mount table timeout)", true),
                               ("ok", false), ("busy (heavy ingest)", false), ("not mounted", false), ("", false), (nil, false)] as [(String?, Bool)] {
            check(VolumeAnswer.silent(word) == silent, "\(word ?? "nil") is a volume that does not answer: \(silent)")
        }
        let ejected = MountStatus.Problem(kind: "ejected", text: "ejected text")
        for (problem, mounted, silent, headline, detail, ok) in [
            (nil, true, nil, nil, "OK", true), (nil, true, stale, "Volume not answering", "not answering", false),
            (nil, false, nil, "Volume not mounted", "not mounted", false), (nil, false, stale, "Volume not mounted", "not mounted", false),
            (cancelled.problem, true, stale, "Volume not mounted", "not mounted", false), (ejected, false, nil, "Ejected", "ejected", true),
        ] as [(MountStatus.Problem?, Bool, String?, String?, String, Bool)] {
            let what = "\(problem?.kind ?? "-") mounted=\(mounted) silent=\(silent ?? "-")"
            check(MountRowDecision.headline(problem, volumeMounted: mounted, silent: silent) == headline, "the short word: \(what)")
            let line = MountRowDecision.detail(problem, volumeMounted: mounted, silent: silent, serving: true)
            check(line.word == detail && line.ok == ok, "the line Volume: \(what): \(line)")
            check(MountRowDecision.detail(problem, volumeMounted: mounted, silent: silent, serving: false) == ("down", false), "without a service: \(what)")
        }
        let row = MountRowDecision.text(problem: nil, volumeMounted: true, silent: stale, serving: true) ?? ""
        check(row.hasPrefix("The volume does not answer.") && row.contains("by itself") && row.contains("\"Start JuiceMount\""), "what helps: \(row)")
        check(!row.contains("stale") && !row.contains("device not configured"), "plain words: \(row)")
        check(MountRowDecision.text(problem: nil, volumeMounted: true, silent: helper, serving: true)?.contains("Login Items") == true, "the helper is off")
        check(MountRowDecision.text(problem: nil, volumeMounted: true, silent: stale, serving: false) == nil, "an old word says nothing without a service")
        check(MountRowDecision.text(problem: ejected, volumeMounted: false, silent: stale, serving: true) == "ejected text", "the service's own word comes first")
        check(!MountRowDecision.offersMountNow(nil, volumeMounted: true), "Mount Now cannot help a volume that is there")
        check(MountRowDecision.offersMountNow(.init(kind: "stopping", text: "x"), volumeMounted: false), "Mount Now after a stop that did not finish")

        // The background service stands still. It says nothing, so the app must.
        var service = ServiceSilence()
        for look in 1...4 { service.asks(); check(!service.silent, "look \(look) is no reason yet") }
        service.asks()
        check(service.silent, "five looks, ten seconds, without an answer")
        service.asks()
        check(service.silent, "and it stays so")
        service.answers()
        check(!service.silent, "one answer clears it")
        for _ in 1...20 { service.asks(); service.answers() }
        check(!service.silent, "a service that answers every look")
        for (text, answer) in [("error: serving service unavailable or operation outcome unknown: read unix: i/o timeout", false),
                               ("{\"running\":false}", true), ("error: serving service build/protocol differs; existing runtime retained", true)] {
            check(ServiceSilence.isAnswer(text) == answer, "an answer=\(answer): \(text)")
        }
        let quiet = ServiceSilence.word
        check(MountRowDecision.headline(nil, volumeMounted: true, silent: quiet) == "Background service not answering", "the short word for it")
        check(MountRowDecision.detail(nil, volumeMounted: true, silent: quiet, serving: true) == ("not known", false), "the line Volume says so")
        check(MountRowDecision.text(problem: nil, volumeMounted: true, silent: quiet, serving: true)?.contains("background service does not answer") == true, "in plain words")

        // The settings are blamed only when a server refused them.
        for error in ["Failed to start: volume owner already active or unavailable: service control socket occupancy unknown: dial unix /x/o.sock: i/o timeout",
                      "Failed to start: the volume's background process has not answered for 1m0s; it is still starting",
                      "Failed to start: selected owner unavailable; original intent retained, no replacement launch"] {
            check(StartFailure.cause(error).contains("did not answer in time") && !StartFailure.cause(error).contains("credentials"), "a slow start: \(StartFailure.cause(error))")
            check(StartFailure.step(error)?.contains("\"Start JuiceMount\"") == true && StartFailure.step(error)?.contains("safe on this Mac") == true, "what helps: \(error)")
        }
        for error in ["Failed to start: redis: WRONGPASS invalid username-password pair", "Failed to start: api error InvalidAccessKeyId: x", "parse config: x"] {
            check(StartFailure.cause(error).contains("wrong credentials") && StartFailure.step(error) == nil, "refused settings: \(error)")
        }
        check(StartFailure.cause("Failed to start: listen tcp 127.0.0.1:11049: address in use") == "JuiceMount gave this reason: listen tcp 127.0.0.1:11049: address in use", "any other reason is told")

        // A refused environment variable is named, with the command against it.
        let refused = "Failed to start: JuiceMount does not start with these environment variables: JM_A_TEST, JM_B"
        check(StartRefusal.environmentNames(refused) == ["JM_A_TEST", "JM_B"], "the names: \(StartRefusal.environmentNames(refused) ?? [])")
        for other in ["Failed to start: wrong password", "", StartRefusal.environmentPrefix, "JM_A is odd"] {
            check(StartRefusal.environmentNames(other) == nil, "another error: \(other)")
        }
        check(StartRefusal.environmentCause(["JM_A"]).hasPrefix("JM_A is set on this Mac.") && StartRefusal.environmentCause(["JM_A", "JM_B"]).hasPrefix("JM_A, JM_B are set"), "the cause names them")
        check(StartRefusal.environmentStep(["JM_A", "JM_B"]).contains("launchctl unsetenv JM_A\n") && StartRefusal.environmentStep(["JM_A", "JM_B"]).contains("launchctl unsetenv JM_B\n"), "one command for each")
        check(help(refused).contains("launchctl unsetenv JM_A_TEST"), "the menu says it too: \(help(refused))")
        for raw in [nil, "", "{}", "error: x"] { check(MountStatus.decode(raw) == MountStatus(), "no answer is no problem: \(raw ?? "nil")") }

        // Files that moved out of the volume's folder: said once per folder.
        let kept = MountStatus.decode(#"{"kept":[{"folder":"/Users/a/K/1","count":2,"names":["a.mov","b"]},{"folder":"/Users/a/K/2","count":7,"names":["c"]}]}"#).kept
        let first = KeptFilesNotice.next(kept, shown: []), second = KeptFilesNotice.next(kept, shown: ["/Users/a/K/1"])
        check(first?.count == 2 && second?.count == 7, "one folder after the other")
        check(KeptFilesNotice.next(kept, shown: ["/Users/a/K/1", "/Users/a/K/2"]) == nil && KeptFilesNotice.next(nil, shown: []) == nil, "each folder once")
        if let first, let second {
            check(KeptFilesNotice.title(first) == "2 files were saved to this Mac while the volume was away", "title: \(KeptFilesNotice.title(first))")
            check(KeptFilesNotice.text(first).hasPrefix("a.mov, b\n") && KeptFilesNotice.text(first).contains("/Users/a/K/1"), "names and folder")
            check(KeptFilesNotice.text(second).hasPrefix("c and 6 more\n"), "the rest is counted")
            check(KeptFilesNotice.title(.init(folder: "/x", count: 1, names: ["a"])).hasPrefix("1 file was"), "one file")
        }

        if failures > 0 { exit(1) }
        print("PASS: lifecycle decisions")
    }
}
