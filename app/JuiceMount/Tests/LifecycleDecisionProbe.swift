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
        func next(_ json: String?, exits: Int = 0) -> HandOverStep {
            HandOverDecision.next(.decode(json), earlierExits: exits)
        }
        check(next(#"{"state":"leaving"}"#) == .waitForNewService, "leaving")
        check(next(#"{"state":"leaving"}"#, exits: 1) == .registerAgain, "the other copy came back once")
        check(next(#"{"state":"replace"}"#) == .registerAgain, "idle service without the method")
        check(next(#"{"state":"waiting","waiting_for":"volume"}"#) == .checkVolume, "mounted volume")
        for (what, word) in [("uploads", "3 uploads"), ("files", "Close files"), ("cache", "restart the Mac"), ("busy", "start or a stop"), ("later-reason", "finish")] {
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
        check(help(stops: 1).contains("\"Stop everything\" again"), "one failed stop: again")
        check(help(stops: 2).contains("Restart the Mac") && help(stops: 5, login: true).contains("Restart the Mac"), "no loop between Stop and Start")
        check(help(disconnected: true).contains("tries again by itself"), "a lost connection comes back")
        check(help("Failed to start: previous shutdown is incomplete; retry Stop").contains("Stop everything"), "a retained session is stopped first")

        if failures > 0 { exit(1) }
        print("PASS: lifecycle decisions")
    }
}
