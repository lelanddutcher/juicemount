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
        let quit: [(QuitState, Bool, QuitStep)] = [
            (.stopped, false, .disconnect), (.stopped, true, .disconnect),
            (.busy, false, .disconnect), (.busy, true, .disconnect),
            (.noService, false, .quitNow), (.noService, true, .askAboutUploads),
            (.otherBuild, false, .quitNow), (.otherBuild, true, .quitNow),
            (.active, false, .askAboutUploads), (.active, true, .askAboutUploads),
            (.unknown, false, .askAboutUploads), (.unknown, true, .askAboutUploads),
        ]
        for (state, mounted, want) in quit {
            let got = QuitDecision.next(state: state, volumeMounted: mounted)
            check(got == want, "quit \(state) mounted=\(mounted): got \(got), want \(want)")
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
        for (what, word) in [("uploads", "3 uploads"), ("files", "Close files"), ("busy", "start or a stop"), ("later-reason", "finish")] {
            if case .wait(let message) = next(#"{"state":"waiting","waiting_for":"\#(what)","count":3}"#) {
                check(message.contains(word) && message.contains("previous version"), "\(what) names the wait: \(message)")
            } else {
                check(false, "\(what) must wait")
            }
        }
        for raw in [nil, "", "error: x", "{", #"{"state":"unknown"}"#, #"{"state":"same-build"}"#, #"{"state":"later"}"#] {
            check(next(raw) == .refuse, "unclear answer must not replace anything: \(raw ?? "nil")")
        }

        // Before the previous version is asked to release its volume.
        check(HandOverDecision.holdsVolume(runningUploads: 0, openIn: []) == nil, "free volume")
        check(HandOverDecision.holdsVolume(runningUploads: nil, openIn: []) != nil, "an unknown queue holds")
        check(HandOverDecision.holdsVolume(runningUploads: 1, openIn: [])?.contains("1 upload.") == true, "a running upload is not cut")
        check(HandOverDecision.holdsVolume(runningUploads: 0, openIn: ["Premiere"])?.contains("Premiere") == true, "an open file is named")

        if failures > 0 { exit(1) }
        print("PASS: lifecycle decisions")
    }
}
