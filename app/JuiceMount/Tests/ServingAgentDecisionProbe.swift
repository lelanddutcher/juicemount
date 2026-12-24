import Foundation
import ServiceManagement

// Compile with the production Core/ServingAgentDecision.swift and Core/SlowAnswer.swift:
//   swiftc -parse-as-library app/JuiceMount/Sources/JuiceMount/Core/{ServingAgentDecision,SlowAnswer}.swift \
//     app/JuiceMount/Tests/ServingAgentDecisionProbe.swift -o <scratch>/probe && <scratch>/probe
@main
struct ServingAgentDecisionProbe {
    static func main() {
        var failures = 0
        func expect(_ got: ServingAgentStep, _ want: ServingAgentStep, _ what: String) {
            if got != want { print("FAIL: \(what): got \(got), want \(want)"); failures += 1 }
        }
        // First launch of an installed build: macOS reports .notFound before
        // the agent was ever registered. It must register, not refuse.
        expect(ServingAgentDecision.step(for: .notFound, attemptedRegister: false, probe: .unreachable), .register, "never-registered agent (.notFound)")
        expect(ServingAgentDecision.step(for: .notRegistered, attemptedRegister: false, probe: .unreachable), .register, "unregistered agent")
        expect(ServingAgentDecision.step(for: .enabled, attemptedRegister: false, probe: .unreachable), .ready, "enabled agent")
        if case .fail = ServingAgentDecision.step(for: .notFound, attemptedRegister: true, probe: .unreachable) {} else {
            print("FAIL: .notFound after a registration attempt must fail, not loop"); failures += 1
        }
        if case .fail = ServingAgentDecision.step(for: .notRegistered, attemptedRegister: true, probe: .unreachable) {} else {
            print("FAIL: .notRegistered after a registration attempt must fail, not loop"); failures += 1
        }
        if case .fail = ServingAgentDecision.step(for: .requiresApproval, attemptedRegister: true, probe: .unreachable) {} else {
            print("FAIL: requiresApproval must surface the Login Items instruction"); failures += 1
        }

        // An agent file is unregistered only when that ends no service that may
        // hold a volume: macOS kills it. `own` is the state of this copy's file.
        // When something answers, nothing is registered or unregistered here; the
        // hand-over begins (or the service is this build's and is used).
        let occupied = ServingServiceProbe.buildMismatchOrBusy
        for (what, own, answers, want) in [
            ("0.5.2 in ~/Applications, replaced in place", .notRegistered, occupied, .ready),
            ("the same, macOS never saw the new file", .notFound, occupied, .ready),
            ("0.5.2 in /Applications, replaced in place", .enabled, occupied, .ready),
            ("a second copy of another build, the first serves", .notRegistered, occupied, .ready),
            ("the app moved to /Applications, its service runs", .notRegistered, .ready, .ready),
            ("the app moved and was updated, its service runs", .notFound, occupied, .ready),
            ("nothing answers", .notRegistered, .unreachable, .register),
            ("the app moved, its service is gone", .notFound, .unreachable, .register),
        ] as [(String, SMAppService.Status, ServingServiceProbe, ServingAgentStep)] {
            expect(ServingAgentDecision.step(for: own, attemptedRegister: false, probe: answers), want, what)
            if answers != .unreachable {
                expect(ServingAgentDecision.step(for: own, attemptedRegister: true, probe: answers), .ready, what + ", it came up meanwhile")
            }
            // Its end is allowed when nothing answers, or after the hand-over.
            if ServingAgentDecision.mayUnregister(probe: answers, handedOver: false) != (answers == .unreachable) {
                print("FAIL: \(what): an agent file is unregistered while something answers"); failures += 1
            }
            if !ServingAgentDecision.mayUnregister(probe: answers, handedOver: true) {
                print("FAIL: \(what): the files must change places after the hand-over"); failures += 1
            }
        }

        // Recovery. Only an enabled agent with an unreachable socket may be
        // registered again, also after this app's own first registration.
        func expectRecovery(_ got: ServingRecoveryStep, _ want: ServingRecoveryStep, _ what: String) {
            if got != want { print("FAIL: \(what): got \(got), want \(want)"); failures += 1 }
        }
        func isFail(_ step: ServingRecoveryStep) -> Bool { if case .fail = step { return true } else { return false } }
        typealias D = ServingAgentDecision
        expectRecovery(D.recovery(agentStatus: .enabled, probe: .ready, curesUsed: 0), .ready, "enabled + ready")
        // Enabled, but nothing runs: register again once, then a text that names
        // what helps.
        expectRecovery(D.recovery(agentStatus: .enabled, probe: .unreachable, curesUsed: 0), .registerAgain, "enabled + unreachable")
        expectRecovery(D.recovery(agentStatus: .enabled, probe: .unreachable, curesUsed: 1), .fail(D.unreachableMessage), "no cure left")
        // A new registration keeps launchd's 10 s and the check of the program.
        for (since, wait) in [(nil, 5.0), (0, 25), (10, 15), (22, 5), (600, 5)] as [(Double?, Double)] {
            if D.firstWait(sinceRegistration: since) != wait { print("FAIL: first wait \(String(describing: since)) s after a registration"); failures += 1 }
        }
        // The agent goes before the helper, but only a new one, and never while
        // anything answers.
        for status in [nil, .notRegistered, .enabled, .requiresApproval, .notFound] as [SMAppService.Status?] {
            for probe in [ServingServiceProbe.unreachable, .ready, .buildMismatchOrBusy] {
                let want = probe == .unreachable && (status == .notRegistered || status == .notFound)
                if D.registersBeforeHelper(agentStatus: status, probe: probe) != want {
                    print("FAIL: before the helper: \(String(describing: status)) \(probe)"); failures += 1
                }
            }
        }
        // A different build or busy service may own live storage: never unregister.
        for used in 0...1 {
            expectRecovery(D.recovery(agentStatus: .enabled, probe: .buildMismatchOrBusy, curesUsed: used),
                           .fail(D.occupiedMessage), "enabled + build mismatch refuses (used=\(used))")
        }
        for (text, offers) in [(D.unreachableMessage, true), (D.approvalMessage, true), (D.occupiedMessage, false), (D.noAnswerMessage, false)] {
            if D.offersLoginItems(text) != offers { print("FAIL: Login Items button for: \(text)"); failures += 1 }
            if !text.contains("Start") { print("FAIL: no way on is named: \(text)"); failures += 1 }
        }
        if !D.unreachableMessage.contains("restart the Mac") { print("FAIL: the restart is not named"); failures += 1 }
        // Any other state never registers again here.
        expectRecovery(D.recovery(agentStatus: nil, probe: .unreachable, curesUsed: 0), .fail(D.noAnswerMessage), "macOS does not answer")
        expectRecovery(D.recovery(agentStatus: .requiresApproval, probe: .unreachable, curesUsed: 0), .fail(D.approvalMessage), "waiting for approval")
        for status in [SMAppService.Status.notRegistered, .notFound] {
            if !isFail(D.recovery(agentStatus: status, probe: .unreachable, curesUsed: 0)) {
                print("FAIL: \(status) must not re-register through recovery"); failures += 1
            }
        }

        // The place of the app decides which file is registered, or that none is.
        typealias P = ServingAgentPlist
        for (path, readOnly, want) in [
            ("/Applications/JuiceMount.app", false, P.standard),
            ("/Users/a/Applications/JuiceMount.app", false, P.inPlace), ("/Volumes/Disk/JuiceMount.app", false, P.inPlace),
            ("/Applications/Tools/JuiceMount.app", false, P.inPlace), ("/Volumes/JuiceMount/JuiceMount.app", true, nil),
            ("/private/var/folders/x/T/AppTranslocation/y/d/JuiceMount.app", false, nil),
        ] as [(String, Bool, String?)] {
            if P.choose(appPath: path, readOnlyVolume: readOnly) != want { print("FAIL: registration for \(path)"); failures += 1 }
        }
        if !P.wrongPlaceMessage.contains("Applications") { print("FAIL: the way out of a disk image is not named"); failures += 1 }
        // The two files differ in the program only: same label, so one service.
        func keys(_ name: String) -> NSMutableDictionary {
            let data = FileManager.default.contents(atPath: "scripts/" + name) ?? Data()
            return NSMutableDictionary(dictionary: (try? PropertyListSerialization.propertyList(from: data, format: nil) as? [String: Any]) ?? [:])
        }
        let standard = keys(P.standard), inPlace = keys(P.inPlace)
        let relative = "Contents/MacOS/juicemount-service"
        if standard["Program"] as? String != "\(P.home)/\(relative)" || standard["BundleProgram"] != nil { print("FAIL: \(P.standard) needs the absolute program"); failures += 1 }
        if inPlace["BundleProgram"] as? String != relative || inPlace["Program"] != nil { print("FAIL: \(P.inPlace) needs the relative program"); failures += 1 }
        standard.removeObject(forKey: "Program"); inPlace.removeObject(forKey: "BundleProgram")
        if standard["Label"] as? String != "com.juicemount.serving" || !standard.isEqual(to: inPlace as! [AnyHashable: Any]) { print("FAIL: the two files differ in more than the program"); failures += 1 }

        // A slow question: the limit holds, a second caller joins the first
        // question, and the next question is a new one.
        let gate = DispatchSemaphore(value: 0)
        let asked = Counter()
        let slow = SlowAnswer { () -> Int in let n = asked.next(); gate.wait(); return n }
        let began = Date()
        if slow.value(within: 0.1) != nil || Date().timeIntervalSince(began) > 5 { print("FAIL: the time limit does not hold"); failures += 1 }
        // The answer comes after the second caller has joined.
        DispatchQueue.global().asyncAfter(deadline: .now() + 0.5) { gate.signal() }
        if slow.value(within: 5) != 1 { print("FAIL: a second caller must get the open question's answer"); failures += 1 }
        gate.signal()
        if slow.value(within: 5) != 2 { print("FAIL: a later question must be asked anew"); failures += 1 }

        if ServingServiceProbe(rawStatus: 0) != .unreachable || ServingServiceProbe(rawStatus: 1) != .ready
            || ServingServiceProbe(rawStatus: 2) != .buildMismatchOrBusy || ServingServiceProbe(rawStatus: -7) != .buildMismatchOrBusy {
            print("FAIL: probe raw-value mapping (unknown must be treated as occupied)"); failures += 1
        }
        if failures > 0 { exit(1) }
        print("PASS: serving agent decision")
    }
}

final class Counter: @unchecked Sendable {
    private let lock = NSLock()
    private var n = 0
    func next() -> Int { lock.lock(); defer { lock.unlock() }; n += 1; return n }
}
