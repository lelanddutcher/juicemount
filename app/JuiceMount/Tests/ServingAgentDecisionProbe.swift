import ServiceManagement

// Compile with the production Core/ServingAgentDecision.swift:
//   swiftc -parse-as-library app/JuiceMount/Sources/JuiceMount/Core/ServingAgentDecision.swift \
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
        expect(ServingAgentDecision.step(for: .notFound, attemptedRegister: false), .register, "never-registered agent (.notFound)")
        expect(ServingAgentDecision.step(for: .notRegistered, attemptedRegister: false), .register, "unregistered agent")
        expect(ServingAgentDecision.step(for: .enabled, attemptedRegister: false), .ready, "enabled agent")
        if case .fail = ServingAgentDecision.step(for: .notFound, attemptedRegister: true) {} else {
            print("FAIL: .notFound after a registration attempt must fail, not loop"); failures += 1
        }
        if case .fail = ServingAgentDecision.step(for: .notRegistered, attemptedRegister: true) {} else {
            print("FAIL: .notRegistered after a registration attempt must fail, not loop"); failures += 1
        }
        if case .fail = ServingAgentDecision.step(for: .requiresApproval, attemptedRegister: true) {} else {
            print("FAIL: requiresApproval must surface the Login Items instruction"); failures += 1
        }

        // Stale-registration recovery. Only an enabled agent with an
        // unreachable socket may be re-registered, once.
        func expectRecovery(_ got: ServingRecoveryStep, _ want: ServingRecoveryStep, _ what: String) {
            if got != want { print("FAIL: \(what): got \(got), want \(want)"); failures += 1 }
        }
        func isFail(_ step: ServingRecoveryStep) -> Bool { if case .fail = step { return true } else { return false } }
        expectRecovery(ServingAgentDecision.recovery(agentStatus: .enabled, probe: .ready, alreadyReRegistered: false), .ready, "enabled + ready")
        expectRecovery(ServingAgentDecision.recovery(agentStatus: .enabled, probe: .unreachable, alreadyReRegistered: false), .reRegisterOnce, "enabled + unreachable re-registers once")
        // A different build or busy service may own live storage: never unregister.
        for already in [false, true] {
            let step = ServingAgentDecision.recovery(agentStatus: .enabled, probe: .buildMismatchOrBusy, alreadyReRegistered: already)
            expectRecovery(step, .fail(ServingAgentDecision.occupiedMessage), "enabled + build mismatch refuses (already=\(already))")
        }
        if !isFail(ServingAgentDecision.recovery(agentStatus: .enabled, probe: .unreachable, alreadyReRegistered: true)) {
            print("FAIL: second unreachable result must fail, not loop"); failures += 1
        }
        if ServingAgentDecision.unreachableMessage.isEmpty || !ServingAgentDecision.unreachableMessage.contains("Login Items") {
            print("FAIL: final error must be actionable"); failures += 1
        }
        // Non-enabled agents are handled by step(for:); they never self-heal here.
        for status in [SMAppService.Status.notRegistered, .notFound, .requiresApproval] {
            if !isFail(ServingAgentDecision.recovery(agentStatus: status, probe: .unreachable, alreadyReRegistered: false)) {
                print("FAIL: \(status) must not re-register through recovery"); failures += 1
            }
        }
        if ServingServiceProbe(rawStatus: 0) != .unreachable || ServingServiceProbe(rawStatus: 1) != .ready
            || ServingServiceProbe(rawStatus: 2) != .buildMismatchOrBusy || ServingServiceProbe(rawStatus: -7) != .buildMismatchOrBusy {
            print("FAIL: probe raw-value mapping (unknown must be treated as occupied)"); failures += 1
        }
        if failures > 0 { exit(1) }
        print("PASS: serving agent decision")
    }
}
