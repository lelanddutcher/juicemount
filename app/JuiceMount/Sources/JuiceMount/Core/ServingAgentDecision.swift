import ServiceManagement

/// What ensureAvailable does next for a given LaunchAgent status. Pure, so the
/// decision is checked by Tests/ServingAgentDecisionProbe.swift without
/// touching launchd.
enum ServingAgentStep: Equatable {
    case register
    case ready
    case fail(String)
}

/// What NFSServerServiceStatus() reports about control.sock (same raw values).
/// Only `.unreachable` proves nothing owns the socket.
enum ServingServiceProbe: Int, Equatable {
    case unreachable = 0
    case ready = 1
    /// Another build answers, the service is busy, or the answer is unknown.
    /// Existing storage may be live behind it.
    case buildMismatchOrBusy = 2

    init(rawStatus: Int32) { self = ServingServiceProbe(rawValue: Int(rawStatus)) ?? .buildMismatchOrBusy }
}

/// What ensureServiceAvailable does after a readiness poll times out.
enum ServingRecoveryStep: Equatable {
    case ready
    /// Unregister, wait `pause` seconds, register, then wait up to `wait`
    /// seconds for an answer.
    case registerAgain(pause: Double, wait: Double)
    case fail(String)
}

enum ServingAgentDecision {
    static let occupiedMessage = "The background service belongs to another app build or is busy. Existing storage has been retained; Start was not sent. Quit any other JuiceMount copy, or toggle JuiceMount off and on in System Settings → General → Login Items & Extensions."
    /// RemediationAlert offers the Login Items page for a text that starts so.
    static let loginItemsPrefix = "macOS did not start JuiceMount's background service."
    static let unreachableMessage = loginItemsPrefix + " Open System Settings → General → Login Items & Extensions and switch JuiceMount off and on. Or restart the Mac. Then click Start. Nothing was changed."
    static let approvalMessage = "Allow JuiceMount in System Settings → General → Login Items & Extensions to start its background service. Then click Start."
    static let noAnswerMessage = "macOS is still checking JuiceMount and has not answered. Wait a minute, then click Start. If this repeats, restart the Mac."

    /// Shown while the app waits.
    static let checkingStatus = "macOS is checking the app. This can take a few minutes."
    static let registeringAgainStatus = "macOS did not start the background service. Registering it again…"

    static func offersLoginItems(_ text: String) -> Bool {
        text.hasPrefix(loginItemsPrefix) || text.hasPrefix(approvalMessage)
    }

    /// Seconds to wait for the service before the first cure.
    static let firstWait = 5.0

    /// What helps when macOS reports the agent as enabled, but nothing starts.
    /// On a Mac that never had JuiceMount, macOS can store the agent without its
    /// app; launchd then refuses it (exit 78) until it is registered again. The
    /// second try gives macOS time between the two calls.
    static let cures: [(pause: Double, wait: Double)] = [(0, 10), (2, 15)]

    /// Decision after a readiness poll ended. Self-heal (unregister + register)
    /// is allowed only for an enabled-but-dead registration, also one that this
    /// call made itself, and NEVER while anything answers control.sock: that
    /// could be a live mount. `curesUsed` counts within one Start.
    static func recovery(agentStatus: SMAppService.Status?, probe: ServingServiceProbe, curesUsed: Int) -> ServingRecoveryStep {
        switch probe {
        case .ready:
            return .ready
        case .buildMismatchOrBusy:
            return .fail(occupiedMessage)
        case .unreachable:
            switch agentStatus {
            case .none: return .fail(noAnswerMessage)
            case .requiresApproval: return .fail(approvalMessage)
            case .enabled where curesUsed < cures.count:
                return .registerAgain(pause: cures[curesUsed].pause, wait: cures[curesUsed].wait)
            default: return .fail(unreachableMessage)
            }
        }
    }

    /// macOS reports an agent that has never been registered as `.notFound`,
    /// not only `.notRegistered`. Treating `.notFound` as a missing bundle
    /// meant the first launch of every installed build refused to start and
    /// told the user to reinstall. Both states get exactly one registration
    /// attempt; only a status that survives that attempt is a failure.
    static func step(for status: SMAppService.Status, attemptedRegister: Bool) -> ServingAgentStep {
        switch status {
        case .enabled:
            return .ready
        case .notRegistered, .notFound:
            if !attemptedRegister { return .register }
            return .fail(status == .notFound
                ? "macOS could not find the JuiceMount background service in this app bundle. Reinstall the complete app bundle."
                : "The JuiceMount background service could not be registered.")
        case .requiresApproval:
            return .fail(approvalMessage)
        @unknown default:
            return .fail("The JuiceMount background service has an unknown approval state.")
        }
    }
}
