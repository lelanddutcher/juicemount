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
    /// Unregister then register once more, then poll once more.
    case reRegisterOnce
    case fail(String)
}

enum ServingAgentDecision {
    static let occupiedMessage = "The background service belongs to another app build or is busy. Existing storage has been retained; Start was not sent. Quit any other JuiceMount copy, or toggle JuiceMount off and on in System Settings → General → Login Items & Extensions."
    static let unreachableMessage = "The background service is unavailable: macOS reports it enabled, but it did not start even after re-registering. Toggle JuiceMount off and on in System Settings → General → Login Items & Extensions, or reinstall the app. Start was not sent."

    /// Decision after a readiness poll ended. Self-heal (unregister + register)
    /// is allowed only for an enabled-but-dead registration (stale BTM entry
    /// or unloaded launchd job), exactly once per call, and NEVER while
    /// anything answers control.sock: that could be a live mount.
    static func recovery(agentStatus: SMAppService.Status, probe: ServingServiceProbe, alreadyReRegistered: Bool) -> ServingRecoveryStep {
        switch probe {
        case .ready:
            return .ready
        case .buildMismatchOrBusy:
            return .fail(occupiedMessage)
        case .unreachable:
            if agentStatus == .enabled && !alreadyReRegistered { return .reRegisterOnce }
            return .fail(unreachableMessage)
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
            return .fail("Allow JuiceMount in System Settings → General → Login Items & Extensions to start its background service.")
        @unknown default:
            return .fail("The JuiceMount background service has an unknown approval state.")
        }
    }
}
