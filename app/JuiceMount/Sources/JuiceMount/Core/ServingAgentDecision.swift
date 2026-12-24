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
    /// Unregister, register, then wait for an answer.
    case registerAgain
    case fail(String)
}

/// Which of the bundled LaunchAgent files this copy of the app registers. Both
/// have the same label, so launchd never runs two services.
enum ServingAgentPlist {
    /// Names the program by its absolute path in /Applications. That also starts
    /// where macOS stored the registration without its app.
    static let standard = "com.juicemount.serving.plist"
    /// Names it relative to the app, for a copy in another folder: the absolute
    /// path would start another copy, or nothing.
    static let inPlace = "com.juicemount.serving-in-place.plist"

    static let home = "/Applications/JuiceMount.app"

    /// nil: a service must not be registered from there, because the program is
    /// gone soon. macOS runs a downloaded app from a temporary copy, and a disk
    /// image is ejected.
    static func choose(appPath: String, readOnlyVolume: Bool) -> String? {
        if appPath == home { return standard }
        return readOnlyVolume || appPath.contains("/AppTranslocation/") ? nil : inPlace
    }

    static let wrongPlacePrefix = "JuiceMount cannot start from a disk image or a temporary copy."
    static let wrongPlaceMessage = wrongPlacePrefix + " Move JuiceMount to the Applications folder, open it there, then click Start. Nothing was changed."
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

    /// Seconds a new registration gets. launchd can refuse the first start
    /// (exit 78) and tries again 10 s later; then macOS checks the new program.
    /// Registering again within that time ends the start that would have worked.
    static let startTime = 25.0

    /// Seconds to wait for the service before the cure.
    static func firstWait(sinceRegistration seconds: Double?) -> Double {
        max(5, startTime - (seconds ?? startTime))
    }

    /// macOS stores JuiceMount's background items for the helper (all users) and
    /// for the agent (this user). When the helper comes first on a new Mac, the
    /// agent's record can miss its app, and launchd refuses it (exit 78) until a
    /// restart. So the agent is registered first. Never while anything answers.
    static func registersBeforeHelper(agentStatus: SMAppService.Status?, probe: ServingServiceProbe) -> Bool {
        probe == .unreachable && (agentStatus == .notRegistered || agentStatus == .notFound)
    }

    /// macOS kills a running service when its agent file is unregistered, whoever
    /// registered it. So neither file is unregistered while anything answers: the
    /// hand-over runs, and the two files change places at its end. `handedOver`:
    /// the previous service has released its volume, or it was proven that ending
    /// it loses nothing (HandOverDecision.endsPrevious).
    static func mayUnregister(probe: ServingServiceProbe, handedOver: Bool) -> Bool {
        probe == .unreachable || handedOver
    }

    /// Decision after a readiness poll ended. Self-heal (unregister + register)
    /// is allowed only for an enabled-but-dead registration, also one that this
    /// call made itself, and NEVER while anything answers control.sock: that
    /// could be a live mount. One time within one Start: more do not help, and
    /// this one does not heal a first start on a new Mac (registersBeforeHelper).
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
            case .enabled where curesUsed == 0:
                return .registerAgain
            default: return .fail(unreachableMessage)
            }
        }
    }

    /// macOS reports an agent that has never been registered as `.notFound`,
    /// not only `.notRegistered`. Treating `.notFound` as a missing bundle
    /// meant the first launch of every installed build refused to start and
    /// told the user to reinstall. Both states get exactly one registration
    /// attempt; only a status that survives that attempt is a failure.
    ///
    /// Not registered, but something answers: that service was registered with the
    /// other file, by a copy in another folder or by an older version. It counts
    /// as registered, so the hand-over decides about it.
    static func step(for status: SMAppService.Status, attemptedRegister: Bool, probe: ServingServiceProbe) -> ServingAgentStep {
        switch status {
        case .enabled:
            return .ready
        case .notRegistered where probe != .unreachable, .notFound where probe != .unreachable:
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
