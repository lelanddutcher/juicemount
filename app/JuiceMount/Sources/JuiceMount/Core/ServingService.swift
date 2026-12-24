import AppKit
import Foundation
import os
import ServiceManagement
import JuiceMountCore

/// The LaunchAgent owns storage independently of the menu bar process. Closing
/// the GUI never unregisters it. A future privileged broker owns kernel mount
/// custody; this per-user service owns the existing NFS/Link/FUSE runtime.
enum ServingService {
    private static let lock = NSLock()
    private static let log = Logger(subsystem: "com.juicemount.app", category: "ServingService")
    private static let plist: String? = {
        let app = Bundle.main.bundleURL
        let readOnly = try? app.resourceValues(forKeys: [.volumeIsReadOnlyKey]).volumeIsReadOnly
        return ServingAgentPlist.choose(appPath: app.standardizedFileURL.path, readOnlyVolume: readOnly ?? false)
    }()
    private static let agent = SMAppService.agent(plistName: plist ?? ServingAgentPlist.standard)
    /// What this copy registered while it lay in another folder, or as an older version.
    private static let otherAgent = SMAppService.agent(
        plistName: plist == ServingAgentPlist.inPlace ? ServingAgentPlist.standard : ServingAgentPlist.inPlace)

    enum Failure: LocalizedError {
        case unavailable(String)
        var errorDescription: String? {
            switch self { case .unavailable(let message): return message }
        }
    }

    // Two askers: the Setup Assistant may ask before this app registers its
    // agent, and Start must not take that older answer for a new one.
    private static let setupStatus = SlowAnswer { ServingService.agent.status }
    private static let startStatus = SlowAnswer { ServingService.agent.status }

    /// Read-only LaunchAgent approval state for the Setup Assistant's
    /// "Background service" row; nil while macOS does not answer. Reading status
    /// never registers anything. Blocks up to `seconds`; call off the main thread.
    static func approvalStatus(within seconds: Double) -> SMAppService.Status? {
        setupStatus.value(within: seconds)
    }

    /// The agent's status for Start. Says so when macOS takes its time; nil when
    /// it gave no answer within about three minutes.
    private static func agentStatus() -> SMAppService.Status? {
        if let status = startStatus.value(within: 3) { return status }
        handOverContext?.show(ServingAgentDecision.checkingStatus)
        defer { handOverContext?.show(nil) }
        return startStatus.value(within: 180)
    }

    /// Result of asking for a force-eject of the busy volume on Quit.
    typealias EjectRequestResult = UnmountHelperDecision.EjectResult

    /// Whether requestEjectNow() can actually force-eject, so the busy-Quit
    /// panel may count down to a force (founder decision, 0.5). True only
    /// when the privileged helper answers a status ping AND the serving
    /// service reports that its eject-now route can reach the helper. Until
    /// the service ships that route the panel keeps telling the truth: no
    /// countdown, "Quit anyway". Blocking (bounded); call off the main thread.
    static func forceEjectAvailable(metricsAddr: String) -> Bool {
        // Isolation normally refuses helper use. A private, validated marker
        // permits only this read-only check of an already registered helper.
        if let scope = AppIsolation.active, !scope.permitsExistingHelperForBusyQuit() {
            return false
        }
        // Reuse a good ping up to 10 s old (the popover refreshes it), else
        // one bounded attempt: the Quit panel waits on this.
        let helper = UnmountHelperService.shared.readiness(
            isolated: false, cacheMaxAge: 10, attempts: 1)
        guard helper == .ready else { return false }
        return UnmountHelperDecision.forceEjectAvailable(
            helper: helper,
            serviceSupportsEjectNow: EjectNowHTTP.capability(metricsAddr: metricsAddr))
    }

    /// Typed seam for the founder-approved busy-Quit force-eject. The GUI
    /// never calls the helper's service channel: only the serving service
    /// (signing identity juicemount-service, the helper's "service" role)
    /// may Retire. This asks the SERVICE, which forwards to the helper's
    /// identity-bound retire (by fsid, never by path) with eject-now. A
    /// service build without the route answers 404, reported as
    /// `.unavailable` with nothing attempted. Blocking: call off the main
    /// thread.
    /// `phase` .start never forces; only .escalate may (after the floor).
    static func requestEjectNow(metricsAddr: String, phase: EjectNowPhase) -> EjectRequestResult {
        EjectNowHTTP.post(metricsAddr: metricsAddr, phase: phase)
    }

    /// Busy Quit abandoned after a POST: DELETE /eject-now withdraws the
    /// ordinary retire that POST started (a force is never withdrawn: 409).
    /// Blocking (bounded); call off the main thread.
    static func withdrawEjectNow(metricsAddr: String) -> UnmountHelperDecision.WithdrawResult {
        EjectNowHTTP.withdraw(metricsAddr: metricsAddr)
    }

    /// Founder Q1: a NEW mount needs the privileged helper approved and
    /// answering. Throws the actionable refusal; RemediationAlert recognises
    /// it and offers "Open Login Items…". Never touches a running mount.
    /// Throws UnmountHelperGateError (its text starts with the gate prefix).
    static func ensureHelperAllowsMount() throws {
        let gate = SlowAnswer { Result {
            try UnmountHelperService.shared.ensureAllowsMount(
                isolated: AppIsolation.active != nil,
                mountActive: NFSServerIsRunning() != 0)
        } }
        if let answer = gate.value(within: 10) { return try answer.get() }
        handOverContext?.show(ServingAgentDecision.checkingStatus)
        defer { handOverContext?.show(nil) }
        guard let answer = gate.value(within: 180) else {
            throw Failure.unavailable(ServingAgentDecision.noAnswerMessage)
        }
        try answer.get()
    }

    /// Called on a background work queue before Start or Link pairing. Readiness
    /// probes are safe to repeat; the actual state-changing call is sent once.
    ///
    /// `forMount` (default true) also applies the helper gate
    /// (ensureHelperAllowsMount) after the service is ready. The Link test
    /// mounts nothing and passes false.
    static func ensureAvailable(forMount: Bool = true) throws {
        try UnmountHelperDecision.runAvailabilitySequence(
            forMount: forMount,
            service: ensureServiceAvailable,
            helper: ensureHelperAllowsMount)
    }

    /// When this app registered the agent; guarded by `lock`.
    nonisolated(unsafe) private static var registeredAt: TimeInterval?

    private static func register(handedOver: Bool = false) throws {
        if otherAgent.status == .enabled {
            guard ServingAgentDecision.mayUnregister(
                probe: ServingServiceProbe(rawStatus: NFSServerServiceStatus()), handedOver: handedOver) else {
                throw Failure.unavailable(ServingAgentDecision.occupiedMessage)
            }
            try? otherAgent.unregister()
        }
        try agent.register()
        registeredAt = ProcessInfo.processInfo.systemUptime
    }

    /// Right before the eject helper is registered, by Setup, by a Start or by
    /// `--prepare-eject-helper`. See ServingAgentDecision.registersBeforeHelper.
    /// A Start that holds the lock registers the agent itself. Blocking.
    static func registerBeforeHelper() {
        guard AppIsolation.active == nil, plist != nil, NFSServerUsesServingService() != 0, lock.try() else { return }
        defer { lock.unlock() }
        guard ServingAgentDecision.registersBeforeHelper(
            agentStatus: agentStatus(), probe: ServingServiceProbe(rawStatus: NFSServerServiceStatus())) else { return }
        do { try register() } catch {
            log.warning("register before the helper failed: \(error.localizedDescription, privacy: .public)")
        }
    }

    private static func ensureServiceAvailable() throws {
        lock.lock()
        defer { lock.unlock() }
        guard NFSServerUsesServingService() != 0 else {
            throw Failure.unavailable("This app is missing its background-service control bridge.")
        }
        if AppIsolation.active != nil {
            // Acceptance service is started with the private HOME by its
            // harness. Registering the ordinary LaunchAgent would target the
            // production socket and production HOME.
            let deadline = ProcessInfo.processInfo.systemUptime + 5
            repeat {
                if NFSServerServiceReady() != 0 { return }
                Thread.sleep(forTimeInterval: 0.05)
            } while ProcessInfo.processInfo.systemUptime < deadline
            throw Failure.unavailable("The isolated background service is unavailable; Start was not sent.")
        }
        // A service that answers needs nothing from macOS.
        if ServingServiceProbe(rawStatus: NFSServerServiceStatus()) == .ready { return }
        guard plist != nil else { throw Failure.unavailable(ServingAgentPlist.wrongPlaceMessage) }
        defer { handOverContext?.show(nil) }
        var attemptedRegister = false
        var registerError: Error?
        decide: while true {
            guard let status = agentStatus() else {
                throw Failure.unavailable(ServingAgentDecision.noAnswerMessage)
            }
            switch ServingAgentDecision.step(for: status, attemptedRegister: attemptedRegister,
                                             probe: ServingServiceProbe(rawStatus: NFSServerServiceStatus())) {
            case .ready:
                break decide
            case .register:
                attemptedRegister = true
                handOverContext?.show(ServingAgentDecision.checkingStatus)
                // A simultaneous registration may have succeeded; the next
                // pass inspects the actual status instead of retrying blindly.
                do { try register() } catch { registerError = error }
                handOverContext?.show(nil)
            case .fail(let message):
                if let registerError {
                    throw Failure.unavailable("\(message) (\(registerError.localizedDescription))")
                }
                throw Failure.unavailable(message)
            }
        }
        // SMAppService can report .enabled for an orphaned BTM entry or an
        // unloaded launchd job, also right after a first registration. If
        // nothing answers control.sock, register again (ServingAgentDecision
        // .recovery). If another build answers, this is the first launch after an
        // update: finish the hand-over. A busy service of this build keeps its
        // registration: a mount may be live behind it.
        var probe = pollServiceStatus(seconds: ServingAgentDecision.firstWait(
            sinceRegistration: registeredAt.map { ProcessInfo.processInfo.systemUptime - $0 }))
        var curesUsed = 0
        var earlierExits = 0
        while true {
            let status = probe == .unreachable ? agentStatus() : .enabled
            switch ServingAgentDecision.recovery(agentStatus: status, probe: probe, curesUsed: curesUsed) {
            case .ready:
                return
            case .registerAgain:
                curesUsed += 1
                // Re-check right before the destructive step.
                let latest = ServingServiceProbe(rawStatus: NFSServerServiceStatus())
                guard ServingAgentDecision.mayUnregister(probe: latest, handedOver: false) else {
                    probe = latest
                    continue
                }
                handOverContext?.show(ServingAgentDecision.registeringAgainStatus)
                guard registerAgain(handedOver: false) else {
                    throw Failure.unavailable(ServingAgentDecision.unreachableMessage)
                }
                probe = pollServiceStatus(seconds: ServingAgentDecision.startTime)
                NFSBridge.appLog("the background service did not start; after a new registration: \(probe)")
            case .fail(let message):
                guard HandOverDecision.mayBegin(
                    otherBuildAnswers: probe == .buildMismatchOrBusy, earlierExits: earlierExits,
                    otherCopies: otherCopies()),
                    finishHandOver(earlierExits: earlierExits) else {
                    throw Failure.unavailable(message)
                }
                earlierExits += 1
                curesUsed = 0
                // launchd waits up to 10 s before it starts a job again.
                probe = pollServiceStatus(seconds: 20)
            }
        }
    }

    /// Where the previous version's volume and upload queue are found, and who
    /// shows what a Start waits for. Set once by ServerController.
    struct HandOverContext: Sendable {
        let mountPoint: String
        let metricsAddr: String
        let show: @Sendable (String?) -> Void
    }
    nonisolated(unsafe) static var handOverContext: HandOverContext?

    /// Other running copies of this app. The copy that an updater replaced may
    /// take a few seconds to go away.
    private static func otherCopies() -> Int {
        guard let id = Bundle.main.bundleIdentifier else { return 0 }
        let deadline = ProcessInfo.processInfo.systemUptime + 10
        while true {
            let others = NSRunningApplication.runningApplications(withBundleIdentifier: id)
                .filter { $0.processIdentifier != getpid() && !$0.isTerminated }.count
            if others == 0 || ProcessInfo.processInfo.systemUptime > deadline { return others }
            Thread.sleep(forTimeInterval: 0.5)
        }
    }

    /// After an update the previous build's service may still run. Get it to
    /// release its volume and end, and wait as long as an upload or an open
    /// file needs. True when a new service is due; false when nothing is known.
    private static func finishHandOver(earlierExits: Int) -> Bool {
        let context = handOverContext
        defer { context?.show(nil) }
        var stopVolume = false
        var unclear = 0
        var filesUnknownSince: TimeInterval?
        var refusedSince: TimeInterval?
        var macOSSaysInUse = false
        var savesHold = false
        var lastReason = ""
        let status = agentStatus()
        let ownFileRegistered = status != .notRegistered && status != .notFound
        while true {
            let reply = NFSBridge.handOver(stopVolume: stopVolume)
            stopVolume = false
            log.info("hand-over: \(reply.state, privacy: .public) \(reply.waitingFor ?? "", privacy: .public)")
            if reply.refusedRelease {
                refusedSince = refusedSince ?? ProcessInfo.processInfo.systemUptime
                let reason = "\(reply.waitingFor ?? "") \(reply.reason ?? "")"
                if reason != lastReason { NFSBridge.appLog("the previous version kept its volume: \(reason)") }
                lastReason = reason
                macOSSaysInUse = reply.macOSSaysInUse
            }
            switch HandOverDecision.next(reply, earlierExits: earlierExits, ownFileRegistered: ownFileRegistered) {
            case .waitForNewService:
                return true
            case .registerAgain:
                return registerAgain(handedOver: true)
            case .registerWhenSilent:
                // It ends right after its answer. When macOS has already started
                // another service, that one is asked or used instead.
                let deadline = ProcessInfo.processInfo.systemUptime + 2
                while ServingServiceProbe(rawStatus: NFSServerServiceStatus()) != .unreachable {
                    if ProcessInfo.processInfo.systemUptime > deadline { return true }
                    Thread.sleep(forTimeInterval: 0.02)
                }
                return registerAgain(handedOver: false)
            case .checkVolume:
                guard let context else { return false }
                func ends(_ look: HandOverLook) -> Bool {
                    let now = ProcessInfo.processInfo.systemUptime
                    return HandOverDecision.endsPrevious(
                        refusedFor: refusedSince.map { now - $0 }, savesWait: look.spool?.savesWait, openIn: look.apps,
                        volumeMounted: look.mounted, macOSSaysInUse: macOSSaysInUse, lookTook: now - look.began)
                }
                var look = lookAtVolume(context)
                if ends(look) {
                    context.show(HandOverDecision.endingPrevious)
                    // Once more, and then nothing in between.
                    look = lookAtVolume(context)
                    if ends(look) { return registerAgain(handedOver: true, look: look) }
                }
                let apps = look.apps
                let now = ProcessInfo.processInfo.systemUptime
                savesHold = refusedSince.map { now - $0 >= 60 } == true && look.spool?.savesWait == true
                filesUnknownSince = apps == nil ? filesUnknownSince ?? now : nil
                if let reason = HandOverDecision.holdsVolume(
                    runningUploads: look.spool.map { Int($0.inProgress) }, openIn: apps, unknownFor: now - (filesUnknownSince ?? now)) {
                    context.show(reason)
                    Thread.sleep(forTimeInterval: 3)
                } else {
                    stopVolume = true
                }
            case .wait(let reason):
                context?.show(savesHold && reply.refusedRelease ? HandOverDecision.savesHold : reason)
                Thread.sleep(forTimeInterval: 3)
            case .refuse:
                // One lost answer is not a decision; three are.
                unclear += 1
                if reply.state == "same-build" || unclear >= 3 { return false }
                Thread.sleep(forTimeInterval: 1)
            }
        }
    }

    /// What must hold before the previous service is ended. The saves are read
    /// last: an app that has no file open any more can still have left one.
    private struct HandOverLook {
        let began: TimeInterval
        let apps: [String]?
        let mounted: Bool?
        let spool: NFSBridge.SpoolStatus?
        let savesReadAt: TimeInterval
    }

    private static func lookAtVolume(_ context: HandOverContext) -> HandOverLook {
        let began = ProcessInfo.processInfo.systemUptime
        let apps = openApps(on: context.mountPoint)
        let mounted = MountTable.isMounted(context.mountPoint, within: 2)
        let savesReadAt = ProcessInfo.processInfo.systemUptime
        let spool = NFSBridge.spoolStatus(metricsAddr: context.metricsAddr)
        return HandOverLook(began: began, apps: apps, mounted: mounted, spool: spool, savesReadAt: savesReadAt)
    }

    /// The apps with a file or folder open on the volume; nil when unknown.
    private static func openApps(on mountPoint: String) -> [String]? {
        let done = DispatchSemaphore(value: 0)
        nonisolated(unsafe) var apps: [String]?
        Task.detached {
            if let census = await VolumeHolders.census(path: mountPoint) {
                apps = census.fileApps + census.folderApps
            }
            done.signal()
        }
        done.wait()
        return apps
    }

    /// Unregister ends the idle previous service; register starts this build's.
    /// macOS can refuse to register for a moment after an unregister. `look`: what
    /// was seen of a service that is ended while it still has its volume.
    private static func registerAgain(handedOver: Bool, look: HandOverLook? = nil) -> Bool {
        let asked = ProcessInfo.processInfo.systemUptime
        do { try agent.unregister() } catch {
            log.warning("unregister failed (continuing to register): \(error.localizedDescription, privacy: .public)")
        }
        // Before the log: it is this call that ends a service of the other file.
        if handedOver, otherAgent.status == .enabled { try? otherAgent.unregister() }
        if let look {
            let done = ProcessInfo.processInfo.systemUptime
            let silent = ServingServiceProbe(rawStatus: NFSServerServiceStatus()) == .unreachable
            func ms(_ from: TimeInterval, _ to: TimeInterval) -> Int { Int((to - from) * 1000) }
            NFSBridge.appLog("ended the previous version's service: it could not release its volume, no file was open and no save waited. "
                + "macOS was asked \(ms(look.began, asked)) ms after the look at the open files began and \(ms(look.savesReadAt, asked)) ms after the question about the saves; "
                + "it returned after \(ms(asked, done)) ms, and the service \(silent ? "no longer answers" : "still answers")")
        }
        for _ in 0..<5 {
            do { try register(handedOver: handedOver); return true } catch {
                log.warning("register failed: \(error.localizedDescription, privacy: .public)")
                if agentStatus() == .enabled { return true }
                Thread.sleep(forTimeInterval: 1)
            }
        }
        return false
    }

    /// Polls the read-only status until the service is ready or the budget
    /// ends; returns the last observation. Sends nothing but "ready".
    private static func pollServiceStatus(seconds: Double) -> ServingServiceProbe {
        let deadline = ProcessInfo.processInfo.systemUptime + seconds
        var probe = ServingServiceProbe(rawStatus: NFSServerServiceStatus())
        while probe != .ready && ProcessInfo.processInfo.systemUptime < deadline {
            Thread.sleep(forTimeInterval: 0.05)
            probe = ServingServiceProbe(rawStatus: NFSServerServiceStatus())
        }
        return probe
    }
}
