import SwiftUI

/// The popover shown when the user clicks the menu bar icon.
/// Layout matches the design from the roadmap, with native macOS aesthetics.
struct MenuPopoverView: View {

    @Bindable var server: ServerController
    let onSearch: () -> Void
    let onPreviousVersions: () -> Void
    let onPreferences: () -> Void
    let onSetupAssistant: () -> Void
    let onCheckForUpdates: () -> Void
    let onQuit: () -> Void

    /// Computed mirror of `server.cacheStatus` — kept under the original
    /// name so the rest of this view's bindings stay untouched. The
    /// underlying cgo call now runs on ServerController's dedicated status
    /// queue (see `ServerController.refreshCacheStatus`), never on MainActor.
    private var cacheStatus: NFSBridge.CacheStatus { server.cacheStatus }
    @State private var cacheTimer: Timer?
    /// Local source of truth for the offline switch. Deliberately NOT a
    /// derived binding over cacheStatus.offline_mode — see offlineToggle.
    @State private var offlineSwitch = false
    @State private var diskFreeGB: Double = 0
    @State private var diskImportantGB: Double = 0
    @State private var diskTotalGB: Double = 0
    @State private var reclaimBusy = false
    @State private var cacheClearBusy = false
    // Pin-progress rate readout (QA-1 perception fix). Tracks
    // CachedBytes between cache-status refresh ticks so we can show
    // "downloading at X MB/s" instead of a flat counter that looks
    // stuck during a multi-GB pin. Reset whenever PendingFiles drops
    // to zero so a stale rate doesn't linger.
    @State private var prevCachedBytes: Int64 = 0
    @State private var prevCachedAt: Date = .distantPast
    @State private var pinRateMBps: Double = 0
    @State private var showStopEverythingConfirm = false
    /// True while a /spool-recover action (LB-5) is round-tripping.
    @State private var spoolRecoverInFlight = false
    /// True while a "Why is it slow?" /diagnose run (INSTANT-NAV #14) is
    /// round-tripping — the action row shows "Diagnosing…" and disables.
    @State private var diagnoseBusy = false
    // Self-test dashboard (B.2). Health is fetched from /health on the
    // same 2s tick as cache-status. Each component is "ok" or a reason
    // string ("ping failed: …"); render as colored dots, full reason
    // visible in tooltip + click-to-copy diagnostic.
    @State private var healthRedis: String = ""
    @State private var healthMinIO: String = ""
    @State private var healthFUSE: String = ""
    @State private var healthNFS: String = ""
    @State private var healthFetchedAt: Date = .distantPast
    // Throughput (B.2): rolling MB/s computed from /metrics bytes_read
    // delta between cache-status polls. Distinct from pinRateMBps,
    // which is pin-specific.
    @State private var prevBytesRead: Int64 = 0
    @State private var prevBytesReadAt: Date = .distantPast
    @State private var readRateMBps: Double = 0
    @State private var lastMetricsFetchedAt: Date = .distantPast
    // Background-operation activity (4.10): polled from /activity on the same
    // 2s tick. nil until the first fetch lands; the row hides when not busy.
    @State private var activity: NFSBridge.Activity?
    // Warm-up phase card (INSTANT-NAV): polled from GET /warmup while the
    // popover is visible, at ~4s cadence — piggybacked on the existing 2s
    // tick with a timestamp guard, no second timer. nil (endpoint
    // unreachable / undecodable) or phase "steady" hides the card; the
    // popover itself is never blocked on the fetch (background queue).
    @State private var warmup: NFSBridge.WarmupStatus?
    @State private var lastWarmupFetchAt: Date = .distantPast
    /// What the last button for failed saves did.
    @State private var spoolRecoverMessage: String?
    // Project leases (H-8B): which projects this Mac is editing, and which
    // are being edited by another Mac (changes wait here until it is free).
    // Polled from GET /project-leases on the same 2s tick; an unreachable or
    // absent endpoint leaves the list empty and the section hidden.
    @State private var projectLeases: [ProjectLeaseItem] = []
    @State private var leaseReleaseInFlight: String?
    // H-3 L3: privileged eject helper status (read-only; never registers).
    // Refreshed on open and every ~10 s on the 2 s tick, single-flight.
    @State private var helperReadiness: UnmountHelperReadiness?
    @State private var helperFetchedAt: Date = .distantPast
    @State private var helperFetchInFlight = false
    @State private var helperSetUpInFlight = false
    // LIFE-8: measured natural height of the scrollable middle content so the
    // popover hugs short content while capping tall content (e.g. 200 pending
    // uploads) to fit cleanly on a 13" screen with Start/Stop always pinned.
    @State private var middleContentHeight: CGFloat = 0

    private var isStopped: Bool {
        server.glanceState == .idle
    }

    private var scrollAreaHeight: CGFloat {
        let visibleHeight = Double(NSScreen.main?.visibleFrame.height ?? 760)
        return CGFloat(PopoverLayoutPolicy.clampedScrollHeight(
            measuredContentHeight: Double(middleContentHeight),
            visibleScreenHeight: visibleHeight
        ))
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 0) {
            warmupCard
            if let locationIssue = AppBundleMover.currentIssue {
                appLocationBanner(locationIssue)
                Divider()
            }
            if let update = server.availableUpdate {
                updateNoticeBanner(update)
                Divider()
            }
            header
            Divider()
            ScrollView(.vertical, showsIndicators: true) {
                VStack(alignment: .leading, spacing: 0) {
                    volumeSection
                    activitySection
                    Divider()
                    healthSection
                    if let row = helperReadiness.map(UnmountHelperDecision.row(for:)), row.visible, row.tone != .ok {
                        Divider()
                        helperStatusSection(row)
                    }
                    Divider()
                    cacheSection
                    if !projectLeases.isEmpty {
                        Divider()
                        projectLeaseSection
                    }
                    if let sp = server.spoolStatus, sp.enabled {
                        Divider()
                        pendingUploadsSection
                    }
                    Divider()
                    secondaryActionsSection
                }
                .frame(maxWidth: .infinity, alignment: .leading)
                .onGeometryChange(for: CGFloat.self) { proxy in
                    ceil(proxy.size.height)
                } action: { newHeight in
                    if abs(newHeight - middleContentHeight) >= 1 {
                        middleContentHeight = newHeight
                    }
                }
            }
            .frame(height: scrollAreaHeight)
            Divider()
            primaryActionsFooter
        }
        .frame(width: 340)
        .padding(.vertical, 8)
        .background(.ultraThinMaterial)
        .onAppear {
            refreshCacheStatus()
            refreshDiskSpace()
            cacheTimer = Timer.scheduledTimer(withTimeInterval: 2.0, repeats: true) { _ in
                Task { @MainActor in
                    refreshCacheStatus()
                    refreshDiskSpace()
                }
            }
        }
        .onDisappear {
            cacheTimer?.invalidate()
            cacheTimer = nil
        }
    }

    private func refreshCacheStatus() {
        // Dispatches the cgo call to ServerController's dedicated status
        // queue (single-flight, never queued behind mutations) and hops
        // back to MainActor to publish. The view rerenders via the
        // @Bindable server reference.
        server.refreshCacheStatus()
        if isStopped {
            healthFetchedAt = .distantPast
            warmup = nil
            if !projectLeases.isEmpty { projectLeases = [] }
            refreshHelperStatus()
            return
        }
        updatePinRate()
        refreshSelfTest()
        refreshWarmup()
        refreshProjectLeases()
        refreshHelperStatus()
    }

    // MARK: - E-25 location banner & E-21 update banner

    private func appLocationBanner(_ issue: AppLocationGuard.Issue) -> some View {
        HStack(alignment: .firstTextBaseline, spacing: 8) {
            Image(systemName: "exclamationmark.triangle.fill")
                .foregroundStyle(Self.glanceAmber)
                .frame(width: 16)
            VStack(alignment: .leading, spacing: 3) {
                Text(issue.headline)
                    .font(.caption.weight(.semibold))
                Text(issue.shortExplanation)
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
                Button(issue.canOfferAutomaticMove
                       ? (issue.copiesInsteadOfMoves ? "Copy to Applications…" : "Move to Applications…")
                       : "Open Applications Folder") {
                    AppBundleMover.guideOrMoveToApplications()
                }
                .controlSize(.small)
            }
            Spacer()
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 6)
        .background(Self.glanceAmber.opacity(0.10))
    }

    private func updateNoticeBanner(_ update: UpdateNotice) -> some View {
        HStack(alignment: .center, spacing: 8) {
            Image(systemName: "arrow.down.circle.fill")
                .foregroundStyle(Self.glanceBlue)
                .frame(width: 16)
            VStack(alignment: .leading, spacing: 2) {
                Text("JuiceMount \(update.version) is available")
                    .font(.caption.weight(.semibold))
                HStack(spacing: 8) {
                    Button("Update…") { onCheckForUpdates() }
                        .controlSize(.small)
                    Button("Release notes") { NSWorkspace.shared.open(update.releaseURL) }
                        .buttonStyle(.link)
                        .font(.caption2)
                }
            }
            Spacer()
            Button {
                server.dismissUpdateNotice()
            } label: {
                Image(systemName: "xmark")
                    .font(.caption2)
                    .foregroundStyle(.secondary)
            }
            .buttonStyle(.plain)
            .help("Dismiss update notice")
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 6)
        .background(Self.glanceBlue.opacity(0.10))
    }

    // MARK: - Eject helper (H-3 L3)

    private func refreshHelperStatus(force: Bool = false) {
        guard !helperFetchInFlight else { return }
        guard force || Date().timeIntervalSince(helperFetchedAt) >= 10 else { return }
        helperFetchInFlight = true
        DispatchQueue.global(qos: .utility).async {
            let r = UnmountHelperService.shared.readiness(isolated: AppIsolation.active != nil)
            DispatchQueue.main.async {
                helperReadiness = r
                helperFetchedAt = Date()
                helperFetchInFlight = false
            }
        }
    }

    /// Shown only when the helper needs the user. A running volume is never
    /// affected; the helper gates only the next Start.
    private func helperStatusSection(_ row: UnmountHelperRow) -> some View {
        HStack(alignment: .firstTextBaseline, spacing: 8) {
            Image(systemName: row.tone == .failed ? "xmark.circle.fill" : "exclamationmark.triangle.fill")
                .foregroundStyle(row.tone == .failed ? Color.red : Self.glanceAmber)
                .frame(width: 16)
            VStack(alignment: .leading, spacing: 3) {
                Text(row.title)
                    .font(.caption.weight(.semibold))
                Text(row.detail)
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
                switch row.action {
                case .setUp:
                    Button(helperSetUpInFlight ? "Setting Up…" : "Set Up Helper…") { setUpHelper() }
                        .controlSize(.small)
                        .disabled(helperSetUpInFlight)
                case .openLoginItems:
                    Button("Open Login Items…") { UnmountHelperService.openLoginItems() }
                        .controlSize(.small)
                case .none:
                    EmptyView()
                }
            }
            Spacer()
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 6)
    }

    private func setUpHelper() {
        helperSetUpInFlight = true
        DispatchQueue.global(qos: .userInitiated).async {
            let r = UnmountHelperService.shared.prepare(
                isolated: AppIsolation.active != nil,
                mountActive: NFSBridge.isRunning)
            DispatchQueue.main.async {
                helperReadiness = r
                helperFetchedAt = Date()
                helperSetUpInFlight = false
                if r == .requiresApproval || r == .notRegistered {
                    UnmountHelperService.openLoginItems()
                }
            }
        }
    }

    // MARK: - Project leases (H-8B)

    /// One project from GET /project-leases (nfs/project_lease.go).
    fileprivate struct ProjectLeaseItem: Decodable, Equatable, Identifiable {
        var project: String
        var name: String
        /// held | waiting | other | idle
        var state: String
        var holder_host: String?
        var pending_rows: Int
        var waiting_rows: Int
        var release_requested: Bool
        var id: String { project }
    }

    private struct ProjectLeaseStatusBody: Decodable {
        var enabled: Bool
        var supported: Bool
        var projects: [ProjectLeaseItem]?
    }

    /// Fire-and-forget poll; never blocks MainActor. A failed fetch empties
    /// the list so a stale "being edited" line never outlives the core.
    private func refreshProjectLeases() {
        let metricsAddr = server.preferences.metricsAddr
        DispatchQueue.global(qos: .utility).async {
            var items: [ProjectLeaseItem] = []
            if let url = URL(string: "http://\(metricsAddr)/project-leases"),
               let data = try? Data(contentsOf: url),
               let body = try? JSONDecoder().decode(ProjectLeaseStatusBody.self, from: data),
               body.enabled, body.supported {
                items = (body.projects ?? []).filter { $0.state != "idle" }
            }
            DispatchQueue.main.async {
                if projectLeases != items { projectLeases = items }
            }
        }
    }

    /// "Done editing <project>": ask the core to release the lease. With
    /// changes still uploading, the core defers the release until they land.
    private func releaseProjectLease(_ project: String) {
        let metricsAddr = server.preferences.metricsAddr
        leaseReleaseInFlight = project
        DispatchQueue.global(qos: .userInitiated).async {
            var comps = URLComponents()
            comps.scheme = "http"
            let parts = metricsAddr.split(separator: ":", maxSplits: 1)
            comps.host = parts.first.map(String.init) ?? "127.0.0.1"
            comps.port = parts.count > 1 ? Int(parts[1]) : nil
            comps.path = "/project-leases/release"
            comps.queryItems = [URLQueryItem(name: "project", value: project)]
            if let url = comps.url {
                var req = URLRequest(url: url)
                req.httpMethod = "POST"
                req.setValue("1", forHTTPHeaderField: "X-JM-Control")
                req.timeoutInterval = 10
                let sem = DispatchSemaphore(value: 0)
                URLSession.shared.dataTask(with: req) { _, _, error in
                    if let error {
                        NFSBridge.appLog("project-leases release \(project) failed: \(error)")
                    }
                    sem.signal()
                }.resume()
                sem.wait()
            }
            DispatchQueue.main.async {
                leaseReleaseInFlight = nil
                refreshProjectLeases()
            }
        }
    }

    @ViewBuilder
    private var projectLeaseSection: some View {
        VStack(alignment: .leading, spacing: 6) {
            HStack {
                Image(systemName: "person.2")
                    .foregroundStyle(.secondary)
                Text("Projects")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                Spacer()
            }
            ForEach(projectLeases) { item in
                projectLeaseRow(item)
            }
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 8)
    }

    @ViewBuilder
    private func projectLeaseRow(_ item: ProjectLeaseItem) -> some View {
        switch item.state {
        case "waiting", "other":
            VStack(alignment: .leading, spacing: 2) {
                HStack(spacing: 6) {
                    Image(systemName: "lock.fill")
                        .foregroundStyle(.orange)
                    Text(Self.beingEditedText(item))
                        .font(.caption)
                        .lineLimit(2)
                }
                if item.waiting_rows > 0 {
                    Text("\(item.waiting_rows) change\(item.waiting_rows == 1 ? "" : "s") will upload when it is free")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }
            }
            .help("Your changes are safe on this Mac. They upload when the other Mac finishes editing.")
        default: // held
            HStack(spacing: 6) {
                Image(systemName: "pencil.circle.fill")
                    .foregroundStyle(.green)
                Text(item.release_requested
                     ? "Releasing \(item.name) after uploads finish"
                     : "Editing \(item.name)")
                    .font(.caption)
                    .lineLimit(1)
                Spacer()
                if !item.release_requested {
                    Button("Done editing \(item.name)") { releaseProjectLease(item.project) }
                        .buttonStyle(.borderless)
                        .font(.caption2)
                        .disabled(leaseReleaseInFlight != nil)
                        .help("Let other Macs edit \(item.name). Changes still uploading finish first.")
                }
            }
        }
    }

    /// "<Project> is being edited by <host>" (H-8B menu-bar string).
    fileprivate static func beingEditedText(_ item: ProjectLeaseItem) -> String {
        let host = (item.holder_host?.isEmpty == false) ? item.holder_host! : "another Mac"
        return "\(item.name) is being edited by \(host)"
    }

    /// Warm-up card poll. Rides the popover's 2s tick but self-throttles to
    /// ~4s (the card is coarse startup progress; hammering /warmup buys
    /// nothing). Fire-and-forget on a background queue — the blocking HTTP
    /// helper must never run on MainActor. A nil result (endpoint
    /// unreachable) HIDES the card by design: an unreachable control plane
    /// already has louder surfaces, and a stale "Warming up" card over a
    /// dead core would be a lie.
    private func refreshWarmup() {
        guard Date().timeIntervalSince(lastWarmupFetchAt) >= 3.5 else { return }
        lastWarmupFetchAt = Date()
        let metricsAddr = server.preferences.metricsAddr
        DispatchQueue.global(qos: .utility).async {
            let w = NFSBridge.warmupStatus(metricsAddr: metricsAddr)
            DispatchQueue.main.async {
                // Animate only the transitions that move layout (card
                // appears/disappears, phase title swaps) so the popover
                // doesn't flicker on a phase flip; steady-state progress
                // updates publish plainly and the ProgressView tracks them.
                if isWarmupCardVisible(warmup) != isWarmupCardVisible(w)
                    || warmup?.phase != w?.phase {
                    withAnimation(.easeInOut(duration: 0.25)) { warmup = w }
                } else {
                    warmup = w
                }
            }
        }
    }

    /// Card visibility rule: a decoded snapshot in any non-steady phase.
    /// Empty phase (older core / malformed body) counts as hidden — never
    /// show an unlabeled progress card.
    private func isWarmupCardVisible(_ w: NFSBridge.WarmupStatus?) -> Bool {
        guard let w else { return false }
        return !w.phase.isEmpty && !w.isSteady
    }

    /// B.2: pulls /health + /metrics on the same 2s cadence the
    /// popover already uses for cache-status. Fire-and-forget; the
    /// @State updates trigger view re-render via SwiftUI's normal
    /// path. URLSession runs on its own queue so we don't block the
    /// main thread or the cgo workQueue. Failures leave the previous
    /// values intact rather than wiping to empty — same pattern the
    /// juicemount-watch observer uses.
    private func refreshSelfTest() {
        // S-2: capture the configured control-plane address on MainActor
        // BEFORE hopping to the global queue (preferences is MainActor-
        // isolated state).
        let metricsAddr = server.preferences.metricsAddr
        DispatchQueue.global(qos: .utility).async {
            // /health — 4 components
            if let url = URL(string: "http://\(metricsAddr)/health"),
               let data = try? Data(contentsOf: url),
               let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
               let comps = obj["components"] as? [String: String] {
                let r = comps["redis"] ?? ""
                let m = comps["minio"] ?? ""
                let f = comps["fuse"] ?? ""
                let n = comps["nfs"] ?? ""
                DispatchQueue.main.async {
                    healthRedis = r
                    healthMinIO = m
                    healthFUSE = f
                    healthNFS = n
                    healthFetchedAt = Date()
                }
            }
            // /metrics — bytes_read delta → MB/s
            if let url = URL(string: "http://\(metricsAddr)/metrics"),
               let data = try? Data(contentsOf: url),
               let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
               let br = (obj["bytes_read"] as? Int64) ?? (obj["bytes_read"] as? Double).map({ Int64($0) }) {
                let now = Date()
                DispatchQueue.main.async {
                    if prevBytesReadAt != .distantPast {
                        let elapsed = now.timeIntervalSince(prevBytesReadAt)
                        if elapsed > 0.1 {
                            let delta = max(0, br - prevBytesRead)
                            readRateMBps = Double(delta) / elapsed / 1_048_576
                        }
                    }
                    prevBytesRead = br
                    prevBytesReadAt = now
                    lastMetricsFetchedAt = now
                }
            }
            // /activity — background-op surface (4.10). Leaves the prior value
            // intact on a failed fetch (same fire-and-forget discipline).
            if let act = NFSBridge.activity(metricsAddr: metricsAddr) {
                DispatchQueue.main.async { activity = act }
            }
        }
    }

    /// Maps a component's health-string ("ok" or a reason) to a dot
    /// color. Anything starting with "ok" is green; explicit known
    /// errors get red; anything else (e.g. "starting", "unknown") is
    /// yellow.
    private func healthDotColor(_ s: String) -> Color {
        let trimmed = s.trimmingCharacters(in: .whitespaces).lowercased()
        if trimmed.isEmpty { return .gray }
        if trimmed.hasPrefix("ok") { return .green }
        if trimmed.contains("failed") || trimmed.contains("error")
            || trimmed.contains("no route") || trimmed.contains("refused")
            || trimmed.contains("not mounted") {
            return .red
        }
        return .yellow
    }

    /// Builds a single plain-text diagnostic snippet for the click-to-
    /// copy action. One line per component plus the read rate so a
    /// user filing an issue can paste it without screenshotting.
    private func selfTestDiagnostic() -> String {
        let ts = ISO8601DateFormatter().string(from: healthFetchedAt)
        return """
        JuiceMount self-test @ \(ts)
          redis : \(healthRedis.isEmpty ? "(unknown)" : healthRedis)
          minio : \(healthMinIO.isEmpty ? "(unknown)" : healthMinIO)
          fuse  : \(healthFUSE.isEmpty ? "(unknown)" : healthFUSE)
          nfs   : \(healthNFS.isEmpty ? "(unknown)" : healthNFS)
          read  : \(String(format: "%.1f", readRateMBps)) MB/s (rolling)
        """
    }

    /// Computes a rolling MB/s rate from successive CachedBytes
    /// samples. Drops the rate to 0 when nothing is pending (no work
    /// in flight) so we don't display a misleading "downloading"
    /// number after a pin completes.
    ///
    /// Sampling happens at the cache-status refresh cadence (2s) —
    /// faster polling would just produce noisier numbers. The user-
    /// facing problem (popover looks stuck at 0 KB during a pin)
    /// is solved by SHOWING the rate, not by sampling more often.
    private func updatePinRate() {
        let now = Date()
        let cur = cacheStatus.aggregate.CachedBytes
        let pending = cacheStatus.aggregate.PendingFiles

        // If nothing pending and nothing changing, surface a clean
        // zero so the row hides the rate readout.
        if pending == 0 {
            pinRateMBps = 0
            prevCachedBytes = cur
            prevCachedAt = now
            return
        }

        // First sample after a pin starts: seed and wait for the
        // next tick before computing a delta.
        if prevCachedAt == .distantPast || cur < prevCachedBytes {
            prevCachedBytes = cur
            prevCachedAt = now
            return
        }

        let elapsed = now.timeIntervalSince(prevCachedAt)
        guard elapsed > 0.1 else { return }  // avoid divide-by-tiny

        let deltaBytes = max(0, cur - prevCachedBytes)
        let rateBps = Double(deltaBytes) / elapsed
        pinRateMBps = rateBps / 1_048_576  // 1 MiB

        prevCachedBytes = cur
        prevCachedAt = now
    }

    /// Reads the system's view of disk space — both `volumeAvailableCapacityKey`
    /// (what statfs sees) and `volumeAvailableCapacityForImportantUsageKey`
    /// (what the system would free for an important request, including
    /// purgeable Time Machine snapshots and system caches). The gap between
    /// these is what the "Reclaim" button can recover.
    private func refreshDiskSpace() {
        let url = URL(fileURLWithPath: "/")
        let keys: Set<URLResourceKey> = [
            .volumeAvailableCapacityKey,
            .volumeAvailableCapacityForImportantUsageKey,
            .volumeTotalCapacityKey,
        ]
        guard let v = try? url.resourceValues(forKeys: keys) else { return }
        let toGB: (Int?) -> Double = { ($0.map { Double($0) / 1e9 }) ?? 0 }
        diskFreeGB = toGB(v.volumeAvailableCapacity)
        diskTotalGB = toGB(v.volumeTotalCapacity)
        diskImportantGB = (v.volumeAvailableCapacityForImportantUsage.map {
            Double($0) / 1e9
        }) ?? diskFreeGB
    }

    /// "Cache disk: 38 GB free · 283 GB reclaimable" with a Reclaim button.
    /// Plus an inline pressure banner when JuiceFS is about to stop caching
    /// or has already stopped — the actual operational thresholds, not a
    /// vague "pinned > free" signal.
    private var diskSpaceRow: some View {
        let purgeable = max(0, diskImportantGB - diskFreeGB)

        // Use the backend's ACTUAL mount-time eviction floor. The old 1% mirror
        // became false when the Go policy raised or adaptively reduced the
        // floor to keep cache eviction ahead of the write spool.
        let freeRatio = diskTotalGB > 0 ? diskFreeGB / diskTotalGB : 1.0
        let freeBytes = max(0, diskFreeGB * 1e9)
        let floorBytes = Double(cacheStatus.capacity.cache_free_floor_bytes)
        let hasEffectiveFloor = floorBytes > 0
        let cacheHeadroomBytes = hasEffectiveFloor ? freeBytes - floorBytes : 0
        let cacheOff = hasEffectiveFloor ? cacheHeadroomBytes <= 0 : freeRatio < 0.01
        let cacheCutoffSoon = !cacheOff && (hasEffectiveFloor
            ? cacheHeadroomBytes < 2e9
            : freeRatio < 0.03)
        // R-1: the backend's capacity verdict is the accurate signal. It
        // compares the pinned set against what the cache can sustainably hold
        // (free disk + space the cache already occupies − the 10 GiB floor) —
        // NOT against total disk, which counts the OS and unrelated files as if
        // they were available. The old `pinnedGB > diskTotalGB` UI check only
        // fired when the pinned set exceeded the WHOLE disk, so the common
        // "180 GB pinned, 139 GB free" case silently churned with no banner.
        let overCapacity = cacheStatus.capacity.over_capacity
        let shortfallGB = Double(cacheStatus.capacity.shortfall_bytes) / 1e9

        return VStack(alignment: .leading, spacing: 4) {
            HStack(spacing: 6) {
                Image(systemName: "internaldrive")
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                Text("\(String(format: "%.0f", diskFreeGB)) GB free")
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                if purgeable >= 5 {
                    Text("· \(String(format: "%.0f", purgeable)) GB reclaimable")
                        .font(.caption2)
                        .foregroundStyle(.orange)
                    Spacer()
                    Button {
                        triggerReclaim()
                    } label: {
                        if reclaimBusy {
                            ProgressView().controlSize(.small)
                        } else {
                            Text("Reclaim").font(.caption2)
                        }
                    }
                    .controlSize(.mini)
                    .disabled(reclaimBusy)
                    .help("Thin Time Machine local snapshots and other purgeable space so JuiceFS can use it for cache.")
                    cacheClearButton
                } else {
                    Spacer()
                    cacheClearButton
                }
            }

            // Banner only for actionable, real pressure. Three specific
            // states; nothing else generates noise.
            if cacheOff {
                pressureBanner(
                    color: .red,
                    text: hasEffectiveFloor
                        ? String(format: "Cache paused at the %.1f GB safety floor — reads use the network until you free space (try Reclaim).", floorBytes / 1e9)
                        : "Disk under 1% free — JuiceFS has stopped caching. Reads fall back to network until you free space (try Reclaim)."
                )
            } else if cacheCutoffSoon {
                pressureBanner(
                    color: .orange,
                    text: hasEffectiveFloor
                        ? String(format: "Cache has %.1f GB before its safety floor — reclaim space or unpin large folders to keep SSD-speed reads available.", max(0, cacheHeadroomBytes) / 1e9)
                        : "Disk under 3% free — JuiceFS will stop caching at 1% free. Reclaim or unpin large folders to keep caching alive."
                )
            } else if overCapacity {
                pressureBanner(
                    color: .red,
                    text: String(format:
                        "Pinned set is %.0f GB too big for this disk — those files can't all stay cached offline. Free up space or unpin a folder.",
                        max(1, shortfallGB))
                )
            }
        }
    }

    private func pressureBanner(color: Color, text: String) -> some View {
        HStack(alignment: .firstTextBaseline, spacing: 4) {
            Image(systemName: "exclamationmark.triangle.fill")
                .font(.caption2)
                .foregroundStyle(color)
            Text(text)
                .font(.caption2)
                .foregroundStyle(color)
                .fixedSize(horizontal: false, vertical: true)
        }
        .padding(.vertical, 2)
    }

    /// Calls /verify-pins on the local control plane. Fire-and-forget; the
    /// server returns immediately after enqueueing. Progress is observable
    /// via the live cache stats in the popover (pending counter rising,
    /// then ticking down as workers complete each file).
    private func triggerVerifyPins() {
        let metricsAddr = server.preferences.metricsAddr
        DispatchQueue.global(qos: .userInitiated).async {
            guard let url = URL(string: "http://\(metricsAddr)/verify-pins") else { return }
            var req = URLRequest(url: url)
            req.httpMethod = "POST"
            req.setValue("1", forHTTPHeaderField: "X-JM-Control")
            URLSession.shared.dataTask(with: req) { data, _, err in
                if let err = err {
                    NSLog("[JuiceMount] verify-pins failed: %@",
                          err.localizedDescription)
                    return
                }
                guard let data = data,
                      let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any]
                else { return }
                let n = obj["reenqueued"] as? Int ?? 0
                let total = obj["total_pinned"] as? Int ?? 0
                NSLog("[JuiceMount] verify-pins: re-enqueued %d / %d files", n, total)
                DispatchQueue.main.async { refreshCacheStatus() }
            }.resume()
        }
    }

    /// INSTANT-NAV #14 "Why is it slow?": runs the six-probe /diagnose
    /// self-check off the main thread and presents the verdict in the
    /// RemediationAlert style (status glyph + title per check; detail +
    /// concrete fix for anything non-ok). The endpoint is time-bounded
    /// server-side (~5 s worst case, checks run concurrently) so the
    /// button can't hang the popover; while in flight the row shows
    /// "Diagnosing…" and disables.
    private func runDiagnose() {
        diagnoseBusy = true
        let metricsAddr = server.preferences.metricsAddr
        DispatchQueue.global(qos: .userInitiated).async {
            let report = NFSBridge.diagnose(metricsAddr: metricsAddr)
            DispatchQueue.main.async {
                diagnoseBusy = false
                if let report {
                    presentDiagnosis(report)
                } else {
                    // The control plane itself didn't answer — that IS a
                    // diagnosis: the app core is stopped or not responding.
                    // Reuse the standard remediation surface for it.
                    presentRemediation(
                        .generic(action: "Diagnose"),
                        rawError: "no response from http://\(metricsAddr)/diagnose — the app core is stopped or not responding",
                        extraContext: "server state: \(server.state)"
                    )
                }
            }
        }
    }

    private func triggerReclaim() {
        reclaimBusy = true
        let metricsAddr = server.preferences.metricsAddr
        DispatchQueue.global(qos: .userInitiated).async {
            guard let url = URL(string: "http://\(metricsAddr)/reclaim") else {
                DispatchQueue.main.async { reclaimBusy = false }
                return
            }
            var req = URLRequest(url: url)
            req.httpMethod = "POST"
            req.setValue("1", forHTTPHeaderField: "X-JM-Control")
            let sem = DispatchSemaphore(value: 0)
            var freedGB: Double = 0
            var snapshots: Int = 0
            var source: String = "Time Machine local snapshots"
            var errMsg: String?
            URLSession.shared.dataTask(with: req) { data, _, err in
                defer { sem.signal() }
                if let err = err { errMsg = err.localizedDescription; return }
                guard let data = data,
                      let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any]
                else { return }
                if let f = obj["freed_gb"] as? Double { freedGB = f }
                if let n = obj["snapshots_thinned"] as? Int { snapshots = n }
                if let s = obj["source"] as? String, !s.isEmpty { source = s }
                if let e = obj["error"] as? String { errMsg = e }
            }.resume()
            sem.wait()
            DispatchQueue.main.async {
                reclaimBusy = false
                refreshDiskSpace()
                if let errMsg = errMsg {
                    presentRemediation(.reclaimFailed, rawError: errMsg)
                } else if freedGB < 0.1 {
                    // Informational, not an error — keep the lighter
                    // showAlert for this case so we don't surface a
                    // "Copy diagnostic" button on a no-op outcome.
                    showAlert(title: "Nothing to reclaim",
                              message: "Reclaim only thins \(source). macOS may report purgeable space elsewhere (iCloud Drive, system caches) that's managed automatically under disk pressure — those aren't safe to clean from here.")
                } else {
                    // Report WHAT was reclaimed, not just how much. The user
                    // should know we touched Time Machine snapshots and
                    // nothing else (no app caches, no system files).
                    let detail = snapshots > 0
                        ? "Thinned \(snapshots) \(source.lowercased()), freed \(String(format: "%.1f", freedGB)) GB."
                        : "Freed \(String(format: "%.1f", freedGB)) GB from \(source.lowercased())."
                    NSLog("[JuiceMount] Reclaim: %@", detail)
                    showAlert(title: "Reclaimed \(String(format: "%.1f", freedGB)) GB",
                              message: detail + "\n\nReclaim only touches Time Machine snapshots; app caches and other purgeable space are managed by macOS automatically.")
                }
            }
        }
    }

    /// Calls /cache-clear on the local control plane with
    /// keep-pinned=true so pinned content immediately starts
    /// re-downloading rather than evicting along with everything else.
    /// Fire-and-forget on the prefetcher side; user sees progress in
    /// the cache stats row tick down to zero then back up.
    private func triggerClearCache() {
        cacheClearBusy = true
        let metricsAddr = server.preferences.metricsAddr
        DispatchQueue.global(qos: .userInitiated).async {
            guard let url = URL(string: "http://\(metricsAddr)/cache-clear?keep-pinned=true") else {
                DispatchQueue.main.async { cacheClearBusy = false }
                return
            }
            var req = URLRequest(url: url)
            req.httpMethod = "POST"
            req.setValue("1", forHTTPHeaderField: "X-JM-Control")
            let sem = DispatchSemaphore(value: 0)
            var freedGB: Double = 0
            var filesRemoved: Int = 0
            var errMsg: String?
            URLSession.shared.dataTask(with: req) { data, _, err in
                defer { sem.signal() }
                if let err = err { errMsg = err.localizedDescription; return }
                guard let data = data,
                      let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any]
                else { return }
                if let f = obj["bytes_freed_gb"] as? Double { freedGB = f }
                if let n = obj["files_removed"] as? Int { filesRemoved = n }
                if let e = obj["error"] as? String { errMsg = e }
            }.resume()
            sem.wait()
            DispatchQueue.main.async {
                cacheClearBusy = false
                refreshDiskSpace()
                refreshCacheStatus()
                if let errMsg = errMsg {
                    presentRemediation(.clearCacheFailed, rawError: errMsg)
                } else {
                    NSLog("[JuiceMount] Cleared %d chunks, freed %.1f GB; pinned content re-queueing",
                          filesRemoved, freedGB)
                }
            }
        }
    }

    // MARK: - Diagnostics export

    /// Honest guidance for a stuck volume (E-10: updated to reflect the
    /// bundled background eject helper rather than stale pre-helper wording).
    private func showStuckVolumeHelp() {
        let mountPoint = server.preferences.mountPoint
        let alert = NSAlert()
        alert.messageText = "Volume stuck?"
        alert.informativeText = """
            If Finder hangs on \(mountPoint), or the menu reports a stale \
            mount, first try Stop mount and finish sync, then Start.

            If apps still hold files open on the volume, close those apps or \
            choose Quit JuiceMount so the background eject helper can safely \
            detach the volume. Confirm JuiceMount is enabled in System \
            Settings → General → Login Items & Extensions.

            If Finder still won't release the mount, quit JuiceMount and \
            restart your Mac. Pending uploads stay safely queued on this Mac \
            and resume on the next Start.
            """
        alert.alertStyle = .informational
        alert.addButton(withTitle: "OK")
        NSApp.activate(ignoringOtherApps: true)
        alert.runModal()
    }

    /// Shows an NSSavePanel suggesting a timestamped filename on the
    /// Desktop. On accept, runs DiagnosticsExporter off the main thread
    /// and reports success/failure via NSAlert. The save panel itself
    /// runs modal on the main thread (standard AppKit pattern); only
    /// the gathering work is dispatched away.
    private func exportDiagnostics() {
        let panel = NSSavePanel()
        panel.nameFieldStringValue = DiagnosticsExporter.suggestedFilename()
        panel.title = "Export JuiceMount Diagnostics"
        panel.message = "Save a zipped bundle of logs, metrics, and system state for support."
        // Suggest Desktop. If unavailable (sandbox edge cases) the panel
        // falls back to its default location, which is fine.
        if let desktop = FileManager.default
            .urls(for: .desktopDirectory, in: .userDomainMask)
            .first
        {
            panel.directoryURL = desktop
        }
        panel.allowedContentTypes = [.zip]
        panel.canCreateDirectories = true

        guard panel.runModal() == .OK, let destination = panel.url else {
            return
        }

        // Off-main: shell-outs (pluginkit, fileproviderctl, ditto) plus
        // a couple of HTTP fetches can take several seconds. Don't freeze
        // the popover. Capture the metrics address ON MainActor before the
        // detached hop (preferences is MainActor-isolated).
        let metricsAddr = server.preferences.metricsAddr
        Task.detached(priority: .userInitiated) {
            let exporter = DiagnosticsExporter(metricsAddr: metricsAddr)
            do {
                try await exporter.export(to: destination)
                await MainActor.run {
                    let alert = NSAlert()
                    alert.messageText = "Diagnostics exported"
                    alert.informativeText = "Saved to \(destination.path)"
                    alert.alertStyle = .informational
                    alert.addButton(withTitle: "Reveal in Finder")
                    alert.addButton(withTitle: "OK")
                    if alert.runModal() == .alertFirstButtonReturn {
                        NSWorkspace.shared.activateFileViewerSelecting([destination])
                    }
                }
            } catch {
                await MainActor.run {
                    let alert = NSAlert()
                    alert.messageText = "Export failed"
                    alert.informativeText = error.localizedDescription
                    alert.alertStyle = .warning
                    alert.runModal()
                }
            }
        }
    }

    // MARK: - Cache section (offline-pin prototype)

    private var cacheSection: some View {
        VStack(alignment: .leading, spacing: 6) {
            HStack {
                Image(systemName: "tray.full")
                    .foregroundStyle(.secondary)
                Text("Cache")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                Spacer()
                offlineToggle
            }

            // R-4: started-offline banner. The app booted with the backend
            // unreachable and is serving the cached file list; it auto-hides
            // (offlineStartupReason clears) once the backend reconnects.
            if server.offlineStartupReason != nil {
                HStack(alignment: .firstTextBaseline, spacing: 4) {
                    Image(systemName: "wifi.slash")
                        .font(.caption2)
                        .foregroundStyle(.blue)
                    Text("Started offline — showing the cached file list. Files open and updates resume automatically when the backend reconnects.")
                        .font(.caption2)
                        .foregroundStyle(.blue)
                        .fixedSize(horizontal: false, vertical: true)
                }
                .padding(.vertical, 2)
            }

            // Pin Folder button — always visible. Pops a native NSOpenPanel
            // rooted in the JuiceMount volume.
            HStack(spacing: 6) {
                Button {
                    pickFolderToPin()
                } label: {
                    Label("Pin Folder for Offline…", systemImage: "pin.circle.fill")
                        .font(.caption)
                }
                .buttonStyle(.borderedProminent)
                .controlSize(.small)
                .tint(.orange)
                .help("Pre-cache a folder for offline use. Or right-click a folder in Finder → Services → Pin for Offline (after enabling once in System Settings → Keyboard → Keyboard Shortcuts → Services).")
                Spacer()
            }

            diskSpaceRow

            selfTestRow

            // B.2: 4-dot health glance + rolling read throughput.
            // Click anywhere on the row → copies a plain-text
            // diagnostic snippet to the clipboard. Each dot's color
            // is driven by /health.components; tooltip carries the
            // full reason string when degraded.
            healthDotsRow

            // Always show cache counts. With 0 pins the JuiceFS chunk
            // cache still holds every-ever-read chunk and offline mode
            // is still useful for working with whatever's been touched
            // recently — hiding the cache UI hid that fact. (User QA
            // 2026-05-17.)
            cacheCounts
            if !cacheStatus.live.CurrentFile.isEmpty {
                livePrefetchRow
            }
            // R-2: roots mid-enumeration show a spinner the instant Pin is
            // clicked, before any pinned rows exist — so a big folder no longer
            // reads as "nothing happened."
            if !cacheStatus.scanning.isEmpty {
                scanningRootsList
            }
            if !cacheStatus.roots.isEmpty {
                rootsList
            }
            if cacheStatus.aggregate.TotalFiles == 0 && cacheStatus.live.FilesPrefetched == 0 {
                Text("Tip: pin a folder above (or in Finder → Services → Pin for Offline) to guarantee it stays cached. Even without pins, the chunk cache holds recently-read files for offline use.")
                    .font(.caption2)
                    .foregroundStyle(.tertiary)
            }
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 6)
    }

    /// "Pending uploads" surface for the write spool (Option 2). The body
    /// gates this on `server.spoolStatus?.enabled`, so it only appears when
    /// the spool is on. Shows queue depth + bytes, in-flight count, the first
    /// few in-flight files, spool disk fill, and cumulative drained / failed /
    /// quarantined counters. Reads `server.spoolStatus`, refreshed on the same
    /// cadence as cache status by `ServerController.refreshCacheStatus()`.
    @ViewBuilder
    private var pendingUploadsSection: some View {
        if let s = server.spoolStatus, s.enabled {
            VStack(alignment: .leading, spacing: 6) {
                HStack {
                    Image(systemName: "arrow.up.circle")
                        .foregroundStyle(.secondary)
                    Text("Pending Uploads")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                    Spacer()
                    if !s.hasActivity && !s.needsAttention {
                        Text("idle")
                            .font(.caption2)
                            .foregroundStyle(.tertiary)
                    }
                }

                // LB-5: failed entries are not "pending", so this section must
                // also render when there's nothing uploading but something
                // needs the user (stalled/failed rows + the recover actions).
                if s.hasActivity || s.needsAttention {
                    HStack {
                        Text("\(s.pendingFiles) files · \(s.pendingSymlinks) links waiting · \(formatBytes(s.pendingBytes))\(s.oldestPendingAgeSec >= 120 ? " · oldest \(formatAge(s.oldestPendingAgeSec))" : "")")
                            .font(.caption)
                        Spacer()
                        if s.inProgress > 0 {
                            HStack(spacing: 3) {
                                Image(systemName: "arrow.up.circle.fill")
                                Text("\(s.inProgress) uploading")
                            }
                            .font(.caption2)
                            .foregroundStyle(.blue)
                        }
                    }

                    // Stuck-spool signals (LB-5): surfaced ABOVE the entry
                    // list so "43 waiting · 0 KB" can never again be the
                    // whole story.
                    if s.needsAttention {
                        HStack(spacing: 10) {
                            if s.stalledFiles > 0 {
                                Label("\(s.stalledFiles) stalled", systemImage: "exclamationmark.circle.fill")
                                    .foregroundStyle(.orange)
                            }
                            if s.replacementConflicts > 0 {
                                Label("\(s.replacementConflicts) need review", systemImage: "exclamationmark.circle.fill")
                                    .foregroundStyle(.orange)
                            }
                            if s.failedFiles > 0 {
                                Label("\(s.failedFiles) failed", systemImage: "exclamationmark.triangle.fill")
                                    .foregroundStyle(.red)
                            }
                        }
                        .font(.caption2)
                    }

                    // First few entries (server returns active rows newest-
                    // first, then a short recently-done tail).
                    ForEach(s.entries.prefix(4)) { e in
                        VStack(alignment: .leading, spacing: 1) {
                            HStack(spacing: 6) {
                                Image(systemName: entryIcon(e))
                                    .foregroundStyle(entryColor(e))
                                    .font(.caption2)
                                Text(URL(fileURLWithPath: e.path).lastPathComponent)
                                    .font(.caption2)
                                    .lineLimit(1)
                                    .truncationMode(.middle)
                                Spacer()
                                Text(formatBytes(e.size))
                                    .font(.caption2)
                                    .foregroundStyle(.secondary)
                            }
                            // Status detail line for problem entries only:
                            // "writing · 2h — stalled" / "failed · 5m".
                            if e.stalled || e.drainState == "failed" || e.replacementStatusLabel != nil {
                                Text(entryStatusLine(e))
                                    .font(.caption2)
                                    .foregroundStyle(e.drainState == "failed" ? .red : .orange)
                                    .lineLimit(1)
                                    .truncationMode(.tail)
                                    .padding(.leading, 18)
                            }
                        }
                        .help(entryTooltip(e))
                    }
                    if s.entries.count > 4 {
                        Text("+ \(s.entries.count - 4) more")
                            .font(.caption2)
                            .foregroundStyle(.tertiary)
                    }

                    // Last error, truncated; hover for the full text. The
                    // decoded last_error was previously never rendered (LB-5).
                    if let err = firstSpoolError(s) {
                        Text(err)
                            .font(.caption2)
                            .foregroundStyle(.red)
                            .lineLimit(1)
                            .truncationMode(.tail)
                            .help(err)
                    }

                    if let text = FailedSaves.menuText(server.failedSaves) {
                        Text(text)
                            .font(.caption)
                            .fixedSize(horizontal: false, vertical: true)
                        Button("Save to this Mac") { saveKept() }
                            .buttonStyle(.borderedProminent)
                            .controlSize(.small)
                            .disabled(spoolRecoverInFlight)
                            .help("Moves these files, with their names and folders, into a folder in your home folder. Deletes nothing.")
                    }

                    // Generic recovery cannot resolve an accepted replacement.
                    if s.failedFiles > 0 || s.stalledFiles > 0 {
                        HStack(spacing: 8) {
                            if s.failedFiles > 0 {
                                Button("Retry failed") { retryFailed() }
                                    .help("Uploads again what can be uploaded, and says what cannot.")
                                Button("Delete failed\u{2026}") { startDiscardFailed() }
                                    .help("Shows every file with its size first. You decide then.")
                            }
                            if s.stalledFiles > 0 {
                                Button("Recover stalled") { runSpoolRecover("clear-stalled") }
                                    .help("Finalize stuck entries and hand their bytes to the uploader. No data is deleted.")
                            }
                            if spoolRecoverInFlight {
                                ProgressView().controlSize(.small)
                            }
                        }
                        .buttonStyle(.bordered)
                        .controlSize(.small)
                        .disabled(spoolRecoverInFlight)
                    }
                } else {
                    Text("All uploads drained — writes are caught up with your storage.")
                        .font(.caption2)
                        .foregroundStyle(.tertiary)
                }

                if let spoolRecoverMessage {
                    Text(spoolRecoverMessage)
                        .font(.caption)
                        .foregroundStyle(.secondary)
                        .fixedSize(horizontal: false, vertical: true)
                }

                // Spool disk fill.
                if s.capacityTotal > 0 {
                    ProgressView(value: Double(min(s.capacityUsed, s.capacityTotal)),
                                 total: Double(s.capacityTotal))
                        .progressViewStyle(.linear)
                    Text("Spool \(formatBytes(s.capacityUsed)) / \(formatBytes(s.capacityTotal))")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }

                // Cumulative counters (only the non-zero ones).
                if s.succeeded > 0 || s.failed > 0 || s.quarantined > 0 {
                    HStack(spacing: 10) {
                        if s.succeeded > 0 {
                            Text("✓ \(s.succeeded) uploaded").foregroundStyle(.green)
                        }
                        if s.failed > 0 {
                            Text("✗ \(s.failed) failed").foregroundStyle(.red)
                        }
                        if s.quarantined > 0 {
                            Text("⚠ \(s.quarantined) quarantined").foregroundStyle(.orange)
                        }
                    }
                    .font(.caption2)
                }
            }
            .padding(.horizontal, 12)
            .padding(.vertical, 6)
        }
    }

    private func drainStateIcon(_ state: String) -> String {
        switch state {
        case "writing":  return "pencil.circle"
        case "ready":    return "clock"
        case "draining": return "arrow.up.circle.fill"
        case "failed":   return "exclamationmark.triangle.fill"
        case "done":     return "checkmark.circle"
        default:         return "circle"
        }
    }

    private func drainStateColor(_ state: String) -> Color {
        switch state {
        case "draining": return .blue
        case "failed":   return .red
        case "done":     return .green
        default:         return .gray
        }
    }

    // MARK: - Spool entry presentation (LB-5)

    /// Entry-aware icon: stalled overrides the per-state icon so a stuck
    /// `writing` row stops masquerading as routine activity.
    private func entryIcon(_ e: NFSBridge.SpoolEntryView) -> String {
        if e.replacementNeedsAttention { return "exclamationmark.circle.fill" }
        if e.replacementIsWaiting { return "clock" }
        return e.stalled ? "exclamationmark.circle.fill" : drainStateIcon(e.drainState)
    }

    private func entryColor(_ e: NFSBridge.SpoolEntryView) -> Color {
        if e.replacementNeedsAttention || e.replacementIsWaiting { return .orange }
        return e.stalled ? .orange : drainStateColor(e.drainState)
    }

    /// "writing · 2h — stalled" / "failed · 5m" status detail.
    private func entryStatusLine(_ e: NFSBridge.SpoolEntryView) -> String {
        var line = "\(e.replacementStatusLabel ?? e.drainState) · \(formatAge(e.ageSec))"
        if e.stalled { line += " — stalled" }
        if e.drainState == "failed" || e.replacementNeedsAttention || e.replacementIsWaiting, let err = e.lastError, !err.isEmpty {
            line += " — \(err)"
        }
        return line
    }

    /// Full detail for the hover tooltip (the row truncates).
    private func entryTooltip(_ e: NFSBridge.SpoolEntryView) -> String {
        var parts = ["\(e.path)", "state: \(e.drainState)\(e.stalled ? " (stalled)" : "")", "age: \(formatAge(e.ageSec))"]
        if e.drainAttempts > 0 { parts.append("attempts: \(e.drainAttempts)") }
        if e.drainState == "failed" || e.replacementNeedsAttention || e.replacementIsWaiting,
           let err = e.lastError, !err.isEmpty { parts.append("last error: \(err)") }
        return parts.joined(separator: "\n")
    }

    /// First error worth surfacing under the entry list: a problem entry's
    /// last_error, else the endpoint-level error string.
    private func firstSpoolError(_ s: NFSBridge.SpoolStatus) -> String? {
        if let e = s.entries.first(where: { ($0.stalled || $0.drainState == "failed" || $0.replacementNeedsAttention) && !($0.lastError ?? "").isEmpty }) {
            return e.lastError
        }
        if let err = s.error, !err.isEmpty { return err }
        return nil
    }

    /// Compact age: 45s / 12m / 2h / 3d.
    private func formatAge(_ sec: Int64) -> String {
        switch sec {
        case ..<60: return "\(max(sec, 0))s"
        case ..<3600: return "\(sec / 60)m"
        case ..<86400: return "\(sec / 3600)h"
        default: return "\(sec / 86400)d"
        }
    }

    /// Fire a /spool-recover action off the main thread, then refresh the
    /// spool status so the section reflects the result promptly.
    private func runSpoolRecover(_ action: String) {
        spoolRecoverInFlight = true
        Task {
            let addr = server.preferences.metricsAddr
            let result = await Task.detached { NFSBridge.spoolRecover(action: action, metricsAddr: addr) }.value
            await MainActor.run {
                spoolRecoverInFlight = false
                if let result, !result.ok, let err = result.error {
                    NFSBridge.appLog("spool-recover \(action) failed: \(err)")
                }
                server.refreshCacheStatus()
            }
        }
    }

    // MARK: - Background activity row (4.10)

    /// A compact "what's happening in the background" line, shown only while
    /// something is running (reconcile / drain / prefetch). Explains a slow
    /// Finder moment as a known task in progress. Hidden when idle.
    @ViewBuilder
    private var activitySection: some View {
        if let act = activity, act.busy {
            HStack(alignment: .top, spacing: 6) {
                ProgressView().controlSize(.small)
                Text(act.summary)
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                    .lineLimit(2)
                    .fixedSize(horizontal: false, vertical: true)
                Spacer(minLength: 0)
            }
            .padding(.horizontal, 12)
            .padding(.vertical, 4)
            .help(act.operations.filter { $0.active }.map(\.detail).joined(separator: "\n"))
        }
    }

    // MARK: - Failed saves (texts and rules: FailedSaves.swift)

    /// Run a blocking call off the main thread, then `done` on it.
    private func runFailedSavesCall<T: Sendable>(_ call: @escaping @Sendable (String) -> T, done: @escaping @MainActor (T) -> Void) {
        spoolRecoverInFlight = true
        spoolRecoverMessage = nil
        let addr = server.preferences.metricsAddr
        Task {
            let result = await Task.detached { call(addr) }.value
            await MainActor.run {
                spoolRecoverInFlight = false
                done(result)
                server.refreshCacheStatus()
            }
        }
    }

    private func retryFailed() {
        runFailedSavesCall { NFSBridge.retryFailed(metricsAddr: $0) } done: { result in
            spoolRecoverMessage = FailedSaves.retryText(result)
        }
    }

    private func saveKept() {
        runFailedSavesCall { NFSBridge.saveKept(metricsAddr: $0) } done: { result in
            FailedSavesAlert.showSaved(result)
        }
    }

    /// Fetch the list, show all of it, and act on what the person chooses. The
    /// service deletes only this list.
    private func startDiscardFailed() {
        runFailedSavesCall { NFSBridge.failedSaves(metricsAddr: $0) } done: { list in
            guard let list, list.ok else {
                spoolRecoverMessage = "JuiceMount did not answer. Nothing was deleted."
                return
            }
            guard let window = FailedSaves.discardWindow(list) else {
                spoolRecoverMessage = "There is nothing to delete."
                return
            }
            switch FailedSavesAlert.ask(window) {
            case .save: saveKept()
            case .delete:
                runFailedSavesCall { NFSBridge.discardFailed(list, metricsAddr: $0) } done: { result in
                    spoolRecoverMessage = FailedSaves.discardText(result)
                }
            case .cancel, nil: break
            }
        }
    }

    /// Single-line self-test indicator (Phase A2). Shows e.g.
    /// "Self-test: 247 MB/s" with a status-colored dot. The button on the
    /// right re-runs the probe via POST /self-test. Hidden until the first
    /// result lands, so we don't show a stale "—" before the server's
    /// post-start probe completes.
    @ViewBuilder
    private var selfTestRow: some View {
        if let result = server.selfTest {
            HStack(spacing: 6) {
                Circle()
                    .fill(selfTestColor(result.status))
                    .frame(width: 8, height: 8)
                if result.status == "error" {
                    Text("Self-test: error")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                } else if result.status == "deferred" {
                    Text("Self-test: deferred on constrained link")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                } else if result.mb_per_sec > 0 {
                    // B.6: show first-byte RTT alongside MB/s when
                    // available. RTT is a distinct signal (round-trip
                    // latency) from throughput (sustained transfer).
                    if result.first_byte_ms > 0 {
                        Text("Self-test: \(selfTestSpeed(result.mb_per_sec)) MB/s · \(result.first_byte_ms)ms RTT")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    } else {
                        Text("Self-test: \(selfTestSpeed(result.mb_per_sec)) MB/s")
                            .font(.caption2)
                            .foregroundStyle(.secondary)
                    }
                } else {
                    Text("Self-test: pending")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button {
                    server.refreshSelfTest(force: true, delayMs: 0)
                } label: {
                    Image(systemName: "arrow.clockwise")
                        .font(.caption2)
                }
                .buttonStyle(.plain)
                .help(result.hint.isEmpty
                      ? "Run an adaptive read self-test."
                      : "\(result.hint)\n\nClick to re-run.")
            }
        }
    }

    private func selfTestColor(_ status: String) -> Color {
        switch status {
        case "green":  return .green
        case "yellow": return .yellow
        case "red":    return .red
        case "error":  return .orange
        case "constrained": return .blue
        default:       return .gray
        }
    }

    private func selfTestSpeed(_ mbPerSec: Double) -> String {
        String(format: mbPerSec < 10 ? "%.2f" : "%.0f", mbPerSec)
    }

    /// Opens a folder picker rooted at the JuiceMount mount and pins the
    /// chosen directories. Pin work runs on a background queue so the
    /// popover doesn't freeze.
    ///
    /// QA-6 fix: NSStatusItem-based menu-bar apps run as accessory apps
    /// (LSUIElement). When a modal NSOpenPanel is spawned from inside
    /// the popover, macOS doesn't always promote the app to a regular
    /// foreground app — the panel appears but click events go to
    /// whatever full-app currently owns the foreground. Symptom: panel
    /// is visible but clicks into subdirectories register nothing.
    ///
    /// The fix has two parts: (a) explicitly activate the app
    /// (`NSApp.activate(ignoringOtherApps: true)`) before runModal so
    /// the panel becomes the keyWindow with focus, and (b) set
    /// `treatsFilePackagesAsDirectories = true` so .photoslibrary,
    /// .app, .bundle etc. behave like directories (some video assets
    /// arrive as packages from FCP / DaVinci).
    private func pickFolderToPin() {
        let panel = NSOpenPanel()
        panel.canChooseFiles = false
        panel.canChooseDirectories = true
        panel.allowsMultipleSelection = true
        panel.directoryURL = URL(fileURLWithPath: server.preferences.mountPoint)
        panel.message = "Select folder(s) to pre-cache for offline use."
        panel.prompt = "Pin"
        // treatsFilePackagesAsDirectories lets us descend into video-
        // production packages (.photoslibrary, .fcpbundle, .drp) which
        // is the intent. Side-effect: .app bundles also become
        // traversable — confusing but harmless; pinning the inside of
        // an .app is a no-op for the user's typical workflow.
        panel.treatsFilePackagesAsDirectories = true
        panel.canCreateDirectories = false  // we're pinning existing folders, not creating new ones
        panel.showsHiddenFiles = false

        // Promote the accessory app to foreground so the modal panel
        // becomes key — without this, panel clicks fall through to
        // whatever Foreground app the user was in. Non-parameterized
        // form is the macOS 14+ recommended API (parameterized form is
        // deprecated as of Sonoma).
        NSApp.activate()

        guard panel.runModal() == .OK else { return }
        let urls = panel.urls
        guard !urls.isEmpty else { return }

        DispatchQueue.global(qos: .userInitiated).async {
            for url in urls {
                do {
                    let result = try NFSBridge.pin(url.path)
                    DispatchQueue.main.async {
                        refreshCacheStatus()
                        if let err = result.error, !err.isEmpty {
                            presentRemediation(.pinFailed,
                                               rawError: err,
                                               extraContext: "folder: \(url.lastPathComponent)")
                        } else if result.scanning {
                            // R-2: the walk runs async now — files land in
                            // /cache-status as enumeration completes. The
                            // "Scanning…" row gives the user immediate feedback.
                            NSLog("[JuiceMount] Scanning \(url.lastPathComponent) for files to pin…")
                        } else {
                            // Brief notification — don't be too noisy
                            NSLog("[JuiceMount] Pinned \(result.files_pinned) files under \(url.lastPathComponent)")
                        }
                    }
                } catch {
                    DispatchQueue.main.async {
                        presentRemediation(.pinFailed,
                                           rawError: error.localizedDescription)
                    }
                }
            }
        }
    }

    private func showAlert(title: String, message: String) {
        let alert = NSAlert()
        alert.messageText = title
        alert.informativeText = message
        alert.alertStyle = .informational
        alert.runModal()
    }

    /// B.2: 4-dot health row + throughput readout. Hidden until the
    /// first /health response lands so the user doesn't see stale
    /// gray dots at app launch. Click anywhere on the row to copy
    /// a plain-text diagnostic snippet to the clipboard — useful
    /// for bug reports.
    @ViewBuilder
    private var healthDotsRow: some View {
        if !isStopped && healthFetchedAt != .distantPast {
            HStack(spacing: 8) {
                healthDot(label: "R", reason: healthRedis, full: "Redis")
                healthDot(label: "M", reason: healthMinIO, full: "MinIO")
                healthDot(label: "F", reason: healthFUSE, full: "FUSE")
                healthDot(label: "N", reason: healthNFS, full: "NFS")
                Spacer()
                if readRateMBps >= 0.1 {
                    Text(String(format: "%.0f MB/s", readRateMBps))
                        .font(.caption2.monospaced())
                        .foregroundStyle(.secondary)
                }
            }
            .contentShape(Rectangle())
            .onTapGesture {
                let pasteboard = NSPasteboard.general
                pasteboard.clearContents()
                pasteboard.setString(selfTestDiagnostic(), forType: .string)
            }
            .help("Click to copy diagnostic snippet")
        }
    }

    /// Single labeled health dot. Label is a 1-char glyph for compact
    /// row layout; `full` is the component name surfaced in the
    /// hover tooltip alongside the reason string.
    @ViewBuilder
    private func healthDot(label: String, reason: String, full: String) -> some View {
        HStack(spacing: 2) {
            Circle()
                .fill(healthDotColor(reason))
                .frame(width: 8, height: 8)
            Text(label)
                .font(.caption2.monospaced())
                .foregroundStyle(.secondary)
        }
        .help("\(full): \(reason.isEmpty ? "(unknown)" : reason)")
    }

    @ViewBuilder
    private var cacheClearButton: some View {
        Button {
            triggerClearCache()
        } label: {
            if cacheClearBusy {
                ProgressView().controlSize(.small)
            } else {
                Text("Clear Cache").font(.caption2)
            }
        }
        .controlSize(.mini)
        .disabled(cacheClearBusy)
        .help("Empty the JuiceFS chunk cache. Pinned folders re-download immediately; other content downloads on next access.")
    }

    private var offlineToggle: some View {
        // The switch binds to a LOCAL @State (offlineSwitch), NOT to a derived
        // Binding(get:set:) over cacheStatus.offline_mode. The derived binding
        // proved unfixable: under the poll loop's constant re-render churn,
        // SwiftUI kept re-reading a stale `get` immediately after a tap, snapped
        // the switch back, and re-fired `set` — the [swift] log showed it firing
        // `setOffline(true)` ×21 and `setOffline(false)` ×0 across a test
        // session (write-only-ON: offline could never be cleared from the UI,
        // even with an optimistic synchronous update in setOffline).
        //
        // Binding to a local Bool makes each tap flip the switch
        // DETERMINISTICALLY in both directions. `onChange(offlineSwitch)` writes
        // the user's intent to the backend; the second `onChange` mirrors
        // backend-initiated changes (auto-offline, an external curl) back into
        // the switch. The `!= offline_mode` guards stop the two onChange
        // handlers from echoing each other into a loop.
        Toggle(isOn: $offlineSwitch) {
            Text("Offline")
                .font(.caption2)
                .foregroundStyle(offlineSwitch ? .orange : .secondary)
        }
        .toggleStyle(.switch)
        .controlSize(.mini)
        .onChange(of: offlineSwitch) { _, newValue in
            // Only write when the user actually diverged from the backend.
            // (When we sync the switch FROM the backend below, offline_mode
            //  already equals newValue, so this no-ops — no echo write.)
            guard newValue != server.cacheStatus.offline_mode else { return }
            server.setOffline(newValue)
        }
        .onChange(of: server.cacheStatus.offline_mode) { _, backend in
            // Reflect backend-driven changes without triggering a write.
            if offlineSwitch != backend { offlineSwitch = backend }
        }
        .disabled(server.offlineChangeInFlight)
        .onChange(of: server.offlineChangeInFlight) { _, pending in
            if !pending { offlineSwitch = server.cacheStatus.offline_mode }
        }
        .onAppear { offlineSwitch = server.cacheStatus.offline_mode }
        .help(offlineSwitch
            ? "Offline: reads are served from local cache; un-cached requests fail fast instead of stalling the network."
            : "Online: cache misses transparently fall through to the backend. Toggle to use only what's already cached.")
    }

    private var cacheCounts: some View {
        // This is the PINNED-RESIDENT readiness view: how much of the explicitly
        // pinned set is downloaded (aggregate.CachedBytes) out of the pinned
        // total (aggregate.TotalBytes). It is a SUBSET of the on-disk block
        // cache — the honest total "cache used" is in the glance row above
        // (cacheStatus.cache_used_bytes). Keep these two distinct so the pinned
        // offline-readiness progress isn't confused with total cache footprint.
        return VStack(alignment: .leading, spacing: 2) {
            HStack {
                Text("\(cacheStatus.aggregate.TotalFiles) pinned resident")
                    .font(.caption.monospaced())
                    .help("How much of the explicitly pinned set is downloaded and ready offline. This is a subset of the total cache used shown above.")
                Spacer()
                // Show the live download rate next to the byte counter
                // while a pin is draining. Only when PendingFiles > 0
                // AND we've measured a non-trivial rate (>= 0.5 MB/s)
                // — avoids flicker on tiny tail-end transfers.
                if cacheStatus.aggregate.PendingFiles > 0 && pinRateMBps >= 0.5 {
                    Text(String(format: "%.0f MB/s", pinRateMBps))
                        .font(.caption2.monospaced())
                        .foregroundStyle(.blue)
                }
                Text("\(formatBytes(cacheStatus.aggregate.CachedBytes)) / \(formatBytes(cacheStatus.aggregate.TotalBytes))")
                    .font(.caption.monospaced())
                    .foregroundStyle(.secondary)
            }
            if cacheStatus.aggregate.TotalBytes > 0 {
                ProgressView(value: Double(cacheStatus.aggregate.CachedBytes),
                             total: Double(cacheStatus.aggregate.TotalBytes))
                    .progressViewStyle(.linear)
                    .controlSize(.mini)
                    .tint(cacheStatus.aggregate.FailedFiles > 0 ? .red : .accentColor)
            }
            HStack(spacing: 8) {
                if cacheStatus.aggregate.ReadyFiles > 0 {
                    Text("✓ \(cacheStatus.aggregate.ReadyFiles)")
                        .font(.caption2.monospaced())
                        .foregroundStyle(.green)
                }
                if cacheStatus.aggregate.PendingFiles > 0 {
                    Text("⋯ \(cacheStatus.aggregate.PendingFiles)")
                        .font(.caption2.monospaced())
                        .foregroundStyle(.blue)
                }
                if cacheStatus.aggregate.FailedFiles > 0 {
                    Text("✗ \(cacheStatus.aggregate.FailedFiles)")
                        .font(.caption2.monospaced())
                        .foregroundStyle(.red)
                }
            }
        }
    }

    private var livePrefetchRow: some View {
        HStack {
            Image(systemName: "arrow.down.circle.fill")
                .foregroundStyle(.blue)
                .frame(width: 12)
            Text(URL(fileURLWithPath: cacheStatus.live.CurrentFile).lastPathComponent)
                .font(.caption2.monospaced())
                .lineLimit(1)
                .truncationMode(.middle)
            Spacer()
            Text("\(cacheStatus.live.FilesPrefetched) done")
                .font(.caption2.monospaced())
                .foregroundStyle(.secondary)
        }
    }

    /// R-2: roots still being enumerated. A spinner + "Scanning…" appears the
    /// instant Pin is clicked (the walk runs async on the Go side), so a large
    /// folder no longer looks like nothing happened. Once the rows are inserted
    /// the backend drops the root from `scanning` and it reappears in rootsList.
    private var scanningRootsList: some View {
        VStack(alignment: .leading, spacing: 2) {
            ForEach(cacheStatus.scanning) { s in
                HStack {
                    ProgressView()
                        .controlSize(.mini)
                        .frame(width: 12)
                    Text(URL(fileURLWithPath: s.root).lastPathComponent)
                        .font(.caption2.monospaced())
                        .lineLimit(1)
                    Spacer()
                    Text(s.files_found > 0
                         ? "found \(s.files_found)…"
                         : "scanning…")
                        .font(.caption2.monospaced())
                        .foregroundStyle(.secondary)
                }
            }
        }
    }

    private var rootsList: some View {
        VStack(alignment: .leading, spacing: 2) {
            ForEach(cacheStatus.roots.prefix(3)) { root in
                HStack {
                    Image(systemName: "pin.fill")
                        .foregroundStyle(.orange)
                        .font(.caption2)
                    Text(URL(fileURLWithPath: root.Root).lastPathComponent)
                        .font(.caption2.monospaced())
                        .lineLimit(1)
                    Spacer()
                    Text("\(root.ReadyFiles)/\(root.TotalFiles)")
                        .font(.caption2.monospaced())
                        .foregroundStyle(root.ReadyFiles == root.TotalFiles ? .green : .secondary)
                    // Un-pin button — calls NFSServerUnpin via cgo,
                    // refreshes cache-status afterward so the row vanishes.
                    // No confirm dialog: un-pin is non-destructive (data
                    // stays in cache until cache eviction or /cache-clear);
                    // adding one would make the action friction-heavy.
                    Button(action: { unpinRoot(root.Root) }) {
                        Image(systemName: "minus.circle")
                            .foregroundStyle(.secondary)
                            .font(.caption2)
                    }
                    // .borderless preserves keyboard focus traversal so
                    // tab-navigators can reach this control (vs .plain
                    // which suppresses the focus ring entirely).
                    .buttonStyle(.borderless)
                    .help("Un-pin \(URL(fileURLWithPath: root.Root).lastPathComponent)")
                }
            }
            if cacheStatus.roots.count > 3 {
                Text("+ \(cacheStatus.roots.count - 3) more pin roots")
                    .font(.caption2)
                    .foregroundStyle(.tertiary)
            }
        }
    }

    /// Calls NFSBridge.unpin off the main thread to avoid blocking the
    /// popover during the cgo round-trip, then refreshes cache-status
    /// so the row vanishes from the list. Errors are logged but not
    /// surfaced via dialog — un-pin not-found is non-fatal (the row
    /// was already gone), and other errors are rare enough that the
    /// NSLog trail is sufficient until a notifications system exists.
    private func unpinRoot(_ path: String) {
        DispatchQueue.global(qos: .userInitiated).async {
            do {
                let result = try NFSBridge.unpin(path)
                NSLog("[JuiceMount] Unpinned %d files under %@",
                      result.files_pinned, path)
            } catch {
                NSLog("[JuiceMount] unpin failed for %@: %@",
                      path, String(describing: error))
            }
            DispatchQueue.main.async { refreshCacheStatus() }
        }
    }

    private func formatBytes(_ b: Int64) -> String {
        ByteCountFormatter.string(fromByteCount: b, countStyle: .file)
    }

    // MARK: - Warm-up card (INSTANT-NAV)

    /// Top-of-popover card shown only while the core is still climbing its
    /// startup ladder (phase != "steady"): phase title, determinate
    /// progress, the Go-authored hint verbatim, and during indexing the
    /// "N / ~M entries" counter. Styled like the existing popover sections
    /// (caption typography, 12/8 padding like the header, trailing Divider)
    /// so it reads native above the header. Hidden the moment the phase
    /// reaches steady or /warmup stops answering.
    @ViewBuilder
    private var warmupCard: some View {
        if let w = warmup, isWarmupCardVisible(w) {
            VStack(alignment: .leading, spacing: 4) {
                HStack(spacing: 6) {
                    Image(systemName: warmupIcon(w.phase))
                        .font(.caption)
                        .foregroundStyle(.secondary)
                    Text(warmupTitle(w.phase))
                        .font(.caption)
                        .fontWeight(.medium)
                    Spacer()
                    Text("\(Int(min(max(w.progressPct, 0), 100)))%")
                        .font(.caption2.monospaced())
                        .foregroundStyle(.secondary)
                }
                ProgressView(value: min(max(w.progressPct / 100.0, 0), 1))
                    .progressViewStyle(.linear)
                    .controlSize(.small)
                if w.phase == "indexing", w.indexTotalEst > 0 {
                    Text("\(w.indexScanned.formatted()) / ~\(w.indexTotalEst.formatted()) entries")
                        .font(.caption2.monospaced())
                        .foregroundStyle(.secondary)
                }
                if !w.hint.isEmpty {
                    Text(w.hint)
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
            }
            .padding(.horizontal, 12)
            .padding(.vertical, 8)
            .help(warmupTooltip(w))
            Divider()
        }
    }

    /// Phase → user-facing title. Unknown (future) phases fall back to the
    /// generic warming title rather than leaking an internal identifier.
    private func warmupTitle(_ phase: String) -> String {
        switch phase {
        case "starting": return "Starting up…"
        case "indexing": return "Rebuilding index…"
        case "warming":  return "Ready — optimizing…"
        default:         return "Optimizing…"
        }
    }

    private func warmupIcon(_ phase: String) -> String {
        switch phase {
        case "starting": return "hourglass"
        case "indexing": return "list.bullet"
        default:         return "flame.fill"
        }
    }

    /// Hover detail: the fields worth exposing without spending card rows
    /// on them (uptime, serving flag, warm counters).
    private func warmupTooltip(_ w: NFSBridge.WarmupStatus) -> String {
        var lines = [
            "Uptime \(formatAge(w.uptimeSec)) · \(w.serving ? "serving files" : "not serving yet")"
        ]
        if w.indexTotalEst > 0 {
            lines.append("Index: \(w.indexScanned.formatted()) of ~\(w.indexTotalEst.formatted()) entries")
        }
        if w.sidecarCachePut > 0 || w.thumbWarmHydrated > 0 {
            lines.append("Warmed: \(w.sidecarCachePut.formatted()) sidecars · \(w.thumbWarmHydrated.formatted()) thumbnails")
        }
        return lines.joined(separator: "\n")
    }

    // MARK: - Header (at-a-glance, Phase 3)
    //
    // Three glanceable elements — what the user ultimately needs to know:
    //   (a) mount health: color dot + word from the SAME 4-state mapping
    //       the menu-bar icon uses (ServerController.glanceState);
    //   (b) cache: used vs free with a thin proportional bar;
    //   (c) uploads: "N uploading · M queued", hidden when idle.
    // Detail sections stay below.

    /// Exact palette from the approved icon/state spec.
    static let glanceAmber = Color(red: 0xEF / 255.0, green: 0x9F / 255.0, blue: 0x27 / 255.0)
    static let glanceBlue  = Color(red: 0x37 / 255.0, green: 0x8A / 255.0, blue: 0xDD / 255.0)
    static let glanceRed   = Color(red: 0xE2 / 255.0, green: 0x4B / 255.0, blue: 0x4A / 255.0)

    private var header: some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack(spacing: 10) {
                statusDot
                VStack(alignment: .leading, spacing: 2) {
                    Text("JuiceMount").font(.headline)
                    Text(headerSubtitle)
                        .font(.caption)
                        .foregroundStyle(statusColor)
                }
                Spacer()
            }
            cacheGlanceRow
            uploadsGlanceRow
            twoVersionsRows
            mountRemedyRow
            localNetworkRemedyRow
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 8)
    }

    /// A save that went beside somebody else's version. The window that made it still
    /// shows the old name, so nothing else tells the person.
    @ViewBuilder
    private var twoVersionsRows: some View {
        let open = TwoVersions.open(server.spoolStatus?.fileConflicts ?? [])
        ForEach(open.prefix(TwoVersions.shown)) { item in
            HStack(alignment: .firstTextBaseline, spacing: 6) {
                Image(systemName: "doc.on.doc.fill")
                    .font(.caption)
                    .foregroundStyle(Self.glanceAmber)
                VStack(alignment: .leading, spacing: 2) {
                    Text(item.title)
                        .font(.caption)
                        .foregroundStyle(Self.glanceAmber)
                        .lineLimit(1)
                        .truncationMode(.middle)
                    Text(TwoVersions.text)
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
                Spacer()
                Button {
                    NSWorkspace.shared.activateFileViewerSelecting(item.files(in: server.preferences.mountPoint))
                } label: {
                    Text("Show Both").font(.caption)
                }
                .disabled(!server.volumeMounted)
                .help("Shows both files in Finder.")
            }
            .help(item.detail)
        }
        if let more = TwoVersions.more(open) {
            Text(more)
                .font(.caption2)
                .foregroundStyle(.secondary)
        }
    }

    /// True for the states where a missing volume is a REMEDY situation
    /// (server alive, Finder has nothing). Excludes .starting — the mount is
    /// legitimately in flight then — and all stopped/fault states, where
    /// Start (not Mount Now) is the correct action.
    private var isRunningLikeForMountRemedy: Bool {
        switch server.state {
        case .running, .syncing, .degraded: return true
        default: return false
        }
    }

    /// LB-2 remedy row (review P1-A: the plumbing existed with no UI). Shown
    /// only when the server runs but /Volumes/<name> is gone — the exact
    /// state where every other indicator used to read "Connected".
    @ViewBuilder
    private var mountRemedyRow: some View {
        if !server.volumeMounted, isRunningLikeForMountRemedy {
            HStack(spacing: 6) {
                Image(systemName: "exclamationmark.triangle.fill")
                    .font(.caption)
                    .foregroundStyle(Self.glanceAmber)
                Text("Volume not mounted — Finder can't see your files")
                    .font(.caption)
                    .foregroundStyle(Self.glanceAmber)
                Spacer()
                Button {
                    server.mountNow()
                } label: {
                    if server.mountNowInFlight {
                        ProgressView().controlSize(.small)
                    } else {
                        Text("Mount Now").font(.caption)
                    }
                }
                .disabled(server.mountNowInFlight)
                .help("Re-mounts the volume. macOS may ask for your administrator password to create the mount folder.")
            }
        }
    }

    /// #106 remedy row: macOS silently resets the app's Local Network
    /// privacy permission on every rebuild/re-sign/update; the backend then
    /// fails EHOSTUNREACH while the network is fine and the app used to
    /// just look "offline" with no explanation. The Go health monitor
    /// detects the signature (health/localnet.go, conservative — never
    /// while genuinely offline) and this row names the fix, with a button
    /// straight to the right System Settings pane.
    @ViewBuilder
    private var localNetworkRemedyRow: some View {
        if server.localNetworkPermissionSuspected, isRunningLikeForMountRemedy {
            HStack(alignment: .firstTextBaseline, spacing: 6) {
                Image(systemName: "exclamationmark.triangle.fill")
                    .font(.caption)
                    .foregroundStyle(Self.glanceAmber)
                VStack(alignment: .leading, spacing: 1) {
                    Text("Local Network permission needed")
                        .font(.caption)
                        .foregroundStyle(Self.glanceAmber)
                    Text("Enable in System Settings → Privacy & Security → Local Network")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }
                Spacer()
                Button {
                    if let url = URL(string: "x-apple.systempreferences:com.apple.preference.security?Privacy_LocalNetwork") {
                        NSWorkspace.shared.open(url)
                    }
                } label: {
                    Text("Open Settings").font(.caption)
                }
                .help("Opens System Settings → Privacy & Security → Local Network. Enable JuiceMount there, then relaunch the app.")
            }
        }
    }

    /// (b) "X cached · Y GB free" + a thin proportional bar of cache used vs
    /// cache capacity. Cached = the TRUE on-disk JuiceFS block cache
    /// (`cache_used_bytes`, every block read — not just pinned); the bar is
    /// used-vs-capacity (`capacity.cache_capacity_bytes`, the honest pairing).
    /// The pinned-resident readiness number lives in the cache section's
    /// "pinned" line below.
    ///
    /// Pinned overlay: a second segment from the bar's left edge shows how
    /// much of the used cache is held by PINNED content
    /// (`capacity.pinned_bytes`, clamped to what's actually on disk — pins
    /// still downloading shouldn't paint cache they don't occupy yet).
    /// Orange = the app's established pin identity (pin.fill rows, the Pin
    /// button tint); system orange adapts to light/dark. Reading order:
    /// [pinned][other cache][free]. With zero pins the overlay and its
    /// legend vanish and the bar renders exactly as before.
    private var cacheGlanceRow: some View {
        // Block-cache used vs the cache's sustainable capacity (the honest
        // pairing). Fall back to disk free for the "GB free" label when the
        // capacity verdict hasn't computed yet.
        let cachedBytes = max(0, cacheStatus.cache_used_bytes)
        let capacityBytes = max(0, cacheStatus.capacity.cache_capacity_bytes)
        let fraction = capacityBytes > 0 ? Double(cachedBytes) / Double(capacityBytes) : 0
        let pinnedBytes = min(max(0, cacheStatus.capacity.pinned_bytes), cachedBytes)
        let pinnedFraction = capacityBytes > 0 ? Double(pinnedBytes) / Double(capacityBytes) : 0
        let otherBytes = max(0, cachedBytes - pinnedBytes)
        let freeBytes = max(0, capacityBytes - cachedBytes)
        let legend = "Pinned \(formatBytes(pinnedBytes)) · Other cache \(formatBytes(otherBytes)) · Free \(formatBytes(freeBytes))"
        return VStack(alignment: .leading, spacing: 3) {
            HStack(spacing: 4) {
                Image(systemName: "internaldrive")
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                Text("\(formatBytes(cachedBytes)) cached · \(String(format: "%.0f", diskFreeGB)) GB free")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                Spacer()
            }
            // capacity 0 = unknown (schema): no mounted cache yet, e.g. started
            // offline. Show no bar rather than an empty one.
            if capacityBytes > 0 {
                GeometryReader { geo in
                    ZStack(alignment: .leading) {
                        Capsule().fill(Color.secondary.opacity(0.18))
                        Capsule()
                            .fill(Color.accentColor.opacity(0.85))
                            .frame(width: max(0, min(1, fraction)) * geo.size.width)
                        if pinnedFraction > 0 {
                            Capsule()
                                .fill(Color.orange.opacity(0.9))
                                .frame(width: max(0, min(1, pinnedFraction)) * geo.size.width)
                        }
                    }
                }
                .frame(height: 3)
                .help(pinnedBytes > 0
                      ? "\(legend)\n\nPinned content is kept resident for offline use; other cache is recently-read blocks JuiceFS may evict."
                      : "Cache used vs. its capacity.")
            }
            // Quiet legend — only earns its row when pins actually occupy
            // cache (capacity known implies the byte split is meaningful).
            if pinnedBytes > 0 && capacityBytes > 0 {
                HStack(spacing: 5) {
                    legendChip(color: Color.orange.opacity(0.9), label: "Pinned \(formatBytes(pinnedBytes))")
                    legendChip(color: Color.accentColor.opacity(0.85), label: "Other \(formatBytes(otherBytes))")
                    legendChip(color: Color.secondary.opacity(0.35), label: "Free \(formatBytes(freeBytes))")
                    Spacer()
                }
            }
        }
    }

    /// One "● label" legend entry under the cache bar. Dot colors match the
    /// bar segments exactly so the legend explains itself.
    private func legendChip(color: Color, label: String) -> some View {
        HStack(spacing: 3) {
            Circle()
                .fill(color)
                .frame(width: 5, height: 5)
            Text(label)
                .font(.caption2)
                .foregroundStyle(.tertiary)
        }
    }

    /// (c) Upload glance — "N uploading · M queued" plus compact failed/
    /// stalled chips. Hidden entirely when the spool is off or idle with
    /// nothing needing attention. `pending_files` counts writing+ready+
    /// draining rows, so queued = pending − in-flight.
    @ViewBuilder
    private var uploadsGlanceRow: some View {
        if let sp = server.spoolStatus, sp.enabled, sp.hasActivity || sp.needsAttention {
            HStack(spacing: 6) {
                Image(systemName: "arrow.up.circle.fill")
                    .font(.caption)
                    .foregroundStyle(Self.glanceBlue)
                Text("\(sp.inProgress) uploading · \(max(0, sp.pendingFiles - Int(sp.inProgress))) queued")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                if sp.pendingSymlinks > 0 {
                    Text("\(sp.pendingSymlinks) links")
                        .font(.caption2)
                        .foregroundStyle(.secondary)
                }
                if sp.replacementConflicts > 0 {
                    Text("\(sp.replacementConflicts) need review")
                        .font(.caption2)
                        .foregroundStyle(Self.glanceAmber)
                }
                if sp.failedFiles > 0 {
                    Text("\(sp.failedFiles) failed")
                        .font(.caption2)
                        .foregroundStyle(Self.glanceRed)
                }
                if sp.stalledFiles > 0 {
                    Text("\(sp.stalledFiles) stalled")
                        .font(.caption2)
                        .foregroundStyle(Self.glanceAmber)
                }
                Spacer()
            }
        }
    }

    /// Header subtitle — the glance "word" from the shared 4-state mapping.
    /// Offline-files mode keeps the rich "Offline · N pinned · disconnected
    /// M:SS" string; the other states show the mapped word plus the reason
    /// when there is one.
    private var headerSubtitle: String {
        switch server.glanceState {
        case .offlineFiles:
            let off = server.offlineState
            let pinned = server.cacheStatus.aggregate.ReadyFiles
            if off.user_offline && !off.auto_offline {
                return "Offline (you toggled it) · \(pinned) pinned available"
            }
            let elapsed = formatOfflineElapsed(seconds: off.since_sec)
            if elapsed.isEmpty {
                return "Offline · \(pinned) pinned available"
            }
            return "Offline · \(pinned) pinned · disconnected \(elapsed)"
        case .healthy:
            return "Healthy"
        case .degraded:
            // #106: name the actual cause when the backend is unreachable
            // because macOS is denying Local Network access — "Redis
            // unreachable" is technically true but sends the user hunting
            // for network problems that don't exist. The remedy row with
            // the System Settings button sits right below.
            if server.localNetworkPermissionSuspected, isRunningLikeForMountRemedy {
                return "Local Network permission needed"
            }
            // Running-but-unmounted is its own honest message (review B-gap:
            // this used to fall through to .running's "Connected" — amber dot
            // with a green word). The Mount Now remedy row sits right below.
            if !server.volumeMounted, isRunningLikeForMountRemedy {
                return "Volume not mounted"
            }
            // Keep the reason visible ("Degraded — Redis unreachable …",
            // "Starting…").
            return server.state.displayLabel
        case .fault:
            return server.state.displayLabel
        case .idle:
            return "Stopped"
        }
    }

    /// Formats N seconds as "M:SS" up to an hour, "H:MM:SS" beyond.
    /// Empty when N==0 so callers can omit the suffix.
    private func formatOfflineElapsed(seconds: Int64) -> String {
        if seconds <= 0 { return "" }
        let s = Int(seconds % 60)
        let m = Int((seconds / 60) % 60)
        let h = Int(seconds / 3600)
        if h > 0 {
            return String(format: "%d:%02d:%02d", h, m, s)
        }
        return String(format: "%d:%02d", m, s)
    }

    private var statusDot: some View {
        Circle()
            .fill(statusColor)
            .frame(width: 12, height: 12)
            .overlay(Circle().stroke(.black.opacity(0.15), lineWidth: 0.5))
            .shadow(color: statusColor.opacity(0.5), radius: 4)
    }

    private var statusColor: Color {
        // Same 4-state mapping the menu-bar icon uses (and the exact spec
        // palette) so the popover dot/word and the icon can never disagree.
        switch server.glanceState {
        case .healthy:      return .green
        case .degraded:     return Self.glanceAmber
        case .offlineFiles: return Self.glanceBlue
        case .fault:        return Self.glanceRed
        case .idle:         return .gray
        }
    }

    // MARK: - Volume section

    private var volumeSection: some View {
        VStack(alignment: .leading, spacing: 4) {
            HStack {
                Image(systemName: "externaldrive.fill")
                    .foregroundStyle(.secondary)
                    .frame(width: 16)
                Text("Volume")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                Spacer()
                Text(server.preferences.mountPoint)
                    .font(.caption.monospaced())
                    .lineLimit(1)
                    .truncationMode(.head)
            }

            HStack {
                Image(systemName: "doc.text")
                    .foregroundStyle(.secondary)
                    .frame(width: 16)
                Text("Entries")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                Spacer()
                Text(server.stats.entryCount.formatted(.number))
                    .font(.caption.monospaced())
            }

            if server.stats.lastSyncMs > 0 {
                HStack {
                    Image(systemName: "clock")
                        .foregroundStyle(.secondary)
                        .frame(width: 16)
                    Text("Last sync")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                    Spacer()
                    Text(formatSyncTime(server.stats.lastSyncTime))
                        .font(.caption.monospaced())
                }
            }
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 8)
    }

    // MARK: - Health section
    //
    // Phase 3: the per-component rows fold into a "Details" disclosure —
    // the at-a-glance header already answers "is it healthy"; this is for
    // the diagnosis case. Auto-expanded when something is actually down so
    // the cause is one glance away.

    @State private var healthDetailsExpanded = false

    private var healthSection: some View {
        DisclosureGroup(isExpanded: $healthDetailsExpanded) {
            VStack(alignment: .leading, spacing: 4) {
                if isStopped {
                    stoppedHealthRow(label: "Redis")
                    stoppedHealthRow(label: "MinIO")
                    stoppedHealthRow(label: "Engine")
                } else {
                    healthRow(label: "Redis", healthy: server.stats.healthRedis)
                    healthRow(label: "MinIO", healthy: server.stats.healthMinIO)
                    healthRow(label: "Engine", healthy: server.stats.healthFUSE)
                }
                if let row = helperReadiness.map(UnmountHelperDecision.row(for:)), row.visible {
                    healthRow(label: row.title, healthy: row.tone == .ok)
                }
            }
            .padding(.top, 4)
        } label: {
            HStack(spacing: 6) {
                Text("Health details")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                if StoppedStateDecision.shouldAutoExpandHealth(isStopped: isStopped, allComponentsHealthy: allComponentsHealthy) {
                    Image(systemName: "exclamationmark.triangle.fill")
                        .font(.caption2)
                        .foregroundStyle(Self.glanceAmber)
                }
            }
        }
        .padding(.horizontal, 12)
        .padding(.vertical, 6)
        // LIFE-8: auto-expand only when the volume is active and unhealthy;
        // collapse quietly when the user stops the volume so stopped state
        // never shows red "down" rows.
        .onAppear {
            if StoppedStateDecision.shouldAutoExpandHealth(isStopped: isStopped, allComponentsHealthy: allComponentsHealthy) {
                healthDetailsExpanded = true
            } else if isStopped {
                healthDetailsExpanded = false
            }
        }
        .onChange(of: allComponentsHealthy) { _, healthy in
            if StoppedStateDecision.shouldAutoExpandHealth(isStopped: isStopped, allComponentsHealthy: healthy) {
                healthDetailsExpanded = true
            }
        }
        .onChange(of: isStopped) { _, stopped in
            if stopped {
                healthDetailsExpanded = false
            } else if StoppedStateDecision.shouldAutoExpandHealth(isStopped: false, allComponentsHealthy: allComponentsHealthy) {
                healthDetailsExpanded = true
            }
        }
    }

    private var allComponentsHealthy: Bool {
        server.stats.healthRedis && server.stats.healthMinIO && server.stats.healthFUSE
    }

    private func stoppedHealthRow(label: String) -> some View {
        HStack {
            Image(systemName: "minus.circle")
                .foregroundStyle(.secondary)
                .frame(width: 16)
            Text(label)
                .font(.caption)
                .foregroundStyle(.secondary)
            Spacer()
            Text("stopped")
                .font(.caption.monospaced())
                .foregroundStyle(.secondary)
        }
    }

    private func healthRow(label: String, healthy: Bool) -> some View {
        HStack {
            Image(systemName: healthy ? "checkmark.circle.fill" : "xmark.circle.fill")
                .foregroundStyle(healthy ? .green : .red)
                .frame(width: 16)
            Text(label)
                .font(.caption)
            Spacer()
            Text(healthy ? "OK" : "down")
                .font(.caption.monospaced())
                .foregroundStyle(healthy ? Color.gray : Color.red)
        }
    }

    // MARK: - Actions

    /// Pinned below the bounded ScrollView (LIFE-8) so Start / Retry Start /
    /// Stop controls never clip off a 13" screen even with 200 pending uploads.
    private var primaryActionsFooter: some View {
        VStack(spacing: 4) {
            primaryActionButton
        }
        .padding(.horizontal, 8)
        .padding(.vertical, 6)
    }

    private var secondaryActionsSection: some View {
        VStack(spacing: 4) {
            // Search (always available, even before start so users can configure first)
            ActionButton(
                title: "Search Files…",
                systemImage: "magnifyingglass",
                shortcut: "⌘⇧F",
                disabled: !isRunningLike,
                action: onSearch
            )

            // M2 V-5: browse and restore previous versions from the Manager
            // directly in the Mac app without opening a browser.
            ActionButton(
                title: "Previous Versions…",
                systemImage: "clock.arrow.circlepath",
                action: onPreviousVersions
            )

            // Open the mount in Finder. Most-common need is "drag a file in"
            // and the user otherwise has to navigate Finder → Go → Connect or
            // type the path. Disabled when the mount isn't ready.
            ActionButton(
                title: "Open Mount in Finder",
                systemImage: "folder",
                disabled: !isRunningLike,
                action: {
                    let url = URL(fileURLWithPath: server.preferences.mountPoint)
                    NSWorkspace.shared.open(url)
                }
            )

            // Sync now (only when running). Triggers BOTH a metadata
            // reconciliation (Redis → SQLite) AND a pin-coverage verify
            // (re-enqueue every pinned-Ready file; the prefetcher reads
            // each through FUSE, which JuiceFS serves from local cache
            // when present and re-fetches from backend when missing).
            // The latter is the answer to "is my cache actually holding
            // what I pinned?"
            ActionButton(
                title: "Sync Now",
                systemImage: "arrow.triangle.2.circlepath",
                disabled: !isRunningLike,
                action: {
                    server.syncNow()
                    triggerVerifyPins()
                }
            )

            // INSTANT-NAV #14: on-demand self-diagnosis of the six known
            // silent-failure classes (Local Network permission, tunnel
            // route, FUSE identity, backend components, spool backlog,
            // link RTT). Deliberately NOT gated on isRunningLike — the
            // whole point is answering "why is it slow/broken", and a
            // dead control plane is itself a diagnosis (surfaced via the
            // remediation alert in runDiagnose).
            ActionButton(
                title: diagnoseBusy ? "Diagnosing…" : "Why is it slow?",
                systemImage: "stethoscope",
                disabled: diagnoseBusy,
                action: { runDiagnose() }
            )

            ActionButton(
                title: "Preferences…",
                systemImage: "gear",
                shortcut: "⌘,",
                action: onPreferences
            )

            // LB-1: re-open the welcome/preflight checklist any time —
            // the same window first-run shows. Useful after installing
            // juicefs/macFUSE or fixing the backend.
            ActionButton(
                title: "Setup Assistant…",
                systemImage: "checklist",
                action: onSetupAssistant
            )

            // Phase B observability: bundle logs, control-plane snapshots,
            // and system state into a zip the user can attach to a bug
            // report. Save dialog runs modal; export runs off-main.
            ActionButton(
                title: "Export Diagnostics…",
                systemImage: "tray.and.arrow.up",
                action: { exportDiagnostics() }
            )

            // Stuck-volume guidance (uses the bundled background eject helper).
            ActionButton(
                title: "Volume Stuck?",
                systemImage: "questionmark.circle",
                action: { showStuckVolumeHelp() }
            )

            // Sparkle updater (interactive, user-initiated). Opt-in daily
            // notice surfaces a badge when a newer release exists (E-21).
            ActionButton(
                title: server.availableUpdate.map { "Update Available (\($0.version))…" } ?? "Check for Updates…",
                systemImage: "arrow.down.circle",
                tint: server.availableUpdate != nil ? .accentColor : nil,
                action: onCheckForUpdates
            )

            ActionButton(
                title: "Quit JuiceMount",
                systemImage: "power",
                shortcut: "⌘Q",
                action: onQuit
            )
        }
        .padding(.horizontal, 8)
        .padding(.vertical, 6)
    }

    @ViewBuilder
    private var primaryActionButton: some View {
        switch server.state {
        case .idle:
            ActionButton(
                title: server.linkTestInFlight ? "Testing Link…" :
                    (server.lifecycleOperationInFlight ? "Finishing stop…" : "Start JuiceMount"),
                systemImage: "play.fill",
                tint: .accentColor,
                disabled: server.linkTestInFlight || server.lifecycleOperationInFlight,
                action: { server.start() }
            )
        case .error(let reason):
            // E-10: a failed Start must never trap the user behind a greyed-out
            // Start button. Retry Start is immediately clickable; when a prior
            // Stop did not finish cleanly, guide Stop everything first.
            ActionButton(
                title: server.linkTestInFlight ? "Testing Link…" :
                    (server.lifecycleOperationInFlight ? "Finishing stop…" : "Retry Start"),
                systemImage: "play.fill",
                tint: .accentColor,
                disabled: server.linkTestInFlight || server.lifecycleOperationInFlight,
                action: { server.start() }
            )
            let detail = server.lastShutdownOutcome != nil
                ? "Previous stop is incomplete — close apps using the volume, then click Stop everything, then Start."
                : RemediationAdvice.sanitizeErrorDetail(reason)
            if !detail.isEmpty {
                Text(detail)
                    .font(.caption2)
                    .foregroundStyle(.secondary)
                    .lineLimit(2)
                    .truncationMode(.tail)
                    .padding(.horizontal, 8)
                    .padding(.bottom, 2)
            }
            ActionButton(
                title: "Stop everything",
                systemImage: "stop.fill",
                tint: .red,
                disabled: server.lifecycleOperationInFlight,
                action: { showStopEverythingConfirm = true }
            )
            .confirmationDialog(
                "Stop everything?",
                isPresented: $showStopEverythingConfirm,
                titleVisibility: .visible
            ) {
                Button("Stop everything", role: .destructive) {
                    server.stop()
                }
                Button("Cancel", role: .cancel) {}
            } message: {
                Text("Tears down any partial mount state so the next Start begins from a clean slate." + stopEverythingSpoolWarning)
            }
        case .disconnected:
            ActionButton(
                title: server.linkTestInFlight ? "Testing Link…" :
                    (server.lifecycleOperationInFlight ? "Finishing stop…" : "Start JuiceMount"),
                systemImage: "play.fill",
                tint: .accentColor,
                disabled: server.linkTestInFlight || server.lifecycleOperationInFlight,
                action: { server.start() }
            )
            ActionButton(
                title: "Stop everything",
                systemImage: "stop.fill",
                tint: .red,
                disabled: server.lifecycleOperationInFlight,
                action: { showStopEverythingConfirm = true }
            )
            .confirmationDialog(
                "Stop everything?",
                isPresented: $showStopEverythingConfirm,
                titleVisibility: .visible
            ) {
                Button("Stop everything", role: .destructive) {
                    server.stop()
                }
                Button("Cancel", role: .cancel) {}
            } message: {
                Text("Tears down any remaining mount state so the next Start begins from a clean slate." + stopEverythingSpoolWarning)
            }
        case .starting:
            ActionButton(
                title: "Starting…",
                systemImage: "ellipsis.circle",
                disabled: true,
                action: {}
            )
        case .running, .syncing, .degraded:
            // Two-tier Stop (QA-7, 2026-05-17):
            //   - "Stop mount and finish sync" → ServerController.stopMount()
            //     Unmounts /Volumes/<name> + drains in-flight sync, but
            //     keeps FUSE + JuiceFS alive so next Start is fast.
            //   - "Stop everything" → ServerController.stop()
            //     Full teardown — also unmounts FUSE + kills JuiceFS
            //     daemons. Next Start re-mounts (may ask for
            //     administrator approval).
            ActionButton(
                title: "Stop mount and finish sync",
                systemImage: "pause.fill",
                tint: .orange,
                action: { server.stopMount() }
            )
            ActionButton(
                title: "Stop everything",
                systemImage: "stop.fill",
                tint: .red,
                action: { showStopEverythingConfirm = true }
            )
            .confirmationDialog(
                "Stop everything?",
                isPresented: $showStopEverythingConfirm,
                titleVisibility: .visible
            ) {
                Button("Stop everything", role: .destructive) {
                    server.stop()
                }
                Button("Cancel", role: .cancel) {}
            } message: {
                Text("Unmounts the volume and kills the JuiceFS daemon. Next Start may prompt for your password to re-mount. Use \"Stop mount and finish sync\" if you'll restart soon." + stopEverythingSpoolWarning)
            }
        }
    }

    /// LB-3 consistency: the quit guard and the spool-disable guard both
    /// surface pending-upload numbers, so "Stop everything" shows the SAME
    /// numbers in its confirmation. (Stopping does not strand entries —
    /// the spool stays enabled and boot recovery requeues them on the next
    /// Start — but the user should know uploads are pausing.)
    private var stopEverythingSpoolWarning: String {
        guard let s = server.spoolStatus, s.enabled, s.hasActivity else { return "" }
        return "\n\n\(s.pendingFiles) file\(s.pendingFiles == 1 ? "" : "s") (\(formatBytes(s.pendingBytes))) and \(s.pendingSymlinks) link\(s.pendingSymlinks == 1 ? "" : "s") are still pending — they stay queued on this Mac and resume on the next Start (keep the write spool enabled)."
    }

    private var isRunningLike: Bool {
        switch server.state {
        case .running, .syncing, .degraded: return true
        default: return false
        }
    }

    // MARK: - Helpers

    // Hoisted out of formatSyncTime so we don't allocate formatters every render pass.
    private static let isoFormatterFractional: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return f
    }()
    private static let isoFormatterPlain: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime]
        return f
    }()
    private static let timeFormatter: DateFormatter = {
        let f = DateFormatter()
        f.dateStyle = .none
        f.timeStyle = .short
        return f
    }()

    private func formatSyncTime(_ iso: String) -> String {
        guard !iso.isEmpty else { return "—" }
        let date = Self.isoFormatterFractional.date(from: iso)
            ?? Self.isoFormatterPlain.date(from: iso)
        guard let date else { return "—" }

        let interval = Date().timeIntervalSince(date)
        if interval < 60 {
            return "\(Int(interval))s ago"
        } else if interval < 3600 {
            return "\(Int(interval/60))m ago"
        } else {
            return Self.timeFormatter.string(from: date)
        }
    }
}

/// A polished button row — matches macOS popover/menu aesthetics.
struct ActionButton: View {
    let title: String
    let systemImage: String
    var shortcut: String? = nil
    var tint: Color? = nil
    var disabled: Bool = false
    let action: () -> Void

    @State private var isHovering = false

    var body: some View {
        Button(action: action) {
            HStack(spacing: 8) {
                Image(systemName: systemImage)
                    .frame(width: 18)
                    .foregroundStyle(tint ?? .primary)
                Text(title)
                    .foregroundStyle(.primary)
                Spacer()
                if let shortcut {
                    Text(shortcut)
                        .font(.caption.monospaced())
                        .foregroundStyle(.secondary)
                }
            }
            .padding(.horizontal, 8)
            .padding(.vertical, 6)
            .frame(maxWidth: .infinity, alignment: .leading)
            .background(
                RoundedRectangle(cornerRadius: 6, style: .continuous)
                    .fill(isHovering && !disabled ? Color.accentColor.opacity(0.15) : .clear)
            )
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .onHover { isHovering = $0 }
        .disabled(disabled)
        .opacity(disabled ? 0.5 : 1.0)
    }
}
