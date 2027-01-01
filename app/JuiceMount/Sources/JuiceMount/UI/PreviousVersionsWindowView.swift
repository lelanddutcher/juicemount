import SwiftUI
import AppKit
import Observation

/// View model for the Previous Versions window (M2 V-5).
/// Keeps any entered Manager admin key strictly in memory for this window's
/// lifetime — never written to UserDefaults, disk, or logs.
@MainActor
@Observable
final class PreviousVersionsModel {
    enum Phase: Equatable {
        case idle
        case loading
        case missingManagerURL
        case authRequired
        case unavailable(String)
        case error(String)
        case ready
    }

    struct Banner: Equatable {
        enum Kind: Equatable {
            case success
            case inProgress
            case error
        }

        let message: String
        let kind: Kind
        let revealURL: URL?
    }

    private let server: ServerController

    var phase: Phase = .idle
    var summary: PreviousVersions.StatusSummary?
    /// Manager's configured `destination` prefix from `GET /api/sources`
    /// (nil = not fetched yet, falls back to `/jfs`).
    var destMount: String?
    /// Non-nil when history is currently switched off for new saves, while
    /// still letting the editor browse/restore any versions captured earlier.
    var historySwitchedOffNotice: String?
    var trail: [PreviousVersions.TrailItem] = []
    var currentList: PreviousVersions.ListResponse?
    var selectedFile: PreviousVersions.FileEntry?
    var versionsResponse: PreviousVersions.VersionsResponse?
    var isRefreshing = false
    var restoringVersionID: String?
    var banner: Banner?

    /// In-memory session-only admin key (never persisted to disk or logged).
    var adminKeyInput: String = ""
    private(set) var activeAdminKey: String = ""
    var authErrorText: String?

    private var requestSeq: Int = 0
    private var activeTask: Task<Void, Never>?

    init(server: ServerController) {
        self.server = server
    }

    var effectiveManagerURLString: String? {
        server.preferences.effectiveManagerURL
    }

    var managerURL: URL? {
        PreviousVersions.normalizedBaseURL(effectiveManagerURLString)
    }

    var warnsPlainHTTP: Bool {
        guard let url = managerURL else { return false }
        return PreviousVersions.isPlainHTTPToRemote(url)
    }

    var volumeMounted: Bool {
        server.volumeMounted
    }

    var mountPoint: String {
        server.preferences.mountPoint
    }

    var isBusyLoading: Bool {
        isRefreshing || phase == .loading
    }

    var canGoBack: Bool {
        !isBusyLoading && (selectedFile != nil || !trail.isEmpty)
    }

    func cancelAll() {
        activeTask?.cancel()
        activeTask = nil
    }

    func loadInitial() {
        banner = nil
        authErrorText = nil
        historySwitchedOffNotice = nil
        guard let baseURL = managerURL else {
            phase = .missingManagerURL
            return
        }
        trail = []
        selectedFile = nil
        versionsResponse = nil
        currentList = nil
        destMount = nil
        phase = .loading
        runLoad(baseURL: baseURL, fetchStatusFirst: true)
    }

    func submitAdminKey() {
        let trimmed = adminKeyInput.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else {
            authErrorText = "Enter the Manager admin key to continue."
            return
        }
        activeAdminKey = trimmed
        adminKeyInput = ""
        authErrorText = nil
        loadInitial()
    }

    func clearAdminKey() {
        activeAdminKey = ""
        adminKeyInput = ""
        authErrorText = nil
        banner = nil
        loadInitial()
    }

    func refresh() {
        guard !isBusyLoading else { return }
        banner = nil
        guard let baseURL = managerURL else {
            phase = .missingManagerURL
            return
        }
        if case .ready = phase {
            isRefreshing = true
        } else {
            phase = .loading
        }
        if let file = selectedFile, let folder = trail.last {
            runLoadVersions(baseURL: baseURL, folderIno: folder.ino, file: file)
        } else {
            runLoad(baseURL: baseURL, fetchStatusFirst: summary == nil)
        }
    }

    func openFolder(_ folder: PreviousVersions.Folder) {
        // Prevent double-clicks or clicks during an in-flight load from pushing
        // duplicate breadcrumbs or desynchronizing the view.
        guard !isBusyLoading else { return }
        guard trail.last?.ino != folder.ino else { return }
        banner = nil
        guard let baseURL = managerURL else {
            phase = .missingManagerURL
            return
        }
        selectedFile = nil
        versionsResponse = nil
        trail.append(PreviousVersions.TrailItem(ino: folder.ino, name: folder.name))
        isRefreshing = true
        runLoad(baseURL: baseURL, fetchStatusFirst: false)
    }

    func navigateToRoot() {
        guard !isBusyLoading else { return }
        banner = nil
        guard let baseURL = managerURL else {
            phase = .missingManagerURL
            return
        }
        trail = []
        selectedFile = nil
        versionsResponse = nil
        isRefreshing = true
        runLoad(baseURL: baseURL, fetchStatusFirst: false)
    }

    func navigateToTrailIndex(_ index: Int) {
        guard !isBusyLoading else { return }
        guard index >= 0 && index < trail.count else { return }
        banner = nil
        guard let baseURL = managerURL else {
            phase = .missingManagerURL
            return
        }
        trail = Array(trail.prefix(index + 1))
        selectedFile = nil
        versionsResponse = nil
        isRefreshing = true
        runLoad(baseURL: baseURL, fetchStatusFirst: false)
    }

    func navigateBack() {
        guard !isBusyLoading else { return }
        if selectedFile != nil {
            selectedFile = nil
            versionsResponse = nil
            banner = nil
            if currentList == nil {
                refresh()
            }
            return
        }
        guard !trail.isEmpty else { return }
        trail.removeLast()
        banner = nil
        guard let baseURL = managerURL else {
            phase = .missingManagerURL
            return
        }
        isRefreshing = true
        runLoad(baseURL: baseURL, fetchStatusFirst: false)
    }

    func openFile(_ file: PreviousVersions.FileEntry) {
        guard !isBusyLoading else { return }
        guard file.canInspect, let folder = trail.last else { return }
        banner = nil
        guard let baseURL = managerURL else {
            phase = .missingManagerURL
            return
        }
        selectedFile = file
        versionsResponse = nil
        isRefreshing = true
        runLoadVersions(baseURL: baseURL, folderIno: folder.ino, file: file)
    }

    func restore(_ version: PreviousVersions.VersionEntry) {
        guard restoringVersionID == nil else { return }
        guard let baseURL = managerURL else {
            phase = .missingManagerURL
            return
        }
        banner = nil
        restoringVersionID = version.id
        let key = activeAdminKey.isEmpty ? nil : activeAdminKey
        let currentMount = mountPoint
        let mounted = volumeMounted
        let currentDestMount = destMount
        let client = PreviousVersions.Client(baseURL: baseURL, adminKey: key)

        Task { [weak self] in
            do {
                let outcome = try await client.restore(versionID: version.id, savedAtMS: version.savedAtMS)
                guard let self else { return }
                self.restoringVersionID = nil
                switch outcome {
                case .completed(let result):
                    let effectiveDest = currentDestMount ?? PreviousVersions.fallbackDestMount
                    let displayPath = PreviousVersions.displayVolumePath(result.rawRestoredAt, destMount: effectiveDest)
                    var text = displayPath.isEmpty
                        ? "Restored a copy on the volume."
                        : "Restored a copy at \(displayPath)."
                    if result.folderGone {
                        text += " Its original folder is gone, so it was placed in “Restored versions”."
                    }
                    let localURL = mounted
                        ? PreviousVersions.localFileURL(
                            forRestoredPath: result.rawRestoredAt,
                            mountPoint: currentMount,
                            destMount: effectiveDest
                        )
                        : nil
                    self.banner = Banner(message: text, kind: .success, revealURL: localURL)
                case .inProgress:
                    self.banner = Banner(
                        message: "Restore is still running on the server. Check the folder shortly.",
                        kind: .inProgress,
                        revealURL: nil
                    )
                }
            } catch let err as PreviousVersions.ClientError {
                guard let self else { return }
                self.restoringVersionID = nil
                if case .authRequired = err {
                    self.activeAdminKey = ""
                    self.authErrorText = "The Manager rejected the admin key. Enter it again."
                    self.phase = .authRequired
                } else {
                    self.banner = Banner(message: "Restore failed: \(PreviousVersions.userMessage(for: err))", kind: .error, revealURL: nil)
                }
            } catch {
                guard let self else { return }
                self.restoringVersionID = nil
                self.banner = Banner(message: "Restore failed: \(PreviousVersions.cleanText(error.localizedDescription))", kind: .error, revealURL: nil)
            }
        }
    }

    /// Resolves a beside copy using the raw volume-relative path from
    /// `/api/history/list` (never stripping `/jfs`, preserving ZWJ/emoji names).
    func localBesideURL(for beside: PreviousVersions.BesideEntry) -> URL? {
        guard volumeMounted, let list = currentList else { return nil }
        let base = list.rawPath.hasSuffix("/") ? list.rawPath : list.rawPath + "/"
        return PreviousVersions.localFileURL(forVolumePath: base + beside.rawName, mountPoint: mountPoint)
    }

    // MARK: - Private loaders

    private func nextSeq() -> Int {
        requestSeq += 1
        return requestSeq
    }

    private func runLoad(baseURL: URL, fetchStatusFirst: Bool) {
        activeTask?.cancel()
        let seq = nextSeq()
        let folderIno = trail.last?.ino
        let key = activeAdminKey.isEmpty ? nil : activeAdminKey
        let client = PreviousVersions.Client(baseURL: baseURL, adminKey: key)

        activeTask = Task { [weak self] in
            do {
                if fetchStatusFirst {
                    let st = try await client.fetchStatus()
                    guard let self, !Task.isCancelled, seq == self.requestSeq else { return }
                    self.summary = st
                    if !st.available {
                        self.isRefreshing = false
                        self.phase = .unavailable(PreviousVersions.userMessage(for: .unavailable("")))
                        return
                    }
                    if self.destMount == nil {
                        self.destMount = await client.fetchDestMount()
                        guard !Task.isCancelled, seq == self.requestSeq else { return }
                    }
                }
                let list = try await client.fetchList(folderIno: folderIno)
                guard let self, !Task.isCancelled, seq == self.requestSeq else { return }
                self.currentList = list
                self.isRefreshing = false
                if folderIno == nil, let st = self.summary {
                    if PreviousVersions.isHistorySwitchedOff(summary: st, rootList: list) {
                        self.historySwitchedOffNotice = "Version history is currently switched off for new saves. You can still browse and restore any versions saved earlier, or turn it on in the Manager."
                    } else {
                        self.historySwitchedOffNotice = nil
                    }
                }
                self.phase = .ready
            } catch let err as PreviousVersions.ClientError {
                guard let self, !Task.isCancelled, seq == self.requestSeq else { return }
                self.handleLoadError(err)
            } catch is CancellationError {
                return
            } catch {
                guard let self, !Task.isCancelled, seq == self.requestSeq else { return }
                self.isRefreshing = false
                self.phase = .error(PreviousVersions.cleanText(error.localizedDescription))
            }
        }
    }

    private func runLoadVersions(baseURL: URL, folderIno: String, file: PreviousVersions.FileEntry) {
        activeTask?.cancel()
        let seq = nextSeq()
        let key = activeAdminKey.isEmpty ? nil : activeAdminKey
        let client = PreviousVersions.Client(baseURL: baseURL, adminKey: key)

        activeTask = Task { [weak self] in
            do {
                let resp = try await client.fetchVersions(folderIno: folderIno, key: file.key)
                guard let self, !Task.isCancelled, seq == self.requestSeq else { return }
                self.versionsResponse = resp
                self.isRefreshing = false
                self.phase = .ready
            } catch let err as PreviousVersions.ClientError {
                guard let self, !Task.isCancelled, seq == self.requestSeq else { return }
                self.handleLoadError(err)
            } catch is CancellationError {
                return
            } catch {
                guard let self, !Task.isCancelled, seq == self.requestSeq else { return }
                self.isRefreshing = false
                self.phase = .error(PreviousVersions.cleanText(error.localizedDescription))
            }
        }
    }

    private func handleLoadError(_ error: PreviousVersions.ClientError) {
        isRefreshing = false
        switch error {
        case .authRequired:
            if !activeAdminKey.isEmpty {
                activeAdminKey = ""
                authErrorText = "That admin key was rejected by the Manager. Try again."
            }
            phase = .authRequired
        case .unavailable(let detail):
            phase = .unavailable(PreviousVersions.userMessage(for: .unavailable(detail)))
        default:
            phase = .error(PreviousVersions.userMessage(for: error))
        }
    }
}

/// Native macOS window for browsing and restoring previous file versions from
/// the Manager's `/api/history/*` APIs without leaving the Mac app.
@MainActor
struct PreviousVersionsWindowView: View {
    @State private var model: PreviousVersionsModel
    let onOpenPreferences: () -> Void

    init(server: ServerController, onOpenPreferences: @escaping () -> Void) {
        _model = State(initialValue: PreviousVersionsModel(server: server))
        self.onOpenPreferences = onOpenPreferences
    }

    var body: some View {
        VStack(spacing: 0) {
            toolbar
            Divider()
            if let banner = model.banner {
                bannerBar(banner)
                Divider()
            }
            content
                .frame(maxWidth: .infinity, maxHeight: .infinity)
            Divider()
            footerBar
        }
        .frame(minWidth: 620, minHeight: 420)
        .onAppear {
            if model.phase == .idle {
                model.loadInitial()
            }
        }
        .onDisappear {
            model.cancelAll()
        }
    }

    // MARK: - Toolbar & Breadcrumbs

    private var toolbar: some View {
        HStack(spacing: 8) {
            Button {
                model.navigateBack()
            } label: {
                Image(systemName: "chevron.left")
            }
            .buttonStyle(.bordered)
            .controlSize(.small)
            .disabled(!model.canGoBack)
            .help("Go back")

            ScrollView(.horizontal, showsIndicators: false) {
                HStack(spacing: 4) {
                    Button("Volume") {
                        model.navigateToRoot()
                    }
                    .buttonStyle(.plain)
                    .disabled(model.isBusyLoading)
                    .font(.callout.weight(model.trail.isEmpty && model.selectedFile == nil ? .semibold : .regular))
                    .foregroundStyle(model.trail.isEmpty && model.selectedFile == nil ? HierarchicalShapeStyle.primary : HierarchicalShapeStyle.secondary)

                    ForEach(Array(model.trail.enumerated()), id: \.element.id) { idx, item in
                        Image(systemName: "chevron.right")
                            .font(.caption2)
                            .foregroundStyle(.tertiary)
                        let isCurrent = (idx == model.trail.count - 1) && model.selectedFile == nil
                        Button(item.name) {
                            model.navigateToTrailIndex(idx)
                        }
                        .buttonStyle(.plain)
                        .disabled(model.isBusyLoading)
                        .font(.callout.weight(isCurrent ? .semibold : .regular))
                        .foregroundStyle(isCurrent ? HierarchicalShapeStyle.primary : HierarchicalShapeStyle.secondary)
                        .lineLimit(1)
                    }

                    if let file = model.selectedFile {
                        Image(systemName: "chevron.right")
                            .font(.caption2)
                            .foregroundStyle(.tertiary)
                        Text(file.name)
                            .font(.callout.weight(.semibold))
                            .lineLimit(1)
                    }
                }
            }

            Spacer(minLength: 8)

            if model.isRefreshing {
                ProgressView()
                    .controlSize(.small)
            }

            if !model.activeAdminKey.isEmpty {
                Button("Lock") {
                    model.clearAdminKey()
                }
                .controlSize(.small)
                .help("Clear the Manager admin key from memory.")
            }

            Button {
                model.refresh()
            } label: {
                Image(systemName: "arrow.clockwise")
            }
            .buttonStyle(.bordered)
            .controlSize(.small)
            .disabled(model.isBusyLoading)
            .help("Refresh")
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 10)
    }

    // MARK: - Banner

    private func bannerBar(_ banner: PreviousVersionsModel.Banner) -> some View {
        let iconName: String
        let iconColor: Color
        let tintColor: Color
        switch banner.kind {
        case .success:
            iconName = "checkmark.circle.fill"
            iconColor = .green
            tintColor = .green
        case .inProgress:
            iconName = "clock.arrow.circlepath"
            iconColor = .secondary
            tintColor = .accentColor
        case .error:
            iconName = "exclamationmark.triangle.fill"
            iconColor = .red
            tintColor = .red
        }
        return HStack(alignment: .center, spacing: 8) {
            Image(systemName: iconName)
                .foregroundStyle(iconColor)
            Text(banner.message)
                .font(.callout)
                .fixedSize(horizontal: false, vertical: true)
            Spacer()
            if let revealURL = banner.revealURL {
                Button("Reveal in Finder") {
                    NSWorkspace.shared.activateFileViewerSelecting([revealURL])
                }
                .controlSize(.small)
            }
            Button {
                model.banner = nil
            } label: {
                Image(systemName: "xmark")
                    .font(.caption)
            }
            .buttonStyle(.plain)
            .foregroundStyle(.secondary)
            .help("Dismiss")
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 8)
        .background(tintColor.opacity(0.08))
    }

    // MARK: - Main content states

    @ViewBuilder
    private var content: some View {
        switch model.phase {
        case .idle, .loading:
            VStack(spacing: 12) {
                ProgressView()
                Text("Loading previous versions…")
                    .font(.callout)
                    .foregroundStyle(.secondary)
            }
            .frame(maxWidth: .infinity, maxHeight: .infinity)

        case .missingManagerURL:
            emptyState(
                icon: "server.rack",
                title: "No Manager address configured",
                message: "Set your Manager URL in Preferences so JuiceMount can fetch previous versions from your server."
            ) {
                Button("Open Preferences…", action: onOpenPreferences)
            }

        case .authRequired:
            authPromptView

        case .unavailable(let message):
            emptyState(
                icon: "clock.badge.xmark",
                title: "Version history is unavailable",
                message: message
            ) {
                Button("Retry") { model.loadInitial() }
            }

        case .error(let message):
            emptyState(
                icon: "exclamationmark.triangle",
                title: "Could not load previous versions",
                message: message
            ) {
                HStack(spacing: 10) {
                    Button("Retry") { model.refresh() }
                    Button("Preferences…", action: onOpenPreferences)
                }
            }

        case .ready:
            if let file = model.selectedFile {
                versionsView(for: file)
            } else if let list = model.currentList {
                folderListView(list)
            } else {
                emptyState(
                    icon: "clock.arrow.circlepath",
                    title: "Nothing to show",
                    message: "Click Refresh to load folders from the Manager."
                ) {
                    Button("Refresh") { model.refresh() }
                }
            }
        }
    }

    private var authPromptView: some View {
        VStack(alignment: .leading, spacing: 12) {
            HStack(spacing: 10) {
                Image(systemName: "key.fill")
                    .font(.title2)
                    .foregroundStyle(.secondary)
                VStack(alignment: .leading, spacing: 2) {
                    Text("Manager admin key required")
                        .font(.headline)
                    Text("This Manager protects version history with its admin key. The key is kept only in memory while this window is open.")
                        .font(.callout)
                        .foregroundStyle(.secondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
            }

            if model.warnsPlainHTTP {
                Label(
                    "The Manager address uses plain http:// over the network. Use https:// when possible before entering an admin key.",
                    systemImage: "lock.open"
                )
                .font(.caption)
                .foregroundStyle(.orange)
            }

            HStack(spacing: 8) {
                SecureField(
                    "X-JuiceMount-Admin-Key",
                    text: Binding(
                        get: { model.adminKeyInput },
                        set: { model.adminKeyInput = $0 }
                    )
                )
                    .textFieldStyle(.roundedBorder)
                    .onSubmit { model.submitAdminKey() }
                Button("Sign In") { model.submitAdminKey() }
                    .keyboardShortcut(.defaultAction)
            }

            if let err = model.authErrorText {
                Text(err)
                    .font(.caption)
                    .foregroundStyle(.red)
            }
        }
        .padding(24)
        .frame(maxWidth: 480)
        .frame(maxWidth: .infinity, maxHeight: .infinity)
    }

    private func emptyState<Actions: View>(
        icon: String,
        title: String,
        message: String,
        @ViewBuilder actions: () -> Actions
    ) -> some View {
        VStack(spacing: 10) {
            Image(systemName: icon)
                .font(.system(size: 32))
                .foregroundStyle(.secondary)
            Text(title)
                .font(.headline)
            Text(message)
                .font(.callout)
                .foregroundStyle(.secondary)
                .multilineTextAlignment(.center)
                .fixedSize(horizontal: false, vertical: true)
                .frame(maxWidth: 420)
            actions()
                .padding(.top, 4)
        }
        .padding(24)
        .frame(maxWidth: .infinity, maxHeight: .infinity)
    }

    // MARK: - Folder list

    private func folderListView(_ list: PreviousVersions.ListResponse) -> some View {
        let isRoot = model.trail.isEmpty
        return ScrollView {
            LazyVStack(alignment: .leading, spacing: 0) {
                if isRoot, let offNotice = model.historySwitchedOffNotice {
                    HStack(spacing: 8) {
                        Image(systemName: "info.circle")
                            .foregroundStyle(.secondary)
                        Text(offNotice)
                            .font(.caption)
                            .foregroundStyle(.secondary)
                            .fixedSize(horizontal: false, vertical: true)
                        Spacer()
                        if let url = model.managerURL {
                            Button("Open Manager…") {
                                NSWorkspace.shared.open(url)
                            }
                            .controlSize(.small)
                        }
                    }
                    .padding(.horizontal, 14)
                    .padding(.vertical, 8)
                    .background(Color.secondary.opacity(0.06))
                    Divider()
                }

                if let note = PreviousVersions.listNote(for: list) {
                    Text(note)
                        .font(.caption)
                        .foregroundStyle(.secondary)
                        .padding(.horizontal, 14)
                        .padding(.vertical, 8)
                    Divider()
                }

                if list.folders.isEmpty && list.gone.isEmpty && list.files.isEmpty {
                    Text("No folders or files with version history here.")
                        .font(.callout)
                        .foregroundStyle(.secondary)
                        .padding(20)
                        .frame(maxWidth: .infinity, alignment: .center)
                } else {
                    ForEach(list.folders) { folder in
                        folderRow(folder, isRoot: isRoot, isGone: false)
                        Divider()
                    }
                    ForEach(list.gone) { folder in
                        folderRow(folder, isRoot: isRoot, isGone: true)
                        Divider()
                    }
                    ForEach(list.files) { file in
                        fileRow(file)
                        Divider()
                    }
                }
            }
        }
    }

    private func folderRow(_ folder: PreviousVersions.Folder, isRoot: Bool, isGone: Bool) -> some View {
        Button {
            model.openFolder(folder)
        } label: {
            HStack(spacing: 10) {
                Image(systemName: isGone ? "folder.badge.questionmark" : "folder.fill")
                    .foregroundStyle(isGone ? Color.orange : Color.accentColor)
                    .frame(width: 20)
                VStack(alignment: .leading, spacing: 2) {
                    Text(folder.name)
                        .font(.callout.weight(.medium))
                        .foregroundStyle(.primary)
                        .lineLimit(1)
                    if isGone {
                        Text("Deleted folder — previous versions are still kept")
                            .font(.caption)
                            .foregroundStyle(.secondary)
                    } else if isRoot {
                        Text(folder.on ? "Keeps previous versions" : "Version history switched off")
                            .font(.caption)
                            .foregroundStyle(folder.on ? HierarchicalShapeStyle.secondary : HierarchicalShapeStyle.tertiary)
                    }
                }
                Spacer()
                Image(systemName: "chevron.right")
                    .font(.caption)
                    .foregroundStyle(.tertiary)
            }
            .padding(.horizontal, 14)
            .padding(.vertical, 8)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .disabled(model.isBusyLoading)
    }

    private func fileRow(_ file: PreviousVersions.FileEntry) -> some View {
        Button {
            model.openFile(file)
        } label: {
            HStack(spacing: 10) {
                Image(systemName: file.live ? "doc" : "doc.badge.clock")
                    .foregroundStyle(file.canInspect ? Color.primary : Color.secondary)
                    .frame(width: 20)
                VStack(alignment: .leading, spacing: 2) {
                    HStack(spacing: 6) {
                        Text(file.name)
                            .font(.callout.weight(file.canInspect ? .medium : .regular))
                            .foregroundStyle(.primary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                        if !file.live {
                            Text("Deleted")
                                .font(.caption2.weight(.medium))
                                .padding(.horizontal, 5)
                                .padding(.vertical, 1)
                                .background(Color.orange.opacity(0.16), in: Capsule())
                                .foregroundStyle(.orange)
                        }
                    }
                    Text(fileSubtitle(file))
                        .font(.caption)
                        .foregroundStyle(.secondary)
                        .lineLimit(2)
                }
                Spacer()
                if file.live && file.size > 0 {
                    Text(Self.formatBytes(file.size))
                        .font(.caption.monospacedDigit())
                        .foregroundStyle(.secondary)
                }
                if file.canInspect {
                    Image(systemName: "chevron.right")
                        .font(.caption)
                        .foregroundStyle(.tertiary)
                }
            }
            .padding(.horizontal, 14)
            .padding(.vertical, 8)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .disabled(!file.canInspect || model.isBusyLoading)
    }

    private func fileSubtitle(_ file: PreviousVersions.FileEntry) -> String {
        var parts: [String] = []
        if file.versions > 0 {
            let count = file.versions == 1 ? "1 version" : "\(file.versions) versions"
            if let lastAt = file.lastAt {
                parts.append("\(count) · last replaced \(Self.formatDate(lastAt))")
            } else {
                parts.append(count)
            }
        } else if !file.skip.isEmpty {
            parts.append(PreviousVersions.skipReasonText(file.skip))
        } else if file.live {
            parts.append("No saved versions yet")
        }
        if !file.beside.isEmpty {
            parts.append("Beside: \(file.beside.joined(separator: ", "))")
        }
        if file.inPlace && file.skip.isEmpty {
            parts.append("Overwritten in place (prior bytes not captured)")
        }
        return parts.joined(separator: " · ")
    }

    // MARK: - Versions list

    private func versionsView(for file: PreviousVersions.FileEntry) -> some View {
        ScrollView {
            LazyVStack(alignment: .leading, spacing: 0) {
                if let resp = model.versionsResponse {
                    if let note = PreviousVersions.versionsNote(for: resp, goneDays: model.summary?.settings.goneDays) {
                        Text(note)
                            .font(.caption)
                            .foregroundStyle(.secondary)
                            .padding(.horizontal, 14)
                            .padding(.vertical, 8)
                        Divider()
                    }

                    ForEach(resp.beside) { beside in
                        besideRow(beside)
                        Divider()
                    }

                    if resp.versions.isEmpty {
                        Text("No previous versions are stored for \(file.name).")
                            .font(.callout)
                            .foregroundStyle(.secondary)
                            .padding(20)
                            .frame(maxWidth: .infinity, alignment: .center)
                    } else {
                        ForEach(resp.versions) { version in
                            versionRow(version)
                            Divider()
                        }
                    }
                } else {
                    HStack(spacing: 8) {
                        ProgressView().controlSize(.small)
                        Text("Loading versions of \(file.name)…")
                            .font(.callout)
                            .foregroundStyle(.secondary)
                    }
                    .padding(20)
                    .frame(maxWidth: .infinity, alignment: .center)
                }
            }
        }
    }

    private func besideRow(_ beside: PreviousVersions.BesideEntry) -> some View {
        HStack(spacing: 10) {
            Image(systemName: "doc.on.doc")
                .foregroundStyle(.secondary)
                .frame(width: 20)
            VStack(alignment: .leading, spacing: 2) {
                Text("Saved \(Self.formatDate(beside.savedAt))")
                    .font(.callout.weight(.medium))
                Text("\(Self.formatBytes(beside.size)) · Ordinary copy kept beside the file (\(beside.name))")
                    .font(.caption)
                    .foregroundStyle(.secondary)
            }
            Spacer()
            if let localURL = model.localBesideURL(for: beside) {
                Button("Reveal in Finder") {
                    NSWorkspace.shared.activateFileViewerSelecting([localURL])
                }
                .controlSize(.small)
            }
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 9)
    }

    private func versionRow(_ version: PreviousVersions.VersionEntry) -> some View {
        let isRestoring = model.restoringVersionID == version.id
        return HStack(spacing: 10) {
            Image(systemName: "clock.arrow.circlepath")
                .foregroundStyle(Color.accentColor)
                .frame(width: 20)
            VStack(alignment: .leading, spacing: 2) {
                HStack(spacing: 6) {
                    Text("Saved \(Self.formatDate(version.savedAt))")
                        .font(.callout.weight(.medium))
                    if version.waiting {
                        Text("In trash")
                            .font(.caption2.weight(.medium))
                            .padding(.horizontal, 5)
                            .padding(.vertical, 1)
                            .background(Color.secondary.opacity(0.15), in: Capsule())
                            .foregroundStyle(.secondary)
                    }
                }
                Text(versionDetail(version))
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .lineLimit(2)
            }
            Spacer()
            Button {
                model.restore(version)
            } label: {
                if isRestoring {
                    HStack(spacing: 6) {
                        ProgressView().controlSize(.small)
                        Text("Restoring…")
                    }
                } else {
                    Text("Restore as copy")
                }
            }
            .controlSize(.small)
            .disabled(model.restoringVersionID != nil)
            .help("Creates a restored copy beside the file without overwriting the current version.")
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 9)
    }

    private func versionDetail(_ version: PreviousVersions.VersionEntry) -> String {
        var parts = [
            Self.formatBytes(version.size),
            "replaced \(Self.formatDate(version.replacedAt))"
        ]
        if !version.who.isEmpty {
            parts.append("saved by \(version.who)")
        }
        if !version.name.isEmpty {
            parts.append("formerly \(version.name)")
        }
        return parts.joined(separator: " · ")
    }

    // MARK: - Footer

    private var footerBar: some View {
        HStack(spacing: 8) {
            if let url = model.managerURL {
                Text("Manager: \(url.absoluteString)")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
                    .truncationMode(.middle)
                Spacer()
                Button("Open Manager…") {
                    NSWorkspace.shared.open(url)
                }
                .buttonStyle(.borderless)
                .font(.caption)
            } else {
                Text("No Manager configured")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                Spacer()
            }
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 7)
    }

    // MARK: - Formatting helpers

    private static let dateFormatter: DateFormatter = {
        let df = DateFormatter()
        df.dateStyle = .medium
        df.timeStyle = .short
        return df
    }()

    private static func formatDate(_ date: Date) -> String {
        dateFormatter.string(from: date)
    }

    private static func formatBytes(_ bytes: Int64) -> String {
        ByteCountFormatter.string(fromByteCount: max(0, bytes), countStyle: .file)
    }
}
