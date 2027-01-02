import SwiftUI
import AppKit
import Quartz

/// Asset search window — the killer feature. Type to search across the entire
/// JuiceMount filesystem (FTS5 trigram index). ⌘Y previews via QuickLook, and so
/// does Space when the list has the focus. Enter reveals in Finder.
struct SearchWindowView: View {

    @Bindable var server: ServerController

    @State private var query: String = ""
    @State private var results: [NFSBridge.SearchResult] = []
    @State private var selection: Set<NFSBridge.SearchResult.ID> = []
    @State private var isSearching = false
    @State private var lastQuery: String = ""
    @State private var searchTask: Task<Void, Never>?
    @State private var resultLimit: Int = 100
    @State private var scopePath: String = ""
    @State private var scopeFolders: [String] = []

    var body: some View {
        VStack(spacing: 0) {
            searchBar
            Divider()
            scopeBar
            Divider()
            resultsList
            Divider()
            statusBar
        }
        .frame(minWidth: 600, minHeight: 400)
        .background(VisualEffectBackground())
        .task(id: isMounted) {
            // Results and folders belong to the mounted volume: drop them when
            // it goes, read them again when it comes back.
            guard isMounted else {
                scopeFolders = []
                scopePath = ""
                QuickLookCoordinator.shared.hide()
                scheduleSearch(query: query)
                return
            }
            scheduleSearch(query: query)
            // The server runs a moment before the volume is mounted. Reading
            // the volume root can wait on the volume, so not on this thread.
            let mountPoint = server.preferences.mountPoint
            while !Task.isCancelled {
                let folders = await Task.detached {
                    MountTable.isMounted(mountPoint)
                        ? SearchNavigation.scopeFolders(atMountPoint: mountPoint) : nil
                }.value
                if Task.isCancelled { return }
                if let folders {
                    scopeFolders = folders
                    if !folders.contains(scopePath) { scopePath = "" }
                    return
                }
                try? await Task.sleep(for: .milliseconds(500))
            }
        }
        .onExitCommand {
            if QuickLookCoordinator.shared.isVisible {
                QuickLookCoordinator.shared.hide()
            } else {
                query = ""
            }
        }
        .onDisappear {
            // Cancel any in-flight search so it doesn't keep working after close
            searchTask?.cancel()
            searchTask = nil
            QuickLookCoordinator.shared.hide()
        }
    }

    private var isMounted: Bool {
        switch server.state {
        case .running, .syncing, .degraded: return true
        default: return false
        }
    }

    // MARK: - Search bar

    private var searchBar: some View {
        HStack(spacing: 8) {
            Image(systemName: "magnifyingglass")
                .foregroundStyle(.secondary)
                .font(.title3)

            TextField("Search filenames…", text: $query)
                .textFieldStyle(.plain)
                .font(.title3)
                .onChange(of: query) { _, newValue in
                    scheduleSearch(query: newValue)
                }
                .onSubmit {
                    revealSelectionInFinder()
                }
                // The arrows move through the results while the text field
                // keeps the focus, so you can go on typing.
                .onKeyPress(.downArrow) { moveSelection(by: 1) }
                .onKeyPress(.upArrow) { moveSelection(by: -1) }

            if !query.isEmpty {
                Button(action: { query = "" }) {
                    Image(systemName: "xmark.circle.fill")
                        .foregroundStyle(.secondary)
                }
                .buttonStyle(.plain)
            }

            if isSearching {
                ProgressView()
                    .scaleEffect(0.6)
                    .frame(width: 18, height: 18)
            }
        }
        .padding(.horizontal, 16)
        .padding(.vertical, 12)
    }

    // MARK: - Scope

    private var scopeBar: some View {
        HStack(spacing: 6) {
            Text("Scope:")
                .font(.caption)
                .foregroundStyle(.secondary)
            Picker("", selection: $scopePath) {
                Text("Whole library").tag("")
                ForEach(scopeFolders, id: \.self) { folder in
                    Text(folder).tag(folder)
                }
            }
            .pickerStyle(.menu)
            .labelsHidden()
            .frame(width: 200)
            .onChange(of: scopePath) { _, _ in
                scheduleSearch(query: query)
            }

            Spacer()

            Picker("", selection: $resultLimit) {
                Text("50 results").tag(50)
                Text("100 results").tag(100)
                Text("250 results").tag(250)
                Text("1000 results").tag(1000)
            }
            .pickerStyle(.menu)
            .labelsHidden()
            .frame(width: 120)
            .onChange(of: resultLimit) { _, _ in
                scheduleSearch(query: query)
            }
        }
        .padding(.horizontal, 16)
        .padding(.vertical, 6)
    }

    // MARK: - Results

    private var resultsList: some View {
        ScrollViewReader { proxy in
            resultsTable
                .onChange(of: selection) { _, ids in
                    if ids.count == 1, let id = ids.first { proxy.scrollTo(id) }
                    // An open preview follows the selection.
                    if QuickLookCoordinator.shared.isVisible, !ids.isEmpty {
                        QuickLookCoordinator.shared.show(urls: selectedURLs(ids))
                    }
                }
        }
    }

    private var resultsTable: some View {
        Table(of: NFSBridge.SearchResult.self, selection: $selection) {
            TableColumn("Name") { result in
                HStack(spacing: 8) {
                    Image(systemName: iconName(for: result))
                        .foregroundStyle(iconColor(for: result))
                        .frame(width: 18)
                    Text(result.name)
                        .lineLimit(1)
                        .truncationMode(.middle)
                }
            }
            .width(min: 200, ideal: 280)

            TableColumn("Path") { result in
                Text(result.path)
                    .font(.caption.monospaced())
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
                    .truncationMode(.head)
            }
            .width(min: 200, ideal: 320)

            TableColumn("Size") { result in
                Text(result.isDir ? "—" : formatSize(result.size))
                    .font(.caption.monospaced())
                    .foregroundStyle(.secondary)
            }
            .width(80)
        } rows: {
            ForEach(results) { result in
                TableRow(result)
                    .itemProvider(dragProviderFactory(for: result))
            }
        }
        .tableStyle(.inset)
        .contextMenu(forSelectionType: NFSBridge.SearchResult.ID.self) { ids in
            if !ids.isEmpty {
                Button("Open in Finder") { revealInFinder(ids: ids) }
                Button("Quick Look") { quickLook(ids: ids) }
                Button("Copy Path") { copyPath(ids: ids) }
            }
        } primaryAction: { ids in
            // Double-click — reveal in Finder
            revealInFinder(ids: ids)
        }
        .onKeyPress(.space) {
            togglePreview()
            return .handled
        }
    }

    // MARK: - Status bar

    private var statusBar: some View {
        HStack(spacing: 12) {
            if isSearching {
                Text("Searching…")
                    .font(.caption)
                    .foregroundStyle(.secondary)
            } else if !lastQuery.isEmpty {
                Text("\(results.count) result\(results.count == 1 ? "" : "s") for \"\(lastQuery)\"")
                    .font(.caption)
                    .foregroundStyle(.secondary)
            } else if !isMounted {
                Text("The volume is not mounted")
                    .font(.caption)
                    .foregroundStyle(.secondary)
            } else {
                Text("Type to search across \(server.stats.entryCount.formatted()) files")
                    .font(.caption)
                    .foregroundStyle(.secondary)
            }
            Spacer()
            // Space belongs to the text field while you type, so the preview
            // has a shortcut that works from both places.
            Button("⌘Y: preview") { togglePreview() }
                .buttonStyle(.plain)
                .keyboardShortcut("y", modifiers: .command)
                .disabled(selection.isEmpty)
                .font(.caption2)
                .foregroundStyle(.tertiary)
            Text("Drag to Finder / editor")
                .font(.caption2)
                .foregroundStyle(.tertiary)
            Text("↩: show in Finder")
                .font(.caption2)
                .foregroundStyle(.tertiary)
        }
        .padding(.horizontal, 16)
        .padding(.vertical, 8)
    }

    // MARK: - Search debouncing

    private func scheduleSearch(query: String) {
        searchTask?.cancel()
        let q = query.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !q.isEmpty, isMounted else {
            results = []
            selection = []
            lastQuery = ""
            isSearching = false
            return
        }
        isSearching = true
        searchTask = Task {
            // Debounce 150ms — small enough to feel instant, large enough to skip mid-typing
            try? await Task.sleep(for: .milliseconds(150))
            if Task.isCancelled { return }
            let r = await server.search(q, limit: resultLimit, parentPath: scopePath)
            if Task.isCancelled { return }
            await MainActor.run {
                self.results = r
                self.lastQuery = q
                self.isSearching = false
                // Auto-select first result so the preview works immediately
                if let first = r.first {
                    self.selection = [first.id]
                }
            }
        }
    }

    // MARK: - Actions

    private func selectedResults(_ ids: Set<NFSBridge.SearchResult.ID>) -> [NFSBridge.SearchResult] {
        results.filter { ids.contains($0.id) }
    }

    private func revealInFinder(ids: Set<NFSBridge.SearchResult.ID>) {
        let urls = selectedResults(ids).compactMap { fileURL(for: $0) }
        if urls.isEmpty { return }
        if urls.count == 1 {
            NSWorkspace.shared.activateFileViewerSelecting(urls)
        } else {
            // For multiple selections, open Finder windows for each unique parent dir
            // (better UX than 10 windows is to just reveal them)
            NSWorkspace.shared.activateFileViewerSelecting(urls)
        }
    }

    private func moveSelection(by step: Int) -> KeyPress.Result {
        guard let id = SearchNavigation.next(ids: results.map(\.id), selection: selection, step: step) else {
            return .ignored
        }
        selection = [id]
        return .handled
    }

    private func revealSelectionInFinder() {
        revealInFinder(ids: selection)
    }

    private func selectedURLs(_ ids: Set<NFSBridge.SearchResult.ID>) -> [URL] {
        selectedResults(ids).compactMap { fileURL(for: $0) }
    }

    private func quickLook(ids: Set<NFSBridge.SearchResult.ID>) {
        QuickLookCoordinator.shared.show(urls: selectedURLs(ids))
    }

    private func togglePreview() {
        if QuickLookCoordinator.shared.isVisible {
            QuickLookCoordinator.shared.hide()
        } else {
            quickLook(ids: selection)
        }
    }

    private func copyPath(ids: Set<NFSBridge.SearchResult.ID>) {
        let paths = selectedResults(ids).map { fileURL(for: $0)?.path ?? $0.path }
        let pb = NSPasteboard.general
        pb.clearContents()
        pb.setString(paths.joined(separator: "\n"), forType: .string)
    }

    private func dragProviderFactory(for result: NFSBridge.SearchResult) -> () -> NSItemProvider? {
        let url = fileURL(for: result)
        let name = result.name
        return {
            guard let url else { return nil }
            return SearchNavigation.dragItemProvider(for: url, suggestedName: name)
        }
    }

    private func fileURL(for result: NFSBridge.SearchResult) -> URL? {
        SearchNavigation.fileURL(
            mountPoint: server.preferences.mountPoint,
            relativePath: result.path,
            isDirectory: result.isDir
        )
    }

    // MARK: - Display helpers

    private func iconName(for result: NFSBridge.SearchResult) -> String {
        if result.isDir { return "folder.fill" }
        let ext = (result.name as NSString).pathExtension.lowercased()
        switch ext {
        case "mov", "mp4", "m4v", "avi", "mkv", "r3d", "braw":
            return "film.fill"
        case "wav", "mp3", "aif", "aiff", "m4a", "flac":
            return "waveform"
        case "jpg", "jpeg", "png", "tif", "tiff", "raw", "cr2", "nef":
            return "photo.fill"
        case "psd", "ai":
            return "paintbrush.fill"
        case "prproj", "drp", "fcpxml", "aaf":
            return "film.stack.fill"
        case "cube", "lut", "look":
            return "swatchpalette.fill"
        case "pdf":
            return "doc.fill"
        case "txt", "md", "rtf":
            return "doc.text.fill"
        default:
            return "doc.fill"
        }
    }

    private func iconColor(for result: NFSBridge.SearchResult) -> Color {
        if result.isDir { return .blue }
        let ext = (result.name as NSString).pathExtension.lowercased()
        switch ext {
        case "mov", "mp4", "m4v", "avi", "mkv", "r3d", "braw":  return .purple
        case "wav", "mp3", "aif", "aiff", "m4a", "flac":         return .orange
        case "jpg", "jpeg", "png", "tif", "tiff", "raw":         return .pink
        case "cube", "lut", "look":                              return .green
        case "prproj", "drp", "fcpxml", "aaf":                   return .indigo
        default:                                                 return .secondary
        }
    }

    private func formatSize(_ bytes: Int64) -> String {
        ByteCountFormatter.string(fromByteCount: bytes, countStyle: .file)
    }
}

// MARK: - Visual effect background

struct VisualEffectBackground: NSViewRepresentable {
    func makeNSView(context: Context) -> NSVisualEffectView {
        let view = NSVisualEffectView()
        view.material = .underWindowBackground
        view.blendingMode = .behindWindow
        view.state = .active
        return view
    }
    func updateNSView(_ nsView: NSVisualEffectView, context: Context) {}
}
