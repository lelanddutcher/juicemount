import AppKit
import Quartz

/// Bridges QLPreviewPanel into our SwiftUI search window. QLPreviewPanel is a
/// shared singleton — only one panel can be active at a time across the system.
/// We register as its data source whenever it's shown for our URLs.
///
/// Note: this class is NOT @MainActor isolated because QLPreviewPanelDataSource
/// and QLPreviewPanelDelegate methods are nonisolated. We synchronize access to
/// `urls` via a serial queue and ensure all mutations happen on the main thread.
final class QuickLookCoordinator: NSObject, QLPreviewPanelDataSource, QLPreviewPanelDelegate {

    static let shared = QuickLookCoordinator()

    // Mutated only on the main thread; read by QLPreviewPanel callbacks (also main thread).
    private var urls: [URL] = []

    private override init() {
        super.init()
    }

    /// Show the QuickLook panel for the given URLs. Must be called on the main thread.
    @MainActor
    func show(urls: [URL], on mountPoint: String) {
        guard !urls.isEmpty else { return }
        asked += 1
        let mine = asked
        VolumePath.whenAnswering(mountPoint) { [self] in
            if mine == asked { show(urls) } // else a later choice, or hidden since
        }
    }

    @MainActor private var asked = 0

    @MainActor
    private func show(_ urls: [URL]) {
        self.urls = urls

        guard let panel = QLPreviewPanel.shared() else { return }
        panel.dataSource = self
        panel.delegate = self
        panel.reloadData()

        // macOS gives the panel the keyboard a moment later. When the panel
        // closes, the keyboard is back where it was.
        if !panel.isVisible {
            panel.orderFront(nil)
        }
    }

    @MainActor
    var isVisible: Bool {
        QLPreviewPanel.sharedPreviewPanelExists() && QLPreviewPanel.shared().isVisible
    }

    @MainActor
    func hide() {
        asked += 1
        guard isVisible else { return }
        QLPreviewPanel.shared().orderOut(nil)
    }

    // MARK: - QLPreviewPanelDataSource (nonisolated to satisfy ObjC protocol)

    func numberOfPreviewItems(in panel: QLPreviewPanel!) -> Int {
        urls.count
    }

    func previewPanel(_ panel: QLPreviewPanel!, previewItemAt index: Int) -> QLPreviewItem! {
        guard index >= 0 && index < urls.count else { return nil }
        return urls[index] as NSURL
    }

    // MARK: - QLPreviewPanelDelegate

    func previewPanel(_ panel: QLPreviewPanel!, handle event: NSEvent!) -> Bool {
        // The panel has the keyboard: Command-Y closes it as it opened it.
        // Everything else is the panel's own behavior.
        guard event.type == .keyDown,
              event.modifierFlags.intersection(.deviceIndependentFlagsMask) == .command,
              event.charactersIgnoringModifiers == "y" else { return false }
        MainActor.assumeIsolated { hide() }
        return true
    }

    func previewPanel(_ panel: QLPreviewPanel!, sourceFrameOnScreenFor item: QLPreviewItem!) -> NSRect {
        // Returning .zero disables the open/close zoom animation
        return .zero
    }
}
