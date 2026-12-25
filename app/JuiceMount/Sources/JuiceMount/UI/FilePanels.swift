import AppKit

/// The panels in which a person picks a file or a folder.
///
/// macOS looks at every volume of the Mac for such a panel, already when it is made.
/// While the service of our volume stands still, that look does not end, and the whole
/// app hangs with it, wherever the panel starts. So a panel is made only after the
/// volume has answered. scripts/check-volume-paths.py refuses one anywhere else.
@MainActor
enum FilePanels {
    /// `silent` runs in place of the panel when the volume does not answer in two seconds.
    static func open(mountPoint: String, configure: @escaping @MainActor (NSOpenPanel) -> Void,
                     silent: (@MainActor () -> Void)? = nil,
                     chosen: @escaping @MainActor ([URL]) -> Void) {
        VolumePath.whenAnswering(mountPoint) {
            let panel = NSOpenPanel()
            configure(panel)
            // Promote the accessory app to foreground so the modal panel becomes key.
            // Without this, clicks fall through to the app that the person was in.
            NSApp.activate()
            if panel.runModal() == .OK, !panel.urls.isEmpty { chosen(panel.urls) }
        } otherwise: {
            if let silent { silent() } else { sayWhy() }
        }
    }

    static func save(mountPoint: String, configure: @escaping @MainActor (NSSavePanel) -> Void,
                     silent: (@MainActor () -> Void)? = nil,
                     chosen: @escaping @MainActor (URL) -> Void) {
        VolumePath.whenAnswering(mountPoint) {
            let panel = NSSavePanel()
            configure(panel)
            NSApp.activate()
            if panel.runModal() == .OK, let url = panel.url { chosen(url) }
        } otherwise: {
            if let silent { silent() } else { sayWhy() }
        }
    }

    private static func sayWhy() {
        let alert = NSAlert()
        alert.messageText = "The volume does not answer"
        alert.informativeText = "macOS cannot show your folders until it does. Try again when the JuiceMount icon is green."
        alert.alertStyle = .informational
        alert.addButton(withTitle: "OK")
        alert.runModal()
    }
}
