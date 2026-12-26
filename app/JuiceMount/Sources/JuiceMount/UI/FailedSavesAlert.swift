import AppKit

/// Shows the windows that FailedSaves.swift describes.
@MainActor
enum FailedSavesAlert {
    /// Returns the choice of the person; nil when the window went away without one.
    static func ask<Choice>(_ window: FailedSavesWindow<Choice>, style: NSAlert.Style = .warning) -> Choice? {
        let alert = NSAlert()
        alert.messageText = window.title
        alert.informativeText = window.text
        alert.alertStyle = style
        if !window.list.isEmpty { alert.accessoryView = listView(window.list) }
        for button in window.buttons {
            let shown = alert.addButton(withTitle: button.title)
            shown.hasDestructiveAction = button.destructive
        }
        NSApp.activate(ignoringOtherApps: true)
        let index = alert.runModal().rawValue - NSApplication.ModalResponse.alertFirstButtonReturn.rawValue
        return window.buttons.indices.contains(index) ? window.buttons[index].choice : nil
    }

    static func showSaved(_ result: SaveKeptResult?) {
        let done = result?.ok == true && result?.left?.isEmpty != false
        let choice = ask(FailedSaves.savedWindow(result), style: done ? .informational : .warning)
        if choice == .show, let folder = result?.folder {
            NSWorkspace.shared.activateFileViewerSelecting([URL(fileURLWithPath: folder)])
        }
    }

    /// Every line can be read and copied, however many there are.
    private static func listView(_ lines: [String]) -> NSView {
        let height = min(CGFloat(lines.count) * 16 + 12, 180)
        let scroll = NSTextView.scrollableTextView()
        scroll.frame = NSRect(x: 0, y: 0, width: 420, height: height)
        scroll.borderType = .bezelBorder
        if let text = scroll.documentView as? NSTextView {
            text.string = lines.joined(separator: "\n")
            text.isEditable = false
            text.isSelectable = true
            text.font = .systemFont(ofSize: NSFont.smallSystemFontSize)
        }
        return scroll
    }
}
