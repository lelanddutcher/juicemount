import AppKit
import SwiftUI

// A SwiftUI button begins the Quit, as in the menu, and the app waits for an answer
// (.terminateLater) in a panel with a second SwiftUI button, "Cancel Quit". Does that one
// react to a click? The clicks are events of this program for itself; nothing else gets them.
//
//   h          the Quit begins after the click (QuitStart), as in the app: PASS
//   h inside   the Quit begins inside the click, as the menu did: "Cancel Quit" is dead
//
//   swiftc -parse-as-library app/JuiceMount/Sources/JuiceMount/Core/QuitStart.swift \
//     app/JuiceMount/Tests/QuitFromAClickHarness.swift -o <scratch>/h && <scratch>/h
@main
struct QuitFromAClickHarness {
    static func main() {
        let app = NSApplication.shared
        app.setActivationPolicy(.accessory)
        let delegate = ClickDelegate()
        app.delegate = delegate
        Thread.detachNewThread {
            Thread.sleep(forTimeInterval: 8)
            print("FAIL: \(delegate.quitBegan ? "Cancel Quit did not react to \(delegate.clicks) clicks" : "the click on Quit did not arrive")")
            exit(1)
        }
        app.run()
    }
}

/// The app is not the front one here, and its windows take the first click all the same.
final class FirstClickView<Content: View>: NSHostingView<Content> {
    override func acceptsFirstMouse(for event: NSEvent?) -> Bool { true }
}

@MainActor
final class ClickDelegate: NSObject, NSApplicationDelegate {
    nonisolated(unsafe) var quitBegan = false
    nonisolated(unsafe) var clicks = 0
    private var windows: [NSWindow] = []

    func applicationDidFinishLaunching(_ notification: Notification) {
        let inside = CommandLine.arguments.contains("inside")
        let menu = window("Quit") {
            if inside { NSApp.terminate(nil) } else { QuitStart.afterTheClick() }
        }
        every(0.3, times: 1) { self.click(menu) }
    }

    func applicationShouldTerminate(_ sender: NSApplication) -> NSApplication.TerminateReply {
        quitBegan = true
        let panel = window("Cancel Quit") {
            print("PASS: Cancel Quit reacted to a click (click \(self.clicks))")
            exit(0)
        }
        every(0.5, times: 10) {
            self.clicks += 1
            self.click(panel)
        }
        return .terminateLater
    }

    private func window(_ title: String, _ action: @escaping () -> Void) -> NSWindow {
        let rect = NSRect(x: 200, y: 200, width: 240, height: 80)
        let w = NSPanel(contentRect: rect, styleMask: [.titled], backing: .buffered, defer: false)
        w.contentView = FirstClickView(rootView: Button(action: action) {
            Text(title).frame(width: 240, height: 80).contentShape(Rectangle())
        }.buttonStyle(.plain))
        w.isReleasedWhenClosed = false
        w.isFloatingPanel = true
        w.makeKeyAndOrderFront(nil)
        windows.append(w)
        return w
    }

    /// In every mode: the loop of a waiting Quit runs in another one than the app's.
    private func every(_ seconds: TimeInterval, times: Int, _ body: @escaping @MainActor () -> Void) {
        var left = times
        RunLoop.main.add(Timer(timeInterval: seconds, repeats: true) { t in
            MainActor.assumeIsolated { body() }
            left -= 1
            if left == 0 { t.invalidate() }
        }, forMode: .common)
    }

    private func click(_ w: NSWindow) {
        for type in [NSEvent.EventType.leftMouseDown, .leftMouseUp] {
            guard let e = NSEvent.mouseEvent(
                with: type, location: NSPoint(x: 120, y: 40), modifierFlags: [],
                timestamp: ProcessInfo.processInfo.systemUptime, windowNumber: w.windowNumber,
                context: nil, eventNumber: clicks, clickCount: 1, pressure: type == .leftMouseDown ? 1 : 0) else { continue }
            NSApp.postEvent(e, atStart: false)
        }
    }
}
