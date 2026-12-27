import AppKit

/// Quit from the menu.
///
/// While Quit waits for the person's answer (`.terminateLater`), AppKit runs an event loop of
/// its own inside `terminate`. Called from the action of a SwiftUI button, that loop runs
/// inside the click. The click does not end, and no other SwiftUI button reacts: "Cancel Quit"
/// was dead, and the countdown went on to the forced eject.
///
/// A timer begins the Quit after the click. Not DispatchQueue.main: the loop would then hold
/// the main queue, and every @MainActor task with it (QuitCountdownTerminateLaterHarness).
@MainActor
enum QuitStart {
    static func afterTheClick() {
        RunLoop.main.add(Timer(timeInterval: 0.01, repeats: false) { _ in
            MainActor.assumeIsolated { NSApp.terminate(nil) }
        }, forMode: .default)
    }
}
