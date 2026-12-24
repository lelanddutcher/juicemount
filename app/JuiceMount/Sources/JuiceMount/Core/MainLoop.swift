import Foundation

/// Work on the main thread that also runs while a message of JuiceMount waits
/// for a click.
///
/// Such a message (NSAlert.runModal) turns the main run loop itself. When it was
/// opened from a block of the main queue, that queue waits behind it, and with it
/// every `Task { @MainActor }`: the menu then shows an old state until the click.
/// A timer in the default mode does not fire either. The run loop does take its
/// own blocks and the timers in the common modes.
enum MainLoop {
    static func run(_ work: @escaping @MainActor () -> Void) {
        RunLoop.main.perform(inModes: [.common]) {
            MainActor.assumeIsolated { work() }
        }
        #if canImport(Darwin)
        CFRunLoopWakeUp(CFRunLoopGetMain())
        #endif
    }

    /// The first run comes at once, but not inside this call.
    @MainActor
    static func every(_ seconds: TimeInterval, _ work: @escaping @MainActor () -> Void) -> Timer {
        let timer = Timer(fire: Date(), interval: seconds, repeats: true) { _ in
            MainActor.assumeIsolated { work() }
        }
        RunLoop.main.add(timer, forMode: .common)
        return timer
    }
}
