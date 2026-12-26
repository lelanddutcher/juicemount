import AppKit
import Foundation

/// The one way to make a URL or a name from a path that can be on the volume.
///
/// `URL(fileURLWithPath:)` without `isDirectory:`, and `appendingPathComponent(_:)`
/// without it, ask the file system whether the path is a folder. A volume whose
/// service stands still does not answer that, and on the main thread the menu then
/// hangs with it: one pinned folder was enough. scripts/check-volume-paths.py
/// refuses such calls in the whole app.
enum VolumePath {
    /// The last part of the path, from its text alone.
    static func name(_ path: String) -> String {
        (path as NSString).lastPathComponent
    }

    static func url(_ path: String, isDirectory: Bool) -> URL {
        URL(fileURLWithPath: path, isDirectory: isDirectory)
    }

    /// Finder and Quick Look read the volume themselves, some of it inside this
    /// process. So the volume must first answer, on another thread. False after two
    /// seconds of silence. Only one question runs at a time, so one that finds an
    /// earlier question asks again until then.
    static func answers(_ mountPoint: String, within seconds: TimeInterval = 2,
                        probe: (String, TimeInterval) async -> PermissionClassifier.VolumeOpenOutcome = {
                            await VolumeAccessProbe.probe(path: $0, timeout: $1)
                        }) async -> Bool {
        let end = Date().addingTimeInterval(seconds)
        while true {
            let left = end.timeIntervalSinceNow
            if left <= 0 { return false }
            if case .timedOut = await probe(mountPoint, left) {
                try? await Task.sleep(for: .milliseconds(30))
            } else {
                return true
            }
        }
    }

    /// Finder shows the volume or a file on it. The call itself can ask the volume.
    static func open(_ url: URL) {
        DispatchQueue.global(qos: .userInitiated).async { NSWorkspace.shared.open(url) }
    }

    static func reveal(_ urls: [URL]) {
        DispatchQueue.global(qos: .userInitiated).async { NSWorkspace.shared.activateFileViewerSelecting(urls) }
    }

    /// Work for the main thread that uses the volume: it runs when the volume has
    /// answered, and `otherwise` runs when it has not. Another window of the app can keep
    /// the main thread busy for minutes. An answer from before that says nothing any more,
    /// so the volume is asked again.
    static func whenAnswering(_ mountPoint: String, _ work: @escaping @MainActor () -> Void,
                              otherwise: @escaping @MainActor () -> Void = {}) {
        Task.detached {
            let there = await answers(mountPoint)
            let answered = DispatchTime.now()
            MainLoop.run {
                if !there {
                    otherwise()
                } else if DispatchTime.now() > answered + 1 {
                    whenAnswering(mountPoint, work, otherwise: otherwise)
                } else {
                    work()
                }
            }
        }
    }
}
