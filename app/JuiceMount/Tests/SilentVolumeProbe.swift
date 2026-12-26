import AppKit
import SwiftUI

/// VolumePath on a real volume whose server is suspended (TestTheMenuOnASilentVolume
/// in cmd/juicemount-mount-probe). Every name is new: macOS answers for one that it
/// knows without asking the volume, and also opens the top folder that way.
@main
struct SilentVolumeProbe {
    @MainActor static var longest = 0.0
    @MainActor static var last = Date()
    @MainActor static var failures = 0

    @MainActor static func check(_ ok: Bool, _ what: String) {
        print("\(ok ? "ok  " : "FAIL") \(what)")
        if !ok { failures += 1 }
    }

    @MainActor static func fast(_ what: String, _ work: () -> Void) {
        let began = Date()
        work()
        let took = Date().timeIntervalSince(began)
        check(took < 0.5, "\(what): \(String(format: "%.3f", took)) s")
    }

    @MainActor static func spin(_ seconds: TimeInterval, until: () -> Bool = { false }) {
        let end = Date() + seconds
        while Date() < end, !until() { _ = RunLoop.main.run(mode: .default, before: Date() + 0.02) }
    }

    @MainActor static func row(_ name: String, _ help: String) {
        let host = NSHostingView(rootView: HStack {
            Text(name).lineLimit(1)
            Button("x") {}.help(help)
        })
        host.frame = NSRect(x: 0, y: 0, width: 340, height: 40)
        host.layoutSubtreeIfNeeded()
    }

    @MainActor
    static func main() {
        setbuf(stdout, nil)
        let mount = CommandLine.arguments[1], silent = CommandLine.arguments[2] == "silent"
        if CommandLine.arguments[2] == "panel" { // a process of its own: a panel hangs the main thread
            _ = NSApplication.shared
            let panel = NSOpenPanel()
            print("made", panel.canChooseFiles)
            exit(0)
        }
        let fresh = { mount + "/" + UUID().uuidString }
        // A main thread that hangs ends the probe.
        Thread.detachNewThread { sleep(45); print("FAIL the main thread hangs"); exit(1) }

        // The call that the menu made. When it no longer hangs, this probe proves nothing.
        let old = DispatchSemaphore(value: 0)
        let path = fresh()
        Thread.detachNewThread { _ = URL(fileURLWithPath: path).lastPathComponent; old.signal() }
        check((old.wait(timeout: .now() + 3) == .timedOut) == silent, "URL(fileURLWithPath:) hangs: \(silent)")

        fast("name") { check(!VolumePath.name(fresh()).isEmpty, "a name") }
        check(VolumePath.name("/a/b c.mov") == "b c.mov" && VolumePath.name("/a/dir/") == "dir" && VolumePath.name("") == "", "names from text")
        for folder in [true, false] {
            fast("url, folder \(folder)") {
                let url = VolumePath.url(fresh(), isDirectory: folder)
                check(url.hasDirectoryPath == folder && url.path.hasPrefix(mount), "a url")
            }
        }
        // SwiftUI takes most of a second to start on a busy Mac, so a row without a
        // path comes first.
        row("start", "start")
        fast("a row of the menu") {
            let p = fresh()
            row(VolumePath.name(p), "Un-pin \(VolumePath.name(p))")
        }

        let ticks = MainLoop.every(0.02) {
            longest = max(longest, Date().timeIntervalSince(last))
            last = Date()
        }
        last = Date()
        var work = 0, otherwise = 0
        let began = Date()
        fast("10 questions") {
            for _ in 0..<10 { VolumePath.whenAnswering(mount) { work += 1 } otherwise: { otherwise += 1 } }
        }
        spin(6) { work + otherwise == 10 }
        let took = Date().timeIntervalSince(began)
        check(silent ? otherwise == 10 : work == 10, "answers: \(work) yes, \(otherwise) no after \(String(format: "%.1f", took)) s")
        check(took < 4, "in time")

        // Another window of the app holds the main thread: the answer is old by then.
        if !silent {
            var done = 0
            let before = VolumeAccessProbe.opensStarted
            VolumePath.whenAnswering(mount) { done += 1 }
            sleep(2)
            last = Date()
            spin(4) { done == 1 }
            check(done == 1 && VolumeAccessProbe.opensStarted >= before + 2,
                  "an old answer is asked for again: \(VolumeAccessProbe.opensStarted - before) questions, \(done) times the work")
        }

        // Pin Folder and Export Diagnostics hung here: a panel looks at every volume.
        let maker = Process()
        maker.executableURL = URL(fileURLWithPath: CommandLine.arguments[0], isDirectory: false)
        maker.arguments = [mount, "panel"]
        try? maker.run()
        spin(8) { !maker.isRunning }
        let panelHung = maker.isRunning
        if panelHung { kill(maker.processIdentifier, SIGKILL) }
        print("note a plain panel hangs: \(panelHung)")
        if silent {
            var instead = 0, panels = 0
            let asked = Date()
            fast("a panel while the volume is silent") {
                FilePanels.open(mountPoint: mount) { _ in panels += 1 } silent: { instead += 1 } chosen: { _ in }
                FilePanels.save(mountPoint: mount) { _ in panels += 1 } silent: { instead += 1 } chosen: { _ in }
            }
            spin(6) { instead == 2 }
            check(instead == 2 && panels == 0, "no panel, the other way \(instead) of 2 times")
            check(Date().timeIntervalSince(asked) < 4, "the other way in time")
        }
        check(longest < 0.5, "the main thread stood still for at most \(String(format: "%.2f", longest)) s")
        ticks.invalidate()
        exit(failures == 0 ? 0 : 1)
    }
}
