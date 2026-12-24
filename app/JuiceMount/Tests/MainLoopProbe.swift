import Foundation

/// MainLoop must run while a block of the main queue turns the run loop, as
/// NSAlert.runModal does. A Task on the main actor does not, which is the reason
/// for MainLoop: if this ever changes, the probe says so.
@main
struct MainLoopProbe {
    @MainActor static var ticks = 0
    @MainActor static var ran = false
    @MainActor static var taskRan = false

    @MainActor
    static func main() {
        var failures = 0
        func check(_ ok: Bool, _ what: String) {
            if !ok { failures += 1; print("FAIL: \(what)") }
        }
        let timer = MainLoop.every(0.05) { ticks += 1 }
        check(ticks == 0, "the first tick comes after the call")
        var done = false
        DispatchQueue.main.async {
            MainActor.assumeIsolated {
                DispatchQueue.global().async {
                    MainLoop.run { ran = true }
                    Task { @MainActor in taskRan = true }
                }
                let before = ticks, end = Date() + 1
                while Date() < end { _ = RunLoop.main.run(mode: .default, before: Date() + 0.05) }
                check(ran, "a block runs while the main queue waits")
                check(ticks > before + 3, "the timer fires while the main queue waits: \(ticks - before)")
                check(!taskRan, "a task on the main actor waits for the main queue")
                done = true
            }
        }
        let limit = Date() + 10
        while !(done && taskRan), Date() < limit { _ = RunLoop.main.run(mode: .default, before: Date() + 0.05) }
        check(done && taskRan, "the main queue goes on afterwards")
        timer.invalidate()
        if failures > 0 { exit(1) }
        print("PASS: main loop")
    }
}
