import Foundation
import AppKit
import os.log

/// Bundles the artifacts a support engineer needs to triage a JuiceMount
/// install into a single zip: app + JuiceFS logs, control-plane snapshots,
/// our own plug-ins, mount/df state, and a small system summary.
/// Best-effort: every step is wrapped so one failing tool doesn't torpedo
/// the whole export. Failures are recorded in `errors.txt` inside the zip.
/// The steps run side by side and each one has a time limit, so the export
/// ends within 60 s. No step asks the volume anything.
///
/// Usage:
///     let exporter = DiagnosticsExporter()
///     try await exporter.export(to: destinationURL)
///
/// The destination URL is the user-chosen save location (e.g. a `.zip`
/// path on Desktop). All work runs off the main actor.
public final class DiagnosticsExporter {

    private let log = Logger(subsystem: "com.juicemount.app",
                             category: "DiagnosticsExporter")

    /// Control-plane address for the HTTP snapshots (/health, /spool, …).
    /// Review 3b BUG 2: this was hardcoded to 127.0.0.1:11050, so a custom
    /// metrics address silently produced diagnostics bundles MISSING every
    /// control-plane snapshot — exactly the configs where support needs them.
    /// Callers pass preferences.metricsAddr (captured on MainActor).
    private let metricsAddr: String

    /// Test/diagnostics-exporter-canary.swift puts stand-ins here: the path of a
    /// tool to the file that runs in its place.
    var toolStandIns: [String: String] = [:]

    public init(metricsAddr: String = "127.0.0.1:11050") {
        self.metricsAddr = metricsAddr
    }

    public enum ExportError: Error {
        case stagingFailed(String)
        case zipFailed(String)
    }

    /// Gathers diagnostics into a temp staging directory, zips with `ditto`,
    /// then moves the zip to `destination`. Runs entirely off the main
    /// actor. Tools/files that are missing are recorded in `errors.txt`
    /// inside the bundle but do not stop the export.
    public func export(to destination: URL) async throws {
        try await Task.detached(priority: .userInitiated) { [self] in
            try performExport(to: destination)
        }.value
    }

    // MARK: - Implementation

    private func performExport(to destination: URL) throws {
        let fm = FileManager.default
        var errors: [String] = []

        // 1. Create staging dir
        let stageName = "JuiceMount-diagnostics-\(Self.timestamp())"
        let scratch = AppIsolation.active.map { URL(fileURLWithPath: $0.child("tmp"), isDirectory: true) }
            ?? fm.temporaryDirectory
        let stageRoot = scratch.appendingPathComponent(stageName)
        do {
            try fm.createDirectory(at: stageRoot,
                                   withIntermediateDirectories: true)
        } catch {
            throw ExportError.stagingFailed(error.localizedDescription)
        }
        defer {
            try? fm.removeItem(at: stageRoot)
        }

        // 2. Collect each artifact. Each helper records its own error
        //    into `errors` rather than throwing. Side by side: one step that
        //    hangs costs its own limit and no more.
        var collectors: [(inout [String]) -> Void] = [
            { self.collectAppLog(into: stageRoot, errors: &$0) },
            { self.collectJuiceFSLog(into: stageRoot, errors: &$0) },
            { self.collectPlugins(into: stageRoot, errors: &$0) },
            { self.collectVolumes(into: stageRoot, errors: &$0) },
            { self.collectCommand([Self.nfsstatTool(exists: FileManager.default.isExecutableFile(atPath:)), "-m"],
                                  file: "nfsstat.txt", into: stageRoot, errors: &$0) },
            { self.collectHelperLog(into: stageRoot, errors: &$0) },
            { self.collectSystemInfo(into: stageRoot, errors: &$0) },
        ]
        // /spool is the write spool's live state (pending, in progress, drain
        // queue): the drain backlog beside the COMMIT/JUKEBOX lines of the log.
        for (path, file) in [("/metrics", "metrics.json"), ("/cache-status", "cache-status.json"),
                             ("/spool", "spool.json")] {
            collectors.append { self.collectHTTPSnapshot(path: path, file: file, into: stageRoot, errors: &$0) }
        }
        let group = DispatchGroup()
        let lock = NSLock()
        var found = [[String]](repeating: [], count: collectors.count)
        for (index, collect) in collectors.enumerated() {
            // A queue of its own: each step blocks while it waits.
            DispatchQueue(label: "diag.collect.\(index)").async(group: group) {
                var own: [String] = []
                collect(&own)
                lock.lock()
                found[index] = own
                lock.unlock()
            }
        }
        group.wait()
        errors += found.flatMap { $0 }

        // Write any errors.txt last so it captures everything above.
        if !errors.isEmpty {
            let errorsURL = stageRoot.appendingPathComponent("errors.txt")
            let body = errors.joined(separator: "\n")
            try? writeRedacted(body, to: errorsURL, maxBytes: 64 * 1024)
        }

        // 3. Zip via ditto. -c create, -k keep PKZip format,
        //    --keepParent preserves the top-level folder inside the zip
        //    so unzipping yields one tidy directory.
        let tmpZip = scratch
            .appendingPathComponent("\(stageName).zip")
        try? fm.removeItem(at: tmpZip)

        let dittoResult = runProcess(launchPath: "/usr/bin/ditto",
                                     args: ["-c", "-k", "--keepParent",
                                            stageRoot.path, tmpZip.path],
                                     timeout: 15)
        if dittoResult.exitCode != 0 {
            throw ExportError.zipFailed(
                "ditto exit=\(dittoResult.exitCode): \(dittoResult.stderr)"
            )
        }

        // 4. Move zip to destination. If a file already exists there,
        //    replace it so the user's "Save" intent wins.
        if fm.fileExists(atPath: destination.path) {
            try? fm.removeItem(at: destination)
        }
        do {
            try fm.moveItem(at: tmpZip, to: destination)
        } catch {
            // Fallback: copy + remove (handles cross-volume moves).
            try fm.copyItem(at: tmpZip, to: destination)
            try? fm.removeItem(at: tmpZip)
        }

        log.info("Diagnostics exported to \(destination.path, privacy: .private)")
    }

    // MARK: - Collectors

    private func collectAppLog(into stage: URL, errors: inout [String]) {
        let logDir = AppIsolation.active.map { URL(fileURLWithPath: $0.child("logs")) }
            ?? FileManager.default.homeDirectoryForCurrentUser
                .appendingPathComponent("Library/Logs/JuiceMount")
        let logURL = logDir.appendingPathComponent("juicemount.log")
        let dest = stage.appendingPathComponent("juicemount.log")
        do {
            try copyRedactedLog(of: logURL, to: dest, maxBytes: 5 * 1024 * 1024)
        } catch {
            errors.append("juicemount.log: \(error.localizedDescription)")
        }
        for i in 1...5 {
            let backup = logDir.appendingPathComponent("juicemount.log.\(i)")
            guard FileManager.default.fileExists(atPath: backup.path) else { continue }
            let backupDest = stage.appendingPathComponent("juicemount.log.\(i)")
            do {
                try copyRedactedLog(of: backup, to: backupDest,
                                     maxBytes: 1 * 1024 * 1024)
            } catch {
                errors.append("juicemount.log.\(i): \(error.localizedDescription)")
            }
        }
    }

    private func collectJuiceFSLog(into stage: URL, errors: inout [String]) {
        let logURL = AppIsolation.active.map { URL(fileURLWithPath: $0.child(".juicefs/juicefs.log")) }
            ?? FileManager.default.homeDirectoryForCurrentUser
                .appendingPathComponent(".juicefs/juicefs.log")
        let dest = stage.appendingPathComponent("juicefs.log")
        guard FileManager.default.fileExists(atPath: logURL.path) else {
            // Not an error — JuiceFS log just doesn't exist on this host
            // (e.g. never started). Record a sentinel for clarity.
            try? "(juicefs.log not present at \(logURL.path))\n"
                .write(to: dest, atomically: true, encoding: .utf8)
            return
        }
        do {
            try copyRedactedLog(of: logURL, to: dest, maxBytes: 1 * 1024 * 1024)
        } catch {
            errors.append("juicefs.log: \(error.localizedDescription)")
        }
    }

    private func collectHTTPSnapshot(path: String,
                                     file: String,
                                     into stage: URL,
                                     errors: inout [String]) {
        let dest = stage.appendingPathComponent(file)
        guard let url = URL(string: "http://\(metricsAddr)\(path)") else {
            errors.append("\(file): bad URL")
            return
        }
        var req = URLRequest(url: url)
        req.timeoutInterval = 5
        let capture = RequestCapture()
        let sem = DispatchSemaphore(value: 0)
        let task = URLSession.shared.dataTask(with: req) { d, _, e in
            capture.set(data: d, error: e)
            sem.signal()
        }
        task.resume()
        // Wait up to 6s for the request to complete (URLSession honors the
        // 5s timeout above; this is a safety net for the semaphore wait).
        let completed = sem.wait(timeout: .now() + 6) == .success
        if !completed { task.cancel() }
        guard completed else {
            errors.append("\(file): timed out")
            try? "(no response within 6s)\n"
                .write(to: dest, atomically: true, encoding: .utf8)
            return
        }
        let (data, err) = capture.snapshot()
        if let err {
            errors.append("\(file): \(err.localizedDescription)")
            try? writeRedacted("(metrics endpoint unreachable: \(err.localizedDescription))\n",
                               to: dest, maxBytes: 1 * 1024 * 1024)
            return
        }
        guard let data else {
            errors.append("\(file): no data and no error")
            try? "(no response within 6s)\n"
                .write(to: dest, atomically: true, encoding: .utf8)
            return
        }
        guard data.count <= 1 * 1024 * 1024 else {
            errors.append("\(file): response exceeded 1 MiB limit")
            try? "(response omitted: exceeded 1 MiB limit)\n"
                .write(to: dest, atomically: true, encoding: .utf8)
            return
        }
        do {
            let body = String(decoding: data, as: UTF8.self)
            try writeRedacted(body, to: dest, maxBytes: 1 * 1024 * 1024)
        } catch {
            errors.append("\(file): write failed: \(error.localizedDescription)")
        }
    }

    /// Only our own plug-ins. The others are the person's business, and their
    /// names alone made the marker rules leave the whole list out.
    private func collectPlugins(into stage: URL, errors: inout [String]) {
        let result = runProcess(launchPath: "/usr/bin/pluginkit", args: ["-m"], timeout: 10)
        if result.exitCode != 0 { errors.append("pluginkit.txt: exit=\(result.exitCode)") }
        // No list is not a list of none.
        let list = result.exitCode != 0 && result.stdout.isEmpty ? "(pluginkit did not answer)\n" : Self.ownPlugins(result.stdout)
        try? writeRedacted(list,
                           to: stage.appendingPathComponent("pluginkit.txt"), maxBytes: 1 * 1024 * 1024)
    }

    static func ownPlugins(_ listing: String) -> String {
        let lines = listing.split(separator: "\n").map(String.init)
            .filter { !$0.trimmingCharacters(in: .whitespaces).isEmpty }
        // "+    com.example.name(1.0)": the first character is the user's choice.
        let own = lines.filter { line in
            let id = line.drop { " \t+-!=?".contains($0) }
            return id.hasPrefix("com.juicemount.") || id.hasPrefix("com.lelanddutcher.")
        }
        return (own + ["(\(lines.count - own.count) other plug-ins of this Mac are not listed)"])
            .joined(separator: "\n") + "\n"
    }

    /// macOS has nfsstat in /usr/bin. The old place stays as a second try.
    static func nfsstatTool(exists: (String) -> Bool) -> String {
        ["/usr/bin/nfsstat", "/usr/sbin/nfsstat"].first(where: exists) ?? "/usr/bin/nfsstat"
    }

    /// mount.txt and df.txt. Neither asks a volume: `mount` reads the list the
    /// kernel holds, and `df -n` the figures the kernel already has, so a dead
    /// volume cannot stop the export.
    private func collectVolumes(into stage: URL, errors: inout [String]) {
        let mounts = runProcess(launchPath: "/sbin/mount", args: [], timeout: 5)
        if mounts.exitCode != 0 {
            errors.append("mount: exit=\(mounts.exitCode) \(mounts.stderr)")
        }
        let report = Self.mountReport(mounts.stdout)
        let listed = mounts.exitCode != 0 && mounts.stdout.isEmpty ? "(mount did not answer)\n" : report.text
        try? writeRedacted(listed, to: stage.appendingPathComponent("mount.txt"), maxBytes: 1 * 1024 * 1024)
        let df = runProcess(launchPath: "/bin/df", args: ["-h", "-n"], timeout: 5)
        if df.exitCode != 0 && df.stdout.isEmpty {
            errors.append("df.txt: exit=\(df.exitCode) \(df.stderr)")
        }
        try? writeRedacted(Self.dfReport(df.stdout, mountPoints: ["/"] + report.ownMountPoints),
                           to: stage.appendingPathComponent("df.txt"), maxBytes: 1 * 1024 * 1024)
    }

    /// Lines of `mount`: "source on /path (type, options)". Every NFS and FUSE
    /// volume and every one served by this Mac; of the others only the number.
    /// Each line stands alone, so a line with a marker goes and the others stay.
    static func mountReport(_ listing: String) -> (text: String, ownMountPoints: [String]) {
        var shown: [String] = []
        var own: [String] = []
        var others = 0
        var unsafe = 0
        for line in listing.split(separator: "\n").map(String.init) {
            guard let on = line.range(of: " on "),
                  let open = line.range(of: " (", options: .backwards), on.upperBound <= open.lowerBound else {
                others += 1
                continue
            }
            var source = String(line[..<on.lowerBound])
            let type = line[open.upperBound...].prefix { $0 != "," && $0 != ")" }
            // "//user@host/share": the account name is not needed.
            if source.hasPrefix("//"), let at = source.range(of: "@", options: .backwards) {
                source = "//" + source[at.upperBound...]
            }
            let host = source.hasPrefix("//") ? source.dropFirst(2) : source[...]
            let thisMac = ["127.0.0.1", "localhost", "[::1]"].contains { name in
                host == name || host.hasPrefix(name + ":") || host.hasPrefix(name + "/")
            }
            guard thisMac || ["nfs", "macfuse", "osxfuse", "fusefs"].contains(String(type)) else {
                others += 1
                continue
            }
            let entry = source + line[on.lowerBound...]
            guard !CredentialMarkers.found(in: entry) else {
                unsafe += 1
                continue
            }
            shown.append(entry)
            let name = entry.lowercased()
            if thisMac || name.contains("juicefs") || name.contains("juicemount") {
                own.append(String(line[on.upperBound..<open.lowerBound]))
            }
        }
        var text = shown.isEmpty ? "(no NFS or FUSE volume is mounted)\n" : shown.joined(separator: "\n") + "\n"
        text += "(\(others) other volumes are not listed)\n"
        if unsafe > 0 { text += "(\(unsafe) lines left out: a word in them could belong to a login)\n" }
        return (text, own)
    }

    static func dfReport(_ listing: String, mountPoints: [String]) -> String {
        let lines = listing.split(separator: "\n").map(String.init)
        let rows = lines.dropFirst().filter { line in
            mountPoints.contains { line.hasSuffix(" " + $0) } && !CredentialMarkers.found(in: line)
        }
        return (lines.prefix(1) + rows).joined(separator: "\n") + "\n"
    }

    private func collectCommand(_ argv: [String],
                                file: String,
                                into stage: URL,
                                errors: inout [String]) {
        precondition(!argv.isEmpty)
        let dest = stage.appendingPathComponent(file)
        let result = runProcess(launchPath: argv[0],
                                args: Array(argv.dropFirst()),
                                timeout: 10)
        if result.exitCode != 0 && result.stdout.isEmpty {
            errors.append("\(file): exit=\(result.exitCode) \(result.stderr)")
        }
        try? writeRedacted(result.stdout, to: dest, maxBytes: 1 * 1024 * 1024)
    }

    private func collectHelperLog(into stage: URL, errors: inout [String]) {
        let result = runProcess(launchPath: HelperLog.command[0],
                                args: Array(HelperLog.command.dropFirst()), timeout: 35)
        if result.exitCode != 0 { errors.append("eject-helper.log: exit=\(result.exitCode)") }
        let body = HelperLog.report(stdout: result.stdout, stderr: result.stderr,
                                    exitCode: result.exitCode, isUnsafe: { CredentialMarkers.found(in: $0) })
        try? writeRedacted(body, to: stage.appendingPathComponent("eject-helper.log"), maxBytes: 1 * 1024 * 1024)
    }

    private func collectSystemInfo(into stage: URL, errors: inout [String]) {
        let dest = stage.appendingPathComponent("system.txt")
        var lines: [String] = []

        // macOS version
        let sw = runProcess(launchPath: "/usr/bin/sw_vers",
                            args: [],
                            timeout: 5)
        lines.append("=== sw_vers ===")
        lines.append(sw.stdout.trimmingCharacters(in: .whitespacesAndNewlines))

        // App version from bundle
        let info = Bundle.main.infoDictionary
        let appVersion = info?["CFBundleShortVersionString"] as? String ?? "(unknown)"
        let appBuild = info?["CFBundleVersion"] as? String ?? "(unknown)"
        lines.append("")
        lines.append("=== app ===")
        lines.append("CFBundleShortVersionString: \(appVersion)")
        lines.append("CFBundleVersion: \(appBuild)")
        lines.append("CFBundleIdentifier: \(Bundle.main.bundleIdentifier ?? "(none)")")

        // Date
        let iso = ISO8601DateFormatter()
        iso.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        lines.append("")
        lines.append("=== date ===")
        lines.append(iso.string(from: Date()))

        // Anonymized hostname — show only the suffix length, hash the value.
        var name = [CChar](repeating: 0, count: 256)
        gethostname(&name, name.count - 1)
        let host = String(cString: name)
        let hash = String(format: "%08x", abs(host.hashValue))
        lines.append("")
        lines.append("=== host (anonymized) ===")
        lines.append("hostname_hash: \(hash)")
        lines.append("hostname_length: \(host.count)")

        // PIDs
        lines.append("")
        lines.append("=== processes ===")
        let jmPids = pgrep("JuiceMount")
        let jfsPids = pgrep("juicefs")
        lines.append("JuiceMount pids: \(jmPids.joined(separator: ", "))")
        lines.append("juicefs pid count: \(jfsPids.count)")
        lines.append("juicefs pids: \(jfsPids.joined(separator: ", "))")

        // ProcessInfo basics
        lines.append("")
        lines.append("=== ProcessInfo ===")
        lines.append("os: \(ProcessInfo.processInfo.operatingSystemVersionString)")
        lines.append("activeProcessorCount: \(ProcessInfo.processInfo.activeProcessorCount)")
        lines.append("physicalMemory: \(ProcessInfo.processInfo.physicalMemory) bytes")

        let body = lines.joined(separator: "\n") + "\n"
        do {
            try writeRedacted(body, to: dest, maxBytes: 1 * 1024 * 1024)
        } catch {
            errors.append("system.txt: \(error.localizedDescription)")
        }
    }

    // MARK: - Helpers

    private func pgrep(_ name: String) -> [String] {
        let result = runProcess(launchPath: "/usr/bin/pgrep",
                                args: ["-x", name],
                                timeout: 3)
        return result.stdout
            .split(separator: "\n", omittingEmptySubsequences: true)
            .map { String($0) }
    }

    /// Puts the newest whole entries of a log into `dest`, at most `maxBytes`,
    /// without the entries that may hold a credential. See LogExcerpt.
    func copyRedactedLog(of src: URL,
                                  to dest: URL,
                                  maxBytes: UInt64) throws {
        let fm = FileManager.default
        guard fm.fileExists(atPath: src.path) else {
            throw NSError(domain: "DiagnosticsExporter",
                          code: 1,
                          userInfo: [NSLocalizedDescriptionKey:
                                        "file not found: \(src.path)"])
        }
        let handle = try FileHandle(forReadingFrom: src)
        defer { try? handle.close() }

        let size = try handle.seekToEnd()
        // More than the limit is read, so that what stands just before the cut
        // is seen too (a label, the first line of a key).
        let window = maxBytes + LogExcerpt.lookBack
        let start = size > window ? size - window : 0
        // One byte earlier, to know whether `start` is the start of a line.
        try handle.seek(toOffset: start > 0 ? start - 1 : 0)
        let data = handle.readData(ofLength: Int(size - start) + (start > 0 ? 1 : 0))
        try writeRedacted(LogExcerpt.make([UInt8](data), offset: start > 0 ? start - 1 : 0,
                                          maxBytes: Int(maxBytes)),
                          to: dest, maxBytes: Int(maxBytes))
    }

    func writeRedacted(_ text: String, to destination: URL,
                       maxBytes: Int) throws {
        let redacted = Self.redact(text)
        let output = String(decoding: redacted.utf8.prefix(maxBytes), as: UTF8.self)
        try output.write(to: destination, atomically: true, encoding: .utf8)
    }

    static func redact(_ text: String) -> String { CredentialMarkers.redact(text) }

    private final class RequestCapture {
        private let lock = NSLock()
        private var data: Data?
        private var error: Error?

        func set(data: Data?, error: Error?) {
            lock.lock()
            self.data = data
            self.error = error
            lock.unlock()
        }

        func snapshot() -> (Data?, Error?) {
            lock.lock()
            defer { lock.unlock() }
            return (data, error)
        }
    }

    private final class BoundedPipeCapture {
        private let lock = NSLock()
        private var data = Data()

        func append(_ chunk: Data) {
            lock.lock()
            let remaining = max(0, 1 * 1024 * 1024 - data.count)
            data.append(chunk.prefix(remaining))
            lock.unlock()
        }

        func snapshot() -> Data {
            lock.lock()
            defer { lock.unlock() }
            return data
        }
    }

    struct ProcessResult {
        let stdout: String
        let stderr: String
        let exitCode: Int32
    }

    /// Runs a child process and returns its stdout/stderr/exit. On timeout
    /// the process is killed and bounded partial output is returned with
    /// exitCode = -1; pipe readers get a further two seconds each to finish.
    func runProcess(launchPath: String,
                    args: [String],
                    timeout: TimeInterval,
                    captureCompletion: DispatchGroup? = nil) -> ProcessResult {
        let launchPath = toolStandIns[launchPath] ?? launchPath
        guard FileManager.default.isExecutableFile(atPath: launchPath) else {
            return ProcessResult(stdout: "",
                                 stderr: "executable not found: \(launchPath)",
                                 exitCode: -1)
        }
        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: launchPath)
        proc.arguments = args
        let outPipe = Pipe()
        let errPipe = Pipe()
        proc.standardOutput = outPipe
        proc.standardError = errPipe

        do {
            try proc.run()
        } catch {
            return ProcessResult(stdout: "",
                                 stderr: "launch failed: \(error.localizedDescription)",
                                 exitCode: -1)
        }

        // Bounded wait. We read pipes after termination to avoid the
        // classic pipe-buffer-fills deadlock on big outputs by draining
        // concurrently below.
        let outQueue = DispatchQueue(label: "diag.out.\(launchPath)")
        let errQueue = DispatchQueue(label: "diag.err.\(launchPath)")
        let outData = BoundedPipeCapture()
        let errData = BoundedPipeCapture()
        let outDone = DispatchSemaphore(value: 0)
        let errDone = DispatchSemaphore(value: 0)
        // Optional observation lets a canary join late reader completion after
        // the bounded result has returned; it does not extend production waits.
        captureCompletion?.enter()
        captureCompletion?.enter()
        outQueue.async {
            defer { captureCompletion?.leave() }
            while true {
                let chunk = outPipe.fileHandleForReading.readData(ofLength: 64 * 1024)
                if chunk.isEmpty { break }
                outData.append(chunk)
            }
            outDone.signal()
        }
        errQueue.async {
            defer { captureCompletion?.leave() }
            while true {
                let chunk = errPipe.fileHandleForReading.readData(ofLength: 64 * 1024)
                if chunk.isEmpty { break }
                errData.append(chunk)
            }
            errDone.signal()
        }

        let deadline = DispatchTime.now() + timeout
        let waitSem = DispatchSemaphore(value: 0)
        let waitQ = DispatchQueue(label: "diag.wait.\(launchPath)")
        waitQ.async {
            proc.waitUntilExit()
            waitSem.signal()
        }
        var exited = waitSem.wait(timeout: deadline) == .success
        let timedOut = !exited
        if !exited {
            if proc.isRunning { proc.terminate() }
            exited = waitSem.wait(timeout: .now() + 1) == .success
            if !exited && proc.isRunning {
                // Last resort: SIGKILL
                kill(proc.processIdentifier, SIGKILL)
            }
            if !exited {
                exited = waitSem.wait(timeout: .now() + 1) == .success
            }
        }
        _ = outDone.wait(timeout: .now() + 2)
        _ = errDone.wait(timeout: .now() + 2)

        let stdout = String(decoding: outData.snapshot(), as: UTF8.self)
        let stderr = String(decoding: errData.snapshot(), as: UTF8.self)
        return ProcessResult(stdout: stdout,
                             stderr: stderr,
                             exitCode: exited && !timedOut ? proc.terminationStatus : -1)
    }

    private static func timestamp() -> String {
        let f = DateFormatter()
        f.dateFormat = "yyyyMMdd-HHmmss"
        f.locale = Locale(identifier: "en_US_POSIX")
        return f.string(from: Date())
    }

    /// Suggested filename for the save panel — exposed so the UI doesn't
    /// have to duplicate the format string.
    public static func suggestedFilename() -> String {
        return "JuiceMount-diagnostics-\(timestamp()).zip"
    }
}

/// Which part of a log goes into the report. Pure, so the canary checks it.
///
/// A log is a row of entries. An entry starts with a JSON record of JuiceMount
/// or with a time stamp (juicefs); the lines that follow belong to it. A cut is
/// only made between entries, and a marker takes away its whole entry: a label
/// on one line and its value on the next stay together.
enum LogExcerpt {
    /// How far before the cut the log is read.
    static let lookBack: UInt64 = 1 << 20
    /// The most entries that follow the first line of a private key and are
    /// taken for its lines, when its last line never comes.
    private static let keyEntries = 200
    private static let headerRoom = 400

    /// `bytes` is the end of the log; `offset` is where it starts in the file
    /// (above 0: its first line is not whole).
    static func make(_ bytes: [UInt8], offset: UInt64, maxBytes: Int) -> String {
        var starts: [Int] = []
        var line = 0
        if offset > 0 { line = (bytes.firstIndex(of: 0x0A) ?? bytes.count - 1) + 1 }
        // What stands before the first entry of a cut log belongs to an entry
        // whose start is not here. In a whole log it is kept as one entry.
        if offset == 0 && !bytes.isEmpty && !startsEntry(bytes, 0) { starts.append(0) }
        while line < bytes.count {
            if startsEntry(bytes, line) { starts.append(line) }
            line = (bytes[line...].firstIndex(of: 0x0A) ?? bytes.count - 1) + 1
        }

        var entries: [(text: String, at: Int, safe: Bool)] = []
        var openKey = 0
        var afterLabel = false
        for (index, start) in starts.enumerated() {
            let end = index + 1 < starts.count ? starts[index + 1] : bytes.count
            let text = String(decoding: bytes[start..<end], as: UTF8.self)
            let marked = CredentialMarkers.found(in: text)
            var safe = !marked && openKey == 0 && !afterLabel
            let privateKey = text.contains("PRIVATE KEY")
            let begin = text.range(of: "-----BEGIN ", options: [.backwards, .literal])
            let stop = text.range(of: "-----END ", options: [.backwards, .literal])
            if let begin, privateKey, stop.map({ $0.lowerBound < begin.lowerBound }) ?? true {
                openKey = keyEntries
            } else if stop != nil {
                // The last line of a key whose first line was never seen: what
                // came before it may be the key.
                if openKey == 0 && begin == nil && privateKey {
                    for i in entries.indices.suffix(keyEntries) { entries[i].safe = false }
                    safe = false
                }
                openKey = 0
            } else if openKey > 0 {
                openKey -= 1
            }
            // "api_key:" and the value in the next entry.
            afterLabel = marked && endsAtLabel(text)
            entries.append((text, start, safe))
        }

        var chosen: [String] = []
        var size = 0
        var leftOut = 0
        var tooLong = 0
        var cut = offset > 0
        var oldest = bytes.count
        for entry in entries.reversed() {
            if entry.safe {
                let length = entry.text.utf8.count
                if length > maxBytes - headerRoom {
                    tooLong += 1
                } else if size + length > maxBytes - headerRoom {
                    cut = true
                    break
                } else {
                    size += length
                    chosen.append(entry.text)
                }
            } else {
                leftOut += 1
            }
            oldest = entry.at
        }

        var notes: [String] = []
        if cut { notes.append("cut: the oldest \(offset + UInt64(oldest)) bytes are not here") }
        if leftOut > 0 { notes.append("\(leftOut) entries left out because a word in them could belong to a login") }
        if tooLong > 0 { notes.append("\(tooLong) entries left out because they are longer than the limit") }
        let header = notes.isEmpty ? "" : "(export: \(notes.joined(separator: "; ")))\n"
        return header + chosen.reversed().joined()
    }

    /// `{"time":"…` of JuiceMount, or `2026/01/02 15:04:05` (also with - and T).
    private static func startsEntry(_ bytes: [UInt8], _ at: Int) -> Bool {
        if bytes[at...].starts(with: Array(#"{"time":""#.utf8)) { return true }
        let shape = Array("0000-00-00 00:00:00".utf8)
        guard bytes.count - at >= shape.count else { return false }
        return shape.indices.allSatisfy { i in
            let byte = bytes[at + i]
            switch i {
            case 4, 7: return byte == UInt8(ascii: "-") || byte == UInt8(ascii: "/")
            case 10: return byte == UInt8(ascii: " ") || byte == UInt8(ascii: "T")
            case 13, 16: return byte == UInt8(ascii: ":")
            default: return byte >= UInt8(ascii: "0") && byte <= UInt8(ascii: "9")
            }
        }
    }

    private static func endsAtLabel(_ text: String) -> Bool {
        var rest = Substring(text)
        while let last = rest.last, last.isWhitespace || "\"}]".contains(last) { rest.removeLast() }
        return rest.hasSuffix(":") || rest.hasSuffix("=")
    }
}
