import Foundation
import Darwin

/// Guards against orphaned JuiceMount temporary directories accumulating in
/// `TMPDIR` (such as Foundation `TemporaryDirectory.*` directories or stale
/// diagnostics staging trees).
///
/// Safety invariants:
/// - Strictly scoped to JuiceMount-owned containers/prefixes: never touches
///   bare `TemporaryDirectory.*` entries directly inside shared `/var/folders/.../T/`
///   where unrelated macOS apps write.
/// - Requires entries to be older than 24 hours (checking the entry and its
///   descendants via `lstat`, never following symlinks).
/// - Requires `/usr/sbin/lsof` to confirm zero open file descriptors or working
///   directories inside the candidate before removal; any probe failure, timeout,
///   unexpected exit code, or non-empty output fails safe and skips deletion.
/// - Re-verifies `(st_dev, st_ino, st_uid, fileType)` immediately before removal.
enum TempDirectorySweep {
    static let defaultMaxAge: TimeInterval = 24 * 60 * 60
    static let periodicInterval: TimeInterval = 6 * 60 * 60
    static let startupDelay: TimeInterval = 15

    static let containerName = "com.juicemount.app"
    static let thumbnailsContainerRelPath = "Library/Containers/com.juicemount.app.thumbnails/Data/tmp"
    static let diagnosticsPrefix = "JuiceMount-diagnostics-"
    static let tempPrefix = "JuiceMount-tmp-"
    static let scopedFoundationPrefix = "com.juicemount.app.TemporaryDirectory."
    static let foundationTempPrefix = "TemporaryDirectory."

    /// Upper bound on recursive entries walked per candidate to determine the
    /// newest mtime so a huge stale tree cannot hang a background sweep.
    static let maxWalkEntries = 16_384

    struct TargetRoot: Equatable {
        let url: URL
        /// True ONLY for directories exclusively owned by JuiceMount (e.g.
        /// `<TMPDIR>/com.juicemount.app`, the sandboxed thumbnails appex tmp,
        /// or an `AppIsolation` private tmp). False for shared user `TMPDIR`.
        let allowUnprefixedFoundationDirs: Bool
    }

    enum EntryKind: Equatable {
        case directoryOnly
        case directoryOrZip
    }

    enum OpenFDStatus: Equatable {
        case unused
        case inUse
        case unknown(String)
    }

    struct SweepReport: Equatable {
        var scanned: Int = 0
        var removed: [String] = []
        var reclaimedBytes: UInt64 = 0
        var skippedYoung: Int = 0
        var skippedInUse: Int = 0
        var skippedUnsafe: Int = 0
        var skippedProbeError: Int = 0
        var removeFailures: Int = 0
    }

    /// JuiceMount's own temp container under `TMPDIR` (or `AppIsolation`'s
    /// private `tmp/`), created with mode `0700` when missing. Used by
    /// `DiagnosticsExporter` so app staging stays inside a JuiceMount-owned
    /// directory that this sweep can safely clean.
    static func appStagingRoot(baseTempDir: URL? = nil, isolatedRoot: URL? = AppIsolation.active?.root) -> URL {
        let scratch: URL
        if let isolatedRoot {
            scratch = isolatedRoot.appendingPathComponent("tmp", isDirectory: true)
        } else {
            scratch = baseTempDir ?? FileManager.default.temporaryDirectory
        }
        let container = scratch.appendingPathComponent(containerName, isDirectory: true)
        var st = stat()
        if lstat(container.path, &st) == 0 {
            let isRealDir = (st.st_mode & S_IFMT) == S_IFDIR
            if isRealDir && st.st_uid == geteuid() {
                return container
            }
            // Refusing a symlink or foreign-owned path: fall back to scratch
            // where callers still use explicit JuiceMount-prefixed names.
            return scratch
        }
        do {
            try FileManager.default.createDirectory(
                at: container,
                withIntermediateDirectories: true,
                attributes: [.posixPermissions: 0o700]
            )
            return container
        } catch {
            return scratch
        }
    }

    /// Returns the strictly scoped roots this sweep inspects.
    /// In `AppIsolation` mode, never touches host `$TMPDIR` or `~/Library/Containers`.
    static func defaultRoots(
        homeDirectory: String = NSHomeDirectory(),
        baseTempDir: URL? = nil,
        isolatedRoot: URL? = AppIsolation.active?.root
    ) -> [TargetRoot] {
        if let isolatedRoot {
            let isoTmp = isolatedRoot.appendingPathComponent("tmp", isDirectory: true)
            let isoContainer = isoTmp.appendingPathComponent(containerName, isDirectory: true)
            return [
                TargetRoot(url: isoContainer, allowUnprefixedFoundationDirs: true),
                TargetRoot(url: isoTmp, allowUnprefixedFoundationDirs: true)
            ]
        }
        let baseTemp = baseTempDir ?? FileManager.default.temporaryDirectory
        let appContainer = baseTemp.appendingPathComponent(containerName, isDirectory: true)
        let thumbContainer = URL(fileURLWithPath: homeDirectory, isDirectory: true)
            .appendingPathComponent(thumbnailsContainerRelPath, isDirectory: true)
        return [
            TargetRoot(url: appContainer, allowUnprefixedFoundationDirs: true),
            TargetRoot(url: baseTemp, allowUnprefixedFoundationDirs: false),
            TargetRoot(url: thumbContainer, allowUnprefixedFoundationDirs: true)
        ]
    }

    /// Decides whether a single basename inside a target root is strictly
    /// owned by JuiceMount and eligible for age/lsof inspection.
    static func isEligibleName(_ name: String, allowUnprefixedFoundationDirs: Bool) -> EntryKind? {
        guard !name.isEmpty, name != ".", name != "..", !name.contains("/") else {
            return nil
        }
        if name.hasPrefix(diagnosticsPrefix), name.count > diagnosticsPrefix.count {
            return .directoryOrZip
        }
        if name.hasPrefix(tempPrefix), name.count > tempPrefix.count {
            return .directoryOnly
        }
        if name.hasPrefix(scopedFoundationPrefix), name.count > scopedFoundationPrefix.count {
            return .directoryOnly
        }
        if allowUnprefixedFoundationDirs,
           name.hasPrefix(foundationTempPrefix),
           name.count > foundationTempPrefix.count {
            return .directoryOnly
        }
        return nil
    }

    // MARK: - Open-FD guard (lsof)

    /// Checks whether any process currently has an open descriptor or working
    /// directory referencing `path` (or anything under it when `isDirectory`).
    /// Strictly fails safe: any launch failure, timeout, signal, non-empty
    /// output, or unexpected status returns `.inUse` or `.unknown`.
    static func checkOpenWithLsof(
        path: String,
        isDirectory: Bool,
        lsofPath: String = "/usr/sbin/lsof",
        timeout: TimeInterval = 10
    ) -> OpenFDStatus {
        guard FileManager.default.isExecutableFile(atPath: lsofPath) else {
            return .unknown("lsof unavailable at \(lsofPath)")
        }

        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: lsofPath)
        // -w suppresses unrelated mount warnings (e.g. FUSE/NFS mounts);
        // -n -P avoid DNS/port lookups; -F p outputs `p<pid>` lines only.
        if isDirectory {
            proc.arguments = ["-w", "-n", "-P", "-F", "p", "+D", path]
        } else {
            proc.arguments = ["-w", "-n", "-P", "-F", "p", "--", path]
        }
        proc.standardInput = FileHandle.nullDevice

        let outPipe = Pipe()
        let errPipe = Pipe()
        proc.standardOutput = outPipe
        proc.standardError = errPipe

        let doneSem = DispatchSemaphore(value: 0)
        proc.terminationHandler = { _ in
            doneSem.signal()
        }

        do {
            try proc.run()
        } catch {
            proc.terminationHandler = nil
            try? outPipe.fileHandleForReading.close()
            try? errPipe.fileHandleForReading.close()
            return .unknown("lsof launch failed: \(error.localizedDescription)")
        }

        // Drain stdout and stderr concurrently so large lsof output never
        // fills the kernel pipe buffer and deadlocks the child.
        final class DataBox: @unchecked Sendable {
            private let lock = NSLock()
            private var value = Data()
            func set(_ data: Data) {
                lock.lock()
                value = data
                lock.unlock()
            }
            func get() -> Data {
                lock.lock()
                defer { lock.unlock() }
                return value
            }
        }
        let outBox = DataBox()
        let errBox = DataBox()
        let ioGroup = DispatchGroup()

        ioGroup.enter()
        DispatchQueue.global(qos: .utility).async {
            outBox.set(outPipe.fileHandleForReading.readDataToEndOfFile())
            ioGroup.leave()
        }
        ioGroup.enter()
        DispatchQueue.global(qos: .utility).async {
            errBox.set(errPipe.fileHandleForReading.readDataToEndOfFile())
            ioGroup.leave()
        }

        let waitResult = doneSem.wait(timeout: .now() + max(timeout, 0.5))
        if waitResult == .timedOut {
            proc.terminate()
            _ = doneSem.wait(timeout: .now() + 2.0)
            try? outPipe.fileHandleForReading.close()
            try? errPipe.fileHandleForReading.close()
            return .unknown("lsof timed out")
        }

        _ = ioGroup.wait(timeout: .now() + 2.0)
        try? outPipe.fileHandleForReading.close()
        try? errPipe.fileHandleForReading.close()

        guard proc.terminationReason == .exit else {
            return .unknown("lsof terminated by signal")
        }

        let stdoutText = (String(data: outBox.get(), encoding: .utf8) ?? "")
            .trimmingCharacters(in: .whitespacesAndNewlines)
        let stderrText = (String(data: errBox.get(), encoding: .utf8) ?? "")
            .trimmingCharacters(in: .whitespacesAndNewlines)

        return classifyLsofOutcome(exitCode: proc.terminationStatus, stdout: stdoutText, stderr: stderrText)
    }

    /// Pure classifier for `lsof` outcomes, separated for unit probes.
    static func classifyLsofOutcome(exitCode: Int32, stdout: String, stderr: String) -> OpenFDStatus {
        let out = stdout.trimmingCharacters(in: .whitespacesAndNewlines)
        let err = stderr.trimmingCharacters(in: .whitespacesAndNewlines)
        if !out.isEmpty || exitCode == 0 {
            return .inUse
        }
        guard exitCode == 1 else {
            return .unknown("lsof exit \(exitCode)")
        }
        // Exit 1 with empty stdout means no matching open files, unless lsof
        // reported a fatal error inspecting the target path itself.
        let lowerErr = err.lowercased()
        if lowerErr.contains("status error")
            || lowerErr.contains("permission denied")
            || lowerErr.contains("cannot")
            || lowerErr.contains("can't stat")
            || lowerErr.contains("no such file")
            || lowerErr.contains("illegal option") {
            return .unknown(err)
        }
        return .unused
    }

    // MARK: - Sweep engine

    private struct CandidateIdentity {
        let dev: dev_t
        let ino: ino_t
        let uid: uid_t
        let fileType: mode_t
    }

    private struct TreeInspection {
        let newestMtime: Date
        let totalBytes: UInt64
        let readable: Bool
    }

    /// Sweeps stale JuiceMount-owned temporary directories older than `maxAge`
    /// with no open file descriptors. Never throws; errors fail safe.
    static func sweep(
        roots: [TargetRoot]? = nil,
        now: Date = Date(),
        maxAge: TimeInterval = defaultMaxAge,
        expectedUID: uid_t = geteuid(),
        openCheck: (String, Bool) -> OpenFDStatus = { checkOpenWithLsof(path: $0, isDirectory: $1) }
    ) -> SweepReport {
        var report = SweepReport()
        let effectiveRoots = roots ?? defaultRoots()
        let fm = FileManager.default
        var seenCanonicalRoots = Set<String>()

        for target in effectiveRoots {
            var rootStat = stat()
            guard lstat(target.url.path, &rootStat) == 0 else {
                // Missing optional container (e.g. thumbnails appex never ran) is normal.
                continue
            }
            guard (rootStat.st_mode & S_IFMT) == S_IFDIR, rootStat.st_uid == expectedUID else {
                report.skippedUnsafe += 1
                continue
            }
            let canonicalRoot = target.url.resolvingSymlinksInPath().standardizedFileURL.path
            // Never scan the same canonical directory twice with different rules
            // (first rule wins; container roots are listed before shared TMPDIR).
            guard seenCanonicalRoots.insert(canonicalRoot).inserted else {
                continue
            }

            let names: [String]
            do {
                names = try fm.contentsOfDirectory(atPath: canonicalRoot)
            } catch {
                report.skippedUnsafe += 1
                continue
            }

            for name in names.sorted() {
                guard let kind = isEligibleName(name, allowUnprefixedFoundationDirs: target.allowUnprefixedFoundationDirs) else {
                    continue
                }
                report.scanned += 1
                let childURL = URL(fileURLWithPath: canonicalRoot, isDirectory: true).appendingPathComponent(name)
                let childPath = childURL.path

                var st = stat()
                guard lstat(childPath, &st) == 0 else {
                    report.skippedUnsafe += 1
                    continue
                }
                let fileType = st.st_mode & S_IFMT
                // Never follow or remove symlinks, FIFOs, sockets, or foreign-owned items.
                guard st.st_uid == expectedUID else {
                    report.skippedUnsafe += 1
                    continue
                }
                let isDir: Bool
                switch kind {
                case .directoryOnly:
                    guard fileType == S_IFDIR else {
                        report.skippedUnsafe += 1
                        continue
                    }
                    isDir = true
                case .directoryOrZip:
                    if fileType == S_IFDIR {
                        isDir = true
                    } else if fileType == S_IFREG && name.hasSuffix(".zip") {
                        isDir = false
                    } else {
                        report.skippedUnsafe += 1
                        continue
                    }
                }

                // Confirm candidate stays directly inside canonicalRoot.
                let parentResolved = childURL.deletingLastPathComponent().resolvingSymlinksInPath().standardizedFileURL.path
                guard parentResolved == canonicalRoot else {
                    report.skippedUnsafe += 1
                    continue
                }

                let identity = CandidateIdentity(dev: st.st_dev, ino: st.st_ino, uid: st.st_uid, fileType: fileType)
                let inspection = inspectTree(path: childPath, rootStat: st, isDirectory: isDir, expectedUID: expectedUID)
                guard inspection.readable else {
                    report.skippedUnsafe += 1
                    continue
                }

                // Strictly older than `maxAge` (future timestamps have negative age and are skipped).
                let age = now.timeIntervalSince(inspection.newestMtime)
                guard age > maxAge else {
                    report.skippedYoung += 1
                    continue
                }

                // Open-FD guard (lsof): fail safe on in-use or any error.
                switch openCheck(childPath, isDir) {
                case .unused:
                    break
                case .inUse:
                    report.skippedInUse += 1
                    continue
                case .unknown:
                    report.skippedProbeError += 1
                    continue
                }

                // TOCTOU re-check immediately before removal.
                var verify = stat()
                guard lstat(childPath, &verify) == 0,
                      verify.st_dev == identity.dev,
                      verify.st_ino == identity.ino,
                      verify.st_uid == identity.uid,
                      (verify.st_mode & S_IFMT) == identity.fileType else {
                    report.skippedUnsafe += 1
                    continue
                }

                do {
                    try fm.removeItem(atPath: childPath)
                    report.removed.append(childPath)
                    report.reclaimedBytes &+= inspection.totalBytes
                } catch {
                    report.removeFailures += 1
                }
            }
        }
        return report
    }

    private static func mtimeDate(of st: stat) -> Date {
        Date(timeIntervalSince1970: TimeInterval(st.st_mtimespec.tv_sec) + TimeInterval(st.st_mtimespec.tv_nsec) / 1_000_000_000.0)
    }

    /// Walks up to `maxWalkEntries` items inside `path` using `lstat` only
    /// (never following symlinks) to compute the newest modification time and
    /// approximate byte size. Fails safe (`readable: false`) if any directory
    /// cannot be enumerated or contains an entry owned by another UID.
    private static func inspectTree(path: String, rootStat: stat, isDirectory: Bool, expectedUID: uid_t) -> TreeInspection {
        var newest = mtimeDate(of: rootStat)
        var bytes: UInt64 = rootStat.st_size > 0 ? UInt64(rootStat.st_size) : 0
        guard isDirectory else {
            return TreeInspection(newestMtime: newest, totalBytes: bytes, readable: true)
        }

        let fm = FileManager.default
        var stack: [String] = [path]
        var visited = 0

        while let dir = stack.popLast() {
            let children: [String]
            do {
                children = try fm.contentsOfDirectory(atPath: dir)
            } catch {
                return TreeInspection(newestMtime: newest, totalBytes: bytes, readable: false)
            }
            for name in children {
                visited += 1
                if visited > maxWalkEntries {
                    return TreeInspection(newestMtime: newest, totalBytes: bytes, readable: true)
                }
                let entryPath = (dir as NSString).appendingPathComponent(name)
                var st = stat()
                guard lstat(entryPath, &st) == 0 else {
                    return TreeInspection(newestMtime: newest, totalBytes: bytes, readable: false)
                }
                if st.st_uid != expectedUID {
                    return TreeInspection(newestMtime: newest, totalBytes: bytes, readable: false)
                }
                let entryMtime = mtimeDate(of: st)
                if entryMtime > newest {
                    newest = entryMtime
                }
                let type = st.st_mode & S_IFMT
                if type == S_IFREG, st.st_size > 0 {
                    bytes &+= UInt64(st.st_size)
                } else if type == S_IFDIR {
                    // Never descend into symlinks; S_IFDIR via lstat is a real subdir.
                    stack.append(entryPath)
                }
            }
        }
        return TreeInspection(newestMtime: newest, totalBytes: bytes, readable: true)
    }

    // MARK: - Startup + periodic background scheduler

    /// Runs a single-flight sweep shortly after app launch and periodically
    /// thereafter, completely off the main thread.
    final class Scheduler: @unchecked Sendable {
        private let queue = DispatchQueue(label: "com.juicemount.temp-sweep", qos: .background)
        private let lock = NSLock()
        private var timer: DispatchSourceTimer?
        private var running = false
        private var stopped = false

        func start(
            startupDelay: TimeInterval = TempDirectorySweep.startupDelay,
            interval: TimeInterval = TempDirectorySweep.periodicInterval,
            onReport: @escaping @Sendable (SweepReport) -> Void = { _ in }
        ) {
            lock.lock()
            defer { lock.unlock() }
            guard timer == nil, !stopped else { return }

            let source = DispatchSource.makeTimerSource(queue: queue)
            source.schedule(
                deadline: .now() + max(startupDelay, 0),
                repeating: max(interval, 60),
                leeway: .seconds(60)
            )
            source.setEventHandler { [weak self] in
                self?.runOnce(onReport: onReport)
            }
            timer = source
            source.resume()
        }

        func stop() {
            lock.lock()
            stopped = true
            let existing = timer
            timer = nil
            lock.unlock()
            existing?.cancel()
        }

        private func runOnce(onReport: @escaping @Sendable (SweepReport) -> Void) {
            lock.lock()
            if running || stopped {
                lock.unlock()
                return
            }
            running = true
            lock.unlock()

            let report = TempDirectorySweep.sweep()

            lock.lock()
            running = false
            lock.unlock()

            onReport(report)
        }
    }
}
