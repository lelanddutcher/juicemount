import Foundation
import Darwin

// Standalone source probe. Run only in a fresh AppIsolation root; this test
// intentionally exercises real preference persistence and production config,
// plus PreviousVersions client/state logic and TempDirectorySweep safety rules.
@main
struct PreviewConfigProbe {
    static func main() async throws {
        guard AppIsolation.active != nil else {
            fatalError("PreviewConfigProbe requires a fresh isolated app root")
        }
        let preferences = Preferences.load()
        precondition(!preferences.nativePreviewWarm, "missing preference must default off")
        precondition(preferences.replacementRecovery, "missing recovery override must default on")

        let initial = preferences.toServerConfig()
        let encoded = try JSONEncoder().encode(initial)
        var json = try JSONSerialization.jsonObject(with: encoded) as! [String: Any]
        precondition(json["native_preview_warm"] as? Bool == false,
                     "default-off config must explicitly encode false")
        json.removeValue(forKey: "native_preview_warm")
        let legacy = try JSONSerialization.data(withJSONObject: json)
        let decodedLegacy = try JSONDecoder().decode(NFSBridge.ServerConfig.self, from: legacy)
        precondition(!decodedLegacy.nativePreviewWarm, "old Swift JSON must decode as off")
        precondition(decodedLegacy == initial, "old Swift JSON changed another field")

        let initialObject = try JSONSerialization.jsonObject(with: encoded) as! [String: Any]
        precondition(initialObject["replacement_recovery"] as? Bool == true,
                     "recovery config must explicitly encode true")
        let recoveryValues: [Any?] = [nil, NSNull(), false, true]
        for value in recoveryValues {
            var object = initialObject
            object["replacement_recovery"] = value
            let data = try JSONSerialization.data(withJSONObject: object)
            let decoded = try JSONDecoder().decode(NFSBridge.ServerConfig.self, from: data)
            precondition(decoded.replacementRecovery == (value as? Bool ?? false),
                         "recovery config absent/null/Boolean decode changed")
        }
        var wrongType = initialObject
        wrongType["replacement_recovery"] = "true"
        let wrongTypeData = try JSONSerialization.data(withJSONObject: wrongType)
        precondition((try? JSONDecoder().decode(NFSBridge.ServerConfig.self, from: wrongTypeData)) == nil,
                     "recovery config accepted a non-Boolean")

        preferences.replacementRecovery = true
        let recoveryOn = Preferences.load()
        precondition(recoveryOn.replacementRecovery, "enabled recovery preference did not persist")
        let recoveryConfig = recoveryOn.toServerConfig()
        let recoveryJSON = try JSONEncoder().encode(recoveryConfig)
        let recoveryRoundTrip = try JSONDecoder().decode(NFSBridge.ServerConfig.self, from: recoveryJSON)
        precondition(recoveryRoundTrip == recoveryConfig,
                     "enabled recovery config did not round trip")
        recoveryOn.spoolEnabled = false
        precondition(!recoveryOn.toServerConfig().replacementRecovery,
                     "spool-off config emitted recovery enabled")
        recoveryOn.spoolEnabled = true
        recoveryOn.replacementRecovery = false
        precondition(!Preferences.load().toServerConfig().replacementRecovery,
                     "disabled recovery preference did not persist")

        preferences.nativePreviewWarm = true
        let reloadedOn = Preferences.load()
        precondition(reloadedOn.nativePreviewWarm, "enabled preference did not persist")
        let on = reloadedOn.toServerConfig()
        let onJSON = try JSONEncoder().encode(on)
        let decodedOn = try JSONDecoder().decode(NFSBridge.ServerConfig.self, from: onJSON)
        precondition(decodedOn == on,
                     "enabled config did not round trip")
        let onObject = try JSONSerialization.jsonObject(with: onJSON) as! [String: Any]
        precondition(onObject["native_preview_warm"] as? Bool == true,
                     "enabled config did not encode true")

        reloadedOn.nativePreviewWarm = false
        let reloadedOff = Preferences.load()
        precondition(!reloadedOff.nativePreviewWarm, "disabled preference did not persist")
        let off = reloadedOff.toServerConfig()
        let offJSON = try JSONEncoder().encode(off)
        let decodedOff = try JSONDecoder().decode(NFSBridge.ServerConfig.self, from: offJSON)
        precondition(decodedOff == off,
                     "disabled config did not round trip")
        let offObject = try JSONSerialization.jsonObject(with: offJSON) as! [String: Any]
        precondition(offObject["native_preview_warm"] as? Bool == false,
                     "disabled config did not encode false")

        try await verifyPreviousVersions()
        try verifyTempDirectorySweep(scope: AppIsolation.active!)
        print("PreviewConfigProbe PASS")
    }

    // MARK: - PreviousVersions (M2 V-5)

    private static func verifyPreviousVersions() async throws {
        // 1. Base URL normalization + remote plain-HTTP detection.
        let base = PreviousVersions.normalizedBaseURL("https://nas.example:30190///")
        precondition(base?.absoluteString == "https://nas.example:30190", "base URL normalization failed")
        precondition(PreviousVersions.normalizedBaseURL("ftp://nas.example") == nil, "non-http scheme accepted")
        precondition(PreviousVersions.normalizedBaseURL("   ") == nil, "blank URL accepted")
        precondition(!PreviousVersions.isPlainHTTPToRemote(base!), "https flagged as plain http")
        precondition(!PreviousVersions.isPlainHTTPToRemote(URL(string: "http://127.0.0.1:30190")!), "loopback flagged as remote http")
        precondition(PreviousVersions.isPlainHTTPToRemote(URL(string: "http://nas.example:30190")!), "remote http not flagged")

        // 2. Request construction matches internal/manager/history_api.go.
        let listReq = try PreviousVersions.listRequest(baseURL: base!, folderIno: "42", adminKey: "test-key")
        precondition(listReq.httpMethod == "GET", "list must be GET")
        precondition(listReq.url?.absoluteString == "https://nas.example:30190/api/history/list?folder=42",
                     "list URL mismatch: \(String(describing: listReq.url))")
        precondition(listReq.value(forHTTPHeaderField: "X-JuiceMount-Admin-Key") == "test-key", "admin key header missing")

        let noKeyReq = try PreviousVersions.statusRequest(baseURL: base!, adminKey: nil)
        precondition(noKeyReq.value(forHTTPHeaderField: "X-JuiceMount-Admin-Key") == nil, "empty admin key set header")

        let fileKey = Data("edit.prproj".utf8).base64EncodedString()
            .replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
        let verReq = try PreviousVersions.versionsRequest(baseURL: base!, folderIno: "42", key: fileKey)
        precondition(verReq.url?.path == "/api/history/versions", "versions path mismatch")
        precondition(verReq.url?.query == "folder=42&key=\(fileKey)", "versions query mismatch")

        let restoreReq = try PreviousVersions.restoreRequest(baseURL: base!, versionID: "v1", zoneMinutes: 9999, adminKey: "k")
        precondition(restoreReq.httpMethod == "POST", "restore must be POST")
        let restoreBody = try JSONSerialization.jsonObject(with: restoreReq.httpBody!) as! [String: Any]
        precondition(restoreBody["id"] as? String == "v1", "restore id mismatch")
        precondition(restoreBody["zone"] as? Int == 1440, "zone was not clamped to +1440")

        // 3. Path containment, destMount handling (including top-level `jfs` folder), and ZWJ/emoji preservation.
        precondition(PreviousVersions.displayVolumePath("/jfs/Projects/cut.prproj") == "Projects/cut.prproj", "display path strip")
        precondition(PreviousVersions.volumeRelativePath(fromRestoredAt: "/jfs/jfs/cut.prproj", destMount: "/jfs") == "jfs/cut.prproj",
                     "top-level jfs folder under /jfs destMount was mangled")
        precondition(PreviousVersions.volumeRelativePath(fromRestoredAt: "/jfs/cut.prproj", destMount: "") == "jfs/cut.prproj",
                     "empty destMount stripped real jfs folder")
        let safeLocal = PreviousVersions.localFileURL(forRestoredPath: "/jfs/Projects/cut (1).prproj", mountPoint: "/Volumes/zpool")
        precondition(safeLocal?.path == "/Volumes/zpool/Projects/cut (1).prproj", "safe local path failed")
        let besideInJfs = PreviousVersions.localFileURL(forVolumePath: "/jfs/cut.prproj~", mountPoint: "/Volumes/zpool")
        precondition(besideInJfs?.path == "/Volumes/zpool/jfs/cut.prproj~", "volume path stripped real jfs folder")
        let zwjName = "reel_\u{1F469}\u{200D}\u{1F4BB}.prproj"
        let zwjLocal = PreviousVersions.localFileURL(forVolumePath: "/Projects/\(zwjName)", mountPoint: "/Volumes/zpool")
        precondition(zwjLocal?.lastPathComponent == zwjName, "ZWJ emoji filename was mangled")
        precondition(PreviousVersions.localFileURL(forRestoredPath: "/jfs/../../etc/passwd", mountPoint: "/Volumes/zpool") == nil,
                     "path traversal was not blocked")
        precondition(PreviousVersions.localFileURL(forVolumePath: "/Projects/bad\u{0007}name", mountPoint: "/Volumes/zpool") == nil,
                     "control character in path was not blocked")
        precondition(PreviousVersions.localFileURL(forRestoredPath: "/jfs/", mountPoint: "/Volumes/zpool") == nil,
                     "empty relative path was not blocked")

        // 3b. Cross-origin / downgrade HTTP redirects strip X-JuiceMount-Admin-Key.
        let sameOriginRedir = PreviousVersions.sanitizedRedirectRequest(
            from: listReq,
            to: {
                var r = listReq
                r.url = URL(string: "https://nas.example:30190/api/history/list?folder=42")!
                return r
            }()
        )
        precondition(sameOriginRedir.value(forHTTPHeaderField: "X-JuiceMount-Admin-Key") == "test-key", "same-origin stripped key")
        for badURL in [
            "https://other.example:30190/api/history/list",
            "https://nas.example:30191/api/history/list",
            "http://nas.example:30190/api/history/list"
        ] {
            var redirected = listReq
            redirected.url = URL(string: badURL)!
            let sanitized = PreviousVersions.sanitizedRedirectRequest(from: listReq, to: redirected)
            precondition(sanitized.value(forHTTPHeaderField: "X-JuiceMount-Admin-Key") == nil,
                         "redirect to \(badURL) leaked admin key")
        }

        // 4. Decoding + Unicode sanitization + 200 completed vs 202 inProgress (zero /api/trash/op polls).
        func makeHTTP(_ url: URL, _ status: Int) -> HTTPURLResponse {
            HTTPURLResponse(url: url, statusCode: status, httpVersion: "HTTP/1.1", headerFields: nil)!
        }

        final class TrashOpWatch: @unchecked Sendable {
            private let lock = NSLock()
            var trashOpCalls = 0
            func recordTrashOp() {
                lock.lock()
                trashOpCalls += 1
                lock.unlock()
            }
            func count() -> Int {
                lock.lock(); defer { lock.unlock() }
                return trashOpCalls
            }
        }
        let trashWatch = TrashOpWatch()

        let client = PreviousVersions.Client(
            baseURL: base!,
            adminKey: "adm",
            transport: { req in
                let url = req.url!
                switch url.path {
                case "/api/history":
                    let json = #"{"available":true,"folders":[{"ino":"3","name":"Proj\u202e1","on":true}],"settings":{"folders":["3"],"kinds":["prproj"],"max_size":1048576,"all_days":7,"hourly_days":30,"space_limit":0,"gone_days":30},"zone":"UTC, +00:00","status":"ok"}"#
                    return (Data(json.utf8), makeHTTP(url, 200))
                case "/api/sources":
                    return (Data(#"{"destination":"/jfs","sources":[]}"#.utf8), makeHTTP(url, 200))
                case "/api/history/list":
                    let json = "{\"path\":\"/Projects\",\"folders\":[],\"files\":[{\"name\":\"edit.prproj\",\"key\":\"\(fileKey)\",\"live\":true,\"size\":4096,\"versions\":2,\"last_at\":1790000000000}]}"
                    return (Data(json.utf8), makeHTTP(url, 200))
                case "/api/history/versions":
                    let json = "{\"name\":\"edit.prproj\",\"key\":\"\(fileKey)\",\"live\":true,\"versions\":[{\"id\":\"ver-1\",\"saved_at\":1790000000000,\"replaced_at\":1790003600000,\"size\":4096,\"who\":\"Alice\\u200b\",\"waiting\":true}],\"beside\":[{\"name\":\"\(zwjName)\",\"size\":2048,\"saved_at\":1790000000000}]}"
                    return (Data(json.utf8), makeHTTP(url, 200))
                case "/api/history/restore":
                    let bodyObj = (try? JSONSerialization.jsonObject(with: req.httpBody ?? Data())) as? [String: Any]
                    if bodyObj?["id"] as? String == "ver-slow" {
                        return (Data(#"{"id":"op-7","kind":"version","running":true}"#.utf8), makeHTTP(url, 202))
                    }
                    let done = "{\"id\":\"ver-1\",\"restored_at\":\"/jfs/Projects/\(zwjName)\",\"items\":1}"
                    return (Data(done.utf8), makeHTTP(url, 200))
                case "/api/trash/op":
                    trashWatch.recordTrashOp()
                    return (Data("{}".utf8), makeHTTP(url, 200))
                default:
                    return (Data("not found".utf8), makeHTTP(url, 404))
                }
            }
        )

        let summary = try await client.fetchStatus()
        precondition(summary.available && summary.folders.first?.name == "Proj1", "status decode/cleanText failed")
        let fetchedDestMount = await client.fetchDestMount()
        precondition(fetchedDestMount == "/jfs", "fetchDestMount failed")
        let list = try await client.fetchList(folderIno: "3")
        precondition(list.files.count == 1 && list.files[0].canInspect, "list decode failed")
        precondition(!PreviousVersions.isHistorySwitchedOff(summary: summary, rootList: list), "enabled history flagged off")

        let offSummary = PreviousVersions.StatusSummary(available: true, folders: [PreviousVersions.Folder(ino: "3", name: "Proj", on: false)])
        precondition(PreviousVersions.isHistorySwitchedOff(summary: offSummary, rootList: PreviousVersions.ListResponse()),
                     "off history not detected")

        let versions = try await client.fetchVersions(folderIno: "3", key: fileKey)
        precondition(versions.versions.count == 1 && versions.versions[0].who == "Alice" && versions.versions[0].waiting,
                     "versions decode failed")
        precondition(versions.beside.count == 1 && versions.beside[0].rawName == zwjName, "beside rawName lost ZWJ")

        let fastOutcome = try await client.restore(versionID: "ver-1", savedAtMS: 1_790_000_000_000, timeZone: TimeZone(secondsFromGMT: 0)!)
        if case .completed(let restored) = fastOutcome {
            precondition(restored.rawRestoredAt == "/jfs/Projects/\(zwjName)", "completed rawRestoredAt lost ZWJ")
        } else {
            preconditionFailure("200 restore did not return .completed")
        }

        let slowOutcome = try await client.restore(versionID: "ver-slow", savedAtMS: 1_790_000_000_000, timeZone: TimeZone(secondsFromGMT: 0)!)
        precondition(slowOutcome == .inProgress(opID: "op-7"), "202 restore did not return .inProgress")
        precondition(trashWatch.count() == 0, "202 restore must NOT poll /api/trash/op")

        // 5. Auth required (401), unavailable (501), and unsupported (404) classification.
        precondition(PreviousVersions.classifyFailure(statusCode: 401, data: Data("missing or invalid X-JuiceMount-Admin-Key".utf8), endpoint: "/api/history") == .authRequired,
                     "401 did not map to authRequired")
        precondition(PreviousVersions.classifyFailure(statusCode: 404, data: Data(), endpoint: "/api/history") == .unsupportedManager,
                     "404 on /api/history did not map to unsupportedManager")
        if case .unavailable = PreviousVersions.classifyFailure(statusCode: 501, data: Data("needs JM_META".utf8), endpoint: "/api/history/list") {
        } else {
            preconditionFailure("501 did not map to unavailable")
        }
    }

    // MARK: - TempDirectorySweep (macOS TemporaryDirectory.* leak guard)

    private static func verifyTempDirectorySweep(scope: AppIsolation.Scope) throws {
        // 1. Name scoping rules: shared TMPDIR never matches bare TemporaryDirectory.*
        precondition(TempDirectorySweep.isEligibleName("TemporaryDirectory.abc123", allowUnprefixedFoundationDirs: false) == nil,
                     "shared TMPDIR matched bare TemporaryDirectory.*")
        precondition(TempDirectorySweep.isEligibleName("TemporaryDirectory.abc123", allowUnprefixedFoundationDirs: true) == .directoryOnly,
                     "container did not match TemporaryDirectory.*")
        precondition(TempDirectorySweep.isEligibleName("TemporaryDirectory.", allowUnprefixedFoundationDirs: true) == nil,
                     "empty suffix matched TemporaryDirectory.")
        precondition(TempDirectorySweep.isEligibleName("JuiceMount-diagnostics-20260101", allowUnprefixedFoundationDirs: false) == .directoryOrZip,
                     "diagnostics prefix not matched")
        precondition(TempDirectorySweep.isEligibleName("com.juicemount.app.TemporaryDirectory.xyz", allowUnprefixedFoundationDirs: false) == .directoryOnly,
                     "scoped prefix not matched")
        precondition(TempDirectorySweep.isEligibleName("unrelated-user-dir", allowUnprefixedFoundationDirs: true) == nil,
                     "unrelated dir matched")

        // 2. lsof outcome classifier fails closed on errors or any non-empty stderr.
        precondition(TempDirectorySweep.classifyLsofOutcome(exitCode: 1, stdout: "", stderr: "") == .unused, "clean exit 1 not unused")
        precondition(TempDirectorySweep.classifyLsofOutcome(exitCode: 0, stdout: "p123\n", stderr: "") == .inUse, "exit 0 not inUse")
        precondition(TempDirectorySweep.classifyLsofOutcome(exitCode: 1, stdout: "p123\n", stderr: "") == .inUse, "stdout not inUse")
        if case .unknown = TempDirectorySweep.classifyLsofOutcome(exitCode: 2, stdout: "", stderr: "err") {
        } else { preconditionFailure("exit 2 did not fail safe") }
        if case .unknown = TempDirectorySweep.classifyLsofOutcome(exitCode: 1, stdout: "", stderr: "any unexpected stderr") {
        } else { preconditionFailure("non-empty stderr did not fail closed") }

        // 3. Real filesystem sweep inside isolated tmp (never touches host TMPDIR).
        let fm = FileManager.default
        let sandbox = URL(fileURLWithPath: scope.child("tmp"), isDirectory: true)
            .appendingPathComponent("sweep-probe-\(UUID().uuidString)", isDirectory: true)
        let sharedTmp = sandbox.appendingPathComponent("shared-tmp", isDirectory: true)
        let jmContainer = sharedTmp.appendingPathComponent(TempDirectorySweep.containerName, isDirectory: true)
        let externalTarget = sandbox.appendingPathComponent("do-not-delete", isDirectory: true)
        try fm.createDirectory(at: jmContainer, withIntermediateDirectories: true)
        try fm.createDirectory(at: externalTarget, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: sandbox) }

        let now = Date()
        let oldDate = now.addingTimeInterval(-(25 * 60 * 60))
        let youngDate = now.addingTimeInterval(-(2 * 60 * 60))

        func setOld(_ url: URL) throws {
            try fm.setAttributes([.modificationDate: oldDate], ofItemAtPath: url.path)
        }

        // Foreign bare TemporaryDirectory.* in shared TMPDIR: MUST survive even when >24h old.
        let foreignBare = sharedTmp.appendingPathComponent("TemporaryDirectory.foreign99", isDirectory: true)
        try fm.createDirectory(at: foreignBare, withIntermediateDirectories: true)
        try setOld(foreignBare)

        // Legacy JuiceMount-diagnostics-* in shared TMPDIR (>24h): MUST be removed.
        let staleDiag = sharedTmp.appendingPathComponent("JuiceMount-diagnostics-20260101", isDirectory: true)
        try fm.createDirectory(at: staleDiag, withIntermediateDirectories: true)
        let diagFile = staleDiag.appendingPathComponent("log.txt")
        try Data("old".utf8).write(to: diagFile)
        try setOld(diagFile)
        try setOld(staleDiag)

        // Stale TemporaryDirectory.* in JuiceMount container (>24h): MUST be removed.
        let staleOwned = jmContainer.appendingPathComponent("TemporaryDirectory.stale01", isDirectory: true)
        try fm.createDirectory(at: staleOwned, withIntermediateDirectories: true)
        let stalePayload = staleOwned.appendingPathComponent("chunk.bin")
        try Data(repeating: 0x41, count: 128).write(to: stalePayload)
        try setOld(stalePayload)
        try setOld(staleOwned)

        // Young TemporaryDirectory.* in JuiceMount container (<24h): MUST survive.
        let youngOwned = jmContainer.appendingPathComponent("TemporaryDirectory.young02", isDirectory: true)
        try fm.createDirectory(at: youngOwned, withIntermediateDirectories: true)
        try fm.setAttributes([.modificationDate: youngDate], ofItemAtPath: youngOwned.path)

        // Old parent dir containing a young nested file: MUST survive.
        let nestedYoungDir = jmContainer.appendingPathComponent("TemporaryDirectory.nested03", isDirectory: true)
        try fm.createDirectory(at: nestedYoungDir, withIntermediateDirectories: true)
        let recentChild = nestedYoungDir.appendingPathComponent("active.tmp")
        try Data("live".utf8).write(to: recentChild)
        try fm.setAttributes([.modificationDate: youngDate], ofItemAtPath: recentChild.path)
        try setOld(nestedYoungDir)

        // Old dir marked inUse by openCheck: MUST survive.
        let inUseDir = jmContainer.appendingPathComponent("TemporaryDirectory.inuse04", isDirectory: true)
        try fm.createDirectory(at: inUseDir, withIntermediateDirectories: true)
        try setOld(inUseDir)

        // Old dir whose openCheck fails (.unknown): MUST fail safe and survive.
        let probeErrDir = jmContainer.appendingPathComponent("TemporaryDirectory.probeerr05", isDirectory: true)
        try fm.createDirectory(at: probeErrDir, withIntermediateDirectories: true)
        try setOld(probeErrDir)

        // Symlink named TemporaryDirectory.* pointing outside: MUST NOT be followed or removed.
        let symlinkDir = jmContainer.appendingPathComponent("TemporaryDirectory.symlink06")
        try fm.createSymbolicLink(atPath: symlinkDir.path, withDestinationPath: externalTarget.path)

        let roots = [
            TempDirectorySweep.TargetRoot(url: jmContainer, allowUnprefixedFoundationDirs: true),
            TempDirectorySweep.TargetRoot(url: sharedTmp, allowUnprefixedFoundationDirs: false)
        ]
        let report = TempDirectorySweep.sweep(
            roots: roots,
            now: now,
            maxAge: TempDirectorySweep.defaultMaxAge,
            openCheck: { path, _ in
                if path.hasSuffix("TemporaryDirectory.inuse04") { return .inUse }
                if path.hasSuffix("TemporaryDirectory.probeerr05") { return .unknown("simulated lsof failure") }
                return .unused
            }
        )

        precondition(!fm.fileExists(atPath: staleDiag.path), "stale diagnostics dir was not swept")
        precondition(!fm.fileExists(atPath: staleOwned.path), "stale container TemporaryDirectory.* was not swept")
        precondition(fm.fileExists(atPath: foreignBare.path), "foreign bare TemporaryDirectory.* in shared TMPDIR was deleted!")
        precondition(fm.fileExists(atPath: youngOwned.path), "young dir was deleted")
        precondition(fm.fileExists(atPath: nestedYoungDir.path), "dir with recent nested file was deleted")
        precondition(fm.fileExists(atPath: inUseDir.path), "in-use dir was deleted")
        precondition(fm.fileExists(atPath: probeErrDir.path), "probe-error dir was deleted instead of failing safe")
        precondition(fm.fileExists(atPath: externalTarget.path), "symlink target was damaged")
        precondition(report.removed.count == 2 && report.reclaimedBytes >= 128, "unexpected sweep report: \(report)")
        precondition(report.skippedYoung == 2 && report.skippedInUse == 1 && report.skippedProbeError == 1 && report.skippedUnsafe == 1,
                     "unexpected skip counts: \(report)")

        // 4. Truncated walk fails safe (never treats a capped tree as old), and lsof timeout aborts the rest of the pass.
        let edgeContainer = sandbox.appendingPathComponent("edge-checks", isDirectory: true)
        let cappedDir = edgeContainer.appendingPathComponent("TemporaryDirectory.capped01", isDirectory: true)
        try fm.createDirectory(at: cappedDir, withIntermediateDirectories: true)
        for i in 0..<3 {
            let f = cappedDir.appendingPathComponent("f\(i).tmp")
            try Data("x".utf8).write(to: f)
            try setOld(f)
        }
        try setOld(cappedDir)
        let cappedReport = TempDirectorySweep.sweep(
            roots: [TempDirectorySweep.TargetRoot(url: edgeContainer, allowUnprefixedFoundationDirs: true)],
            now: now,
            maxWalkEntries: 2,
            openCheck: { _, _ in .unused }
        )
        precondition(fm.fileExists(atPath: cappedDir.path) && cappedReport.skippedUnsafe == 1 && cappedReport.removed.isEmpty,
                     "truncated walk deleted candidate instead of failing safe: \(cappedReport)")

        let secondDir = edgeContainer.appendingPathComponent("TemporaryDirectory.aftertimeout02", isDirectory: true)
        try fm.createDirectory(at: secondDir, withIntermediateDirectories: true)
        try setOld(secondDir)
        var probedCount = 0
        let timeoutReport = TempDirectorySweep.sweep(
            roots: [TempDirectorySweep.TargetRoot(url: edgeContainer, allowUnprefixedFoundationDirs: true)],
            now: now,
            openCheck: { _, _ in
                probedCount += 1
                return .timedOut("simulated hang")
            }
        )
        precondition(timeoutReport.abortedOnTimeout && probedCount == 1 && timeoutReport.skippedProbeError == 1,
                     "lsof timeout did not abort remaining candidates: \(timeoutReport), probed=\(probedCount)")

        // 5. Real /usr/sbin/lsof check on macOS: an open FD inside a stale dir blocks deletion,
        //    and closing the FD lets the real lsof-guarded sweep remove it.
        if fm.isExecutableFile(atPath: "/usr/sbin/lsof") {
            let lsofContainer = sandbox.appendingPathComponent("lsof-only", isDirectory: true)
            let liveDir = lsofContainer.appendingPathComponent("TemporaryDirectory.reallsof07", isDirectory: true)
            try fm.createDirectory(at: liveDir, withIntermediateDirectories: true)
            let heldFile = liveDir.appendingPathComponent("held.bin")
            try Data("open".utf8).write(to: heldFile)
            try setOld(heldFile)
            try setOld(liveDir)

            let fd = open(heldFile.path, O_RDONLY)
            precondition(fd >= 0, "failed to open held file for lsof check")
            let lsofRoots = [TempDirectorySweep.TargetRoot(url: lsofContainer, allowUnprefixedFoundationDirs: true)]
            let whileOpen = TempDirectorySweep.sweep(roots: lsofRoots, now: now)
            precondition(fm.fileExists(atPath: liveDir.path), "real lsof failed to protect directory with open FD!")
            precondition(whileOpen.skippedInUse == 1 && whileOpen.removed.isEmpty,
                         "real lsof did not report open FD as inUse: \(whileOpen)")
            close(fd)

            let afterClose = TempDirectorySweep.sweep(roots: lsofRoots, now: now)
            precondition(!fm.fileExists(atPath: liveDir.path),
                         "real lsof failed to remove stale directory after FD closed: \(afterClose)")
            precondition(afterClose.removed.count == 1, "expected 1 removed after close: \(afterClose)")
        }
    }
}
