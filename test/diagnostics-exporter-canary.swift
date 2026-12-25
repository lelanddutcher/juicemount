// The report for support holds what support needs, and no credential. CI job
// mac-app compiles this with the real exporter and runs the real export:
//
//   swiftc -O -parse-as-library test/diagnostics-exporter-canary.swift \
//     app/JuiceMount/Sources/JuiceMount/Core/{DiagnosticsExporter,CredentialMarkers,HelperLog}.swift
//
// Fake secrets are built from parts, so that no scanner takes them for real ones.
import Darwin
import Foundation

/// Stands in for Core/AppIsolation.swift: the exporter then reads its logs from
/// this folder, not from the home folder.
enum AppIsolation {
    struct Scope {
        let root: String
        func child(_ name: String) -> String { root + "/" + name }
    }
    static var active: Scope?
}

@main
struct DiagnosticsExporterCanary {
    static var failures: [String] = []
    static var canaries: [String] = []

    static func expect(_ holds: Bool, _ what: String) {
        if !holds {
            failures.append(what)
            print("FAIL: \(what)")
        }
    }

    /// A new fake secret. Nothing the export writes may hold it.
    static func secret() -> String {
        let value = "canary-" + String(format: "%05d", canaries.count * 7919 + 11) + "-value"
        canaries.append(value)
        return value
    }

    static func main() async throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }
        let exporter = DiagnosticsExporter()

        try wholeFiles(exporter, root)
        try logs(exporter, root)
        lists()
        processes(exporter, root)
        try await wholeExport(root)

        guard failures.isEmpty else {
            print("FAIL: \(failures.count) checks of the diagnostics canary")
            try? fm.removeItem(at: root)
            exit(1)
        }
        print("diagnostics export: no canary escaped, safe content stayed, bounded in time: PASS")
    }

    // MARK: - Files that go or stay as a whole

    static func wholeFiles(_ exporter: DiagnosticsExporter, _ root: URL) throws {
        let prettyJSON = "{\n  \"authorization\":\n    \"\(secret())\"\n}\n"
        let urlText = "redis_url:\n  redis://\(secret())@localhost:6379\n"
        for (name, text) in [("spool.json", prettyJSON), ("errors.txt", urlText)] {
            let file = root.appendingPathComponent(name)
            try exporter.writeRedacted(text, to: file, maxBytes: 1_024)
            let out = try String(contentsOf: file, encoding: .utf8)
            expect(out.contains("content omitted") && !canaries.contains(where: out.contains), "\(name) is left out as a whole")
        }
        let status = root.appendingPathComponent("status.txt")
        try exporter.writeRedacted("safe status: ok\n", to: status, maxBytes: 1_024)
        expect(try String(contentsOf: status, encoding: .utf8) == "safe status: ok\n", "safe text is unchanged")
    }

    // MARK: - Logs

    static func app(_ message: String) -> String {
        "{\"time\":\"2026-01-02T15:04:05.123456-08:00\",\"level\":\"INFO\",\"msg\":\"\(message)\"}\n"
    }

    static func jfs(_ message: String) -> String {
        "2026/01/02 15:04:05.000000 juicefs[42] <INFO>: \(message)\n"
    }

    static func filler(_ bytes: Int, _ tag: String) -> String {
        var text = ""
        var size = 0
        var number = 0
        while size < bytes {
            let line = app("[swift] \(tag) line \(number) " + String(repeating: "x", count: 100))
            text += line
            size += line.utf8.count
            number += 1
        }
        return text
    }

    static func excerpt(_ exporter: DiagnosticsExporter, _ root: URL, _ text: String, limit: Int = 1 << 20) throws -> String {
        let source = root.appendingPathComponent("source.log")
        let dest = root.appendingPathComponent("excerpt.log")
        try Data(text.utf8).write(to: source)
        try exporter.copyRedactedLog(of: source, to: dest, maxBytes: UInt64(limit))
        let out = String(decoding: try Data(contentsOf: dest), as: UTF8.self)
        expect(out.utf8.count <= limit, "an excerpt is no longer than its limit")
        return out
    }

    /// One log case: none of the secrets made since `from`, and `keeps` stay.
    static func check(_ name: String, _ out: String, from: Int, keeps: [String]) {
        expect(!canaries[from...].contains(where: out.contains), "\(name): a secret got through")
        for text in keeps {
            expect(out.contains(text), "\(name): lost \(text)")
        }
    }

    static func logs(_ exporter: DiagnosticsExporter, _ root: URL) throws {
        var from = canaries.count
        var out = try excerpt(exporter, root, app("[swift] one") + app("[swift] two"))
        expect(out == app("[swift] one") + app("[swift] two"), "a safe log is unchanged, without a first line of the export")

        // The lines of one entry, in a log that is not too large.
        out = try excerpt(exporter, root, app("before") + jfs("event: config\napi_key:\n  \(secret())") + jfs("after"))
        check("label and value in one entry", out, from: from, keeps: ["\"before\"", "<INFO>: after"])
        expect(out.hasPrefix("(export: 1 entries left out"), "the first line says how many entries were left out")

        // A log with no entry start at all is one entry.
        from = canaries.count
        out = try excerpt(exporter, root, "event: config\napi_key:\n  \(secret())\n")
        check("plain text", out, from: from, keeps: [])

        // The value is in the next entry.
        from = canaries.count
        out = try excerpt(exporter, root, app("first") + app("api_key:") + app("  \(secret())") + app("third"))
        check("label and value in two records", out, from: from, keeps: ["\"first\"", "\"third\""])
        from = canaries.count
        out = try excerpt(exporter, root, jfs("password =") + jfs(secret()) + jfs("third"))
        check("label and value in two juicefs entries", out, from: from, keeps: ["<INFO>: third"])

        // The token of the control port.
        from = canaries.count
        let token = String(repeating: "5e7c", count: 16)
        canaries.append(token)
        out = try excerpt(exporter, root, app("first") + app("[swift] X-JM-Control-Token: " + token) + app("third"))
        check("control port token", out, from: from, keeps: ["\"first\"", "\"third\""])

        // A private key: as lines of one entry, and as one entry a line.
        let begin = "-----BEGIN RSA " + "PRIVATE KEY-----"
        let end = "-----END RSA " + "PRIVATE KEY-----"
        from = canaries.count
        let body = (0..<30).map { _ in secret() }
        out = try excerpt(exporter, root, app("first") + jfs("loaded\n\(begin)\n" + body.joined(separator: "\n") + "\n\(end)") + jfs("third"))
        check("private key in one entry", out, from: from, keeps: ["\"first\"", "<INFO>: third"])
        out = try excerpt(exporter, root, app("first") + jfs(begin) + body.map(jfs).joined() + jfs(end) + jfs("third"))
        check("private key, one entry a line", out, from: from, keeps: ["\"first\"", "<INFO>: third"])
        // Its first line is gone (an older file).
        out = try excerpt(exporter, root, body.map(jfs).joined() + jfs(end) + jfs("third"))
        check("private key without its first line", out, from: from, keeps: ["<INFO>: third"])

        // A secret at the cut: the label is above the limit, the value below it.
        from = canaries.count
        let limit = 64 * 1024
        let value = secret()
        let tail = filler(limit - 600, "tail")
        let split = jfs("event: config\napi_key:" + String(repeating: " ", count: 2_000) + "\n  \(value)")
        out = try excerpt(exporter, root, filler(3 << 20, "old") + split + tail, limit: limit)
        check("secret at the cut", out, from: from, keeps: ["tail line 0 "])
        expect(out.hasPrefix("(export: cut: the oldest "), "the first line says what was cut")
        expect(out.split(separator: "\n").dropFirst().first?.hasPrefix("{\"time\":") == true, "a cut log starts at a whole entry")
        // The same at every place of the cut: the label is one entry and the
        // value the next, and the cut falls before, inside or after the label.
        let labelled = jfs("api_key:" + String(repeating: " ", count: 1_000)) + jfs(value)
        let newer = filler(2 << 10, "new")
        for extra in stride(from: 0, through: 1_600, by: 50) {
            out = try excerpt(exporter, root, filler(8 << 10, "old") + labelled + newer, limit: newer.utf8.count + extra + 400)
            if out.contains(value) {
                expect(false, "secret at the cut: it gets through at \(extra) bytes above the newer part")
                break
            }
        }

        // An entry that starts before what is read: its label is never seen, so
        // what is left of it must go. The newer entries are all left out here,
        // so the limit alone would have room for it.
        from = canaries.count
        let late = secret()
        let long = jfs("api_key:\n" + String(repeating: "  .\n", count: 650_000) + "  \(late)")
        let newerUnsafe = String(repeating: app("[swift] token " + String(repeating: "x", count: 100)), count: 11_000)
        out = try excerpt(exporter, root, long + newerUnsafe + app("after"), limit: 3 << 20)
        check("an entry that started before what is read", out, from: from, keeps: ["\"after\""])

        // 9 MB, a secret in the middle, within the newest 5 MB.
        from = canaries.count
        let big = filler(5 << 20, "early") + app("[swift] just before") + app("[swift] api_key=\(secret())")
            + app("[swift] just after") + filler(4 << 20, "late")
        let started = Date()
        let largeLimit = 5 * 1024 * 1024
        out = try excerpt(exporter, root, big, limit: largeLimit)
        print("excerpt of a log of \(big.utf8.count) bytes: \(out.utf8.count) bytes in \(Date().timeIntervalSince(started)) s")
        check("secret in the middle of a large log", out, from: from, keeps: ["just before", "just after", "late line 0 "])
        expect(out.utf8.count > largeLimit - 1_024, "a large log fills its limit")
        let first = out.prefix { $0 != "\n" }
        expect(first.contains("cut: the oldest ") && first.contains("1 entries left out"), "the first line of a large log says what is missing: \(first)")
    }

    // MARK: - Lists

    static func lists() {
        let plugins = DiagnosticsExporter.ownPlugins("""
             com.apple.CryptoTokenKit.pivtoken(1.0)
        +    com.juicemount.app.thumbnails(0.5.2)
             com.example.private-tool(2.0)
        -    com.lelanddutcher.juicemount.thumbnails(0.4.0)

        """)
        expect(plugins == "+    com.juicemount.app.thumbnails(0.5.2)\n-    com.lelanddutcher.juicemount.thumbnails(0.4.0)\n(2 other plug-ins of this Mac are not listed)\n", "only our plug-ins, and the count of the others")
        expect(!CredentialMarkers.found(in: plugins), "the list of our plug-ins holds no marker")

        let password = secret()
        let mounts = DiagnosticsExporter.mountReport("""
        /dev/disk3s1s1 on / (apfs, sealed, local, read-only, journaled)
        127.0.0.1:/juicemount on /Volumes/Films (nfs, nodev, nosuid, mounted by someone)
        JuiceFS:films on /Users/someone/.juicemount/fuse-internal (macfuse, local, synchronous)
        nas.example:/export on /Volumes/Archive (nfs)
        //someone:\(password)@localhost/share on /Volumes/Local Share (smbfs, nodev)
        //someone@fileserver.example/private on /Volumes/private (smbfs, nodev)
        localhost:/other on /Volumes/Token Films (nfs)
        map auto_home on /System/Volumes/Data/home (autofs, automounted)
        """)
        for shown in ["on /Volumes/Films (nfs", "(macfuse", "/Volumes/Archive", "//localhost/share on /Volumes/Local Share",
                      "(3 other volumes are not listed)", "(1 lines left out"] {
            expect(mounts.text.contains(shown), "mount.txt shows \(shown)")
        }
        for hidden in [password, "fileserver", "auto_home", "Token Films"] {
            expect(!mounts.text.contains(hidden), "mount.txt does not show \(hidden)")
        }
        expect(mounts.ownMountPoints == ["/Volumes/Films", "/Users/someone/.juicemount/fuse-internal", "/Volumes/Local Share"], "df is asked for our volumes: \(mounts.ownMountPoints)")

        let df = DiagnosticsExporter.dfReport("""
        Filesystem            Size   Used  Avail Capacity  Mounted on
        /dev/disk3s1s1       926Gi   11Gi  400Gi     3%    /
        127.0.0.1:/juicemount 1.0Pi  1.0Gi  1.0Pi    1%    /Volumes/Films
        nas.example:/export  9.0Ti  1.0Ti  8.0Ti    12%    /Volumes/Archive
        """, mountPoints: ["/", "/Volumes/Films"])
        expect(df.contains("Filesystem") && df.contains(" /\n") && df.contains("/Volumes/Films") && !df.contains("Archive"), "df.txt has the start disk and our volumes")

        expect(DiagnosticsExporter.nfsstatTool { _ in true } == "/usr/bin/nfsstat", "nfsstat is taken from /usr/bin")
        expect(DiagnosticsExporter.nfsstatTool { $0 == "/usr/sbin/nfsstat" } == "/usr/sbin/nfsstat", "then from the old place")
    }

    // MARK: - Child processes

    static func processes(_ exporter: DiagnosticsExporter, _ root: URL) {
        // Exercise timeout while both pipe readers continue draining output.
        for _ in 0..<10 {
            let result = exporter.runProcess(launchPath: "/usr/bin/yes",
                                             args: ["flood"], timeout: 0.01)
            guard result.stdout.utf8.count <= 1 * 1_024 * 1_024,
                  result.stderr.utf8.count <= 1 * 1_024 * 1_024 else {
                fatalError("process output exceeded its cap")
            }
        }
        // The shell exits while its child keeps stdout open past the reader
        // deadline. Late output must not mutate storage owned by the caller.
        let marker = root.appendingPathComponent("late-writer-complete")
        let readers = DispatchGroup()
        let late = exporter.runProcess(launchPath: "/bin/sh",
                                       args: ["-c", "(sleep 6; printf late-output; printf done > \"$1\") & exec /usr/bin/true", "diagnostics-canary", marker.path],
                                       timeout: 0.5, captureCompletion: readers)
        guard !late.stdout.contains("late-output") else {
            fatalError("process output changed after the reader deadline")
        }
        guard readers.wait(timeout: .now() + 10) == .success,
              (try? String(contentsOf: marker, encoding: .utf8)) == "done",
              !late.stdout.contains("late-output") else {
            fatalError("late writer or capture readers did not complete independently of returned output")
        }
    }

    // MARK: - The whole export, on this Mac

    /// A service that takes a connection and never answers.
    static func silentService() -> String {
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        let bound = withUnsafeMutablePointer(to: &address) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) { raw in
                bind(fd, raw, length) == 0 && listen(fd, 16) == 0 && getsockname(fd, raw, &length) == 0
            }
        }
        precondition(bound, "no listener")
        return "127.0.0.1:\(UInt16(bigEndian: address.sin_port))"
    }

    static func wholeExport(_ root: URL) async throws {
        let fm = FileManager.default
        let scope = root.appendingPathComponent("scope")
        for folder in ["logs", ".juicefs"] {
            try fm.createDirectory(at: scope.appendingPathComponent(folder), withIntermediateDirectories: true)
        }
        AppIsolation.active = AppIsolation.Scope(root: scope.path)
        defer { AppIsolation.active = nil }
        let from = canaries.count
        let key = "-----BEGIN " + "PRIVATE KEY-----\n" + secret() + "\n-----END " + "PRIVATE KEY-----"
        let current = filler(5 << 20, "early") + app("[swift] token=\(secret())") + filler(4 << 20, "late")
        try Data(current.utf8).write(to: scope.appendingPathComponent("logs/juicemount.log"))
        let older = filler(2 << 20, "older") + app("api_key:") + app(secret()) + app("older end")
        try Data(older.utf8).write(to: scope.appendingPathComponent("logs/juicemount.log.1"))
        let fuse = jfs("start") + jfs("key file\n\(key)") + jfs("password:\n  \(secret())") + jfs("juicefs end")
        try Data(fuse.utf8).write(to: scope.appendingPathComponent(".juicefs/juicefs.log"))

        let exporter = DiagnosticsExporter(metricsAddr: silentService())
        let files = try await export(exporter, root, "real tools, a service that does not answer", from: from)

        // What the runner's own plug-ins would have done to the old rule.
        let all = exporter.runProcess(launchPath: "/usr/bin/pluginkit", args: ["-m"], timeout: 30).stdout
        let marked = all.split(separator: "\n").filter { CredentialMarkers.found(in: String($0)) }
        print("pluginkit -m on this Mac: \(all.split(separator: "\n").count) lines, \(marked.count) with a marker:")
        marked.forEach { print("  \($0)") }

        for name in ["pluginkit.txt", "mount.txt", "df.txt", "nfsstat.txt", "errors.txt"] {
            print("----- \(name)\n\(files[name] ?? "(not in the zip)")")
        }
        let log = files["juicemount.log"] ?? ""
        print("----- first line of juicemount.log\n\(log.prefix { $0 != "\n" })")
        expect(log.utf8.count > 4 << 20 && log.contains("late line 0 "), "the zip has the newest part of the 9 MB log")
        expect(files["juicemount.log.1"]?.contains("older end") == true, "the zip has the older log")
        expect(files["juicefs.log"]?.contains("juicefs end") == true, "the zip has the juicefs log")
        expect(files["pluginkit.txt"]?.contains("other plug-ins") == true, "pluginkit.txt is a list, not an omission")
        expect(files["mount.txt"]?.contains("other volumes are not listed") == true, "mount.txt is a list")
        expect(files["df.txt"]?.contains(" /\n") == true, "df.txt has the start disk")
        expect(files["nfsstat.txt"] != nil && files["errors.txt"]?.contains("nfsstat") != true, "nfsstat ran")
        expect(files["fileproviderctl-dump.txt"] == nil, "no dump of the file providers")

        // Every tool hangs.
        let hang = root.appendingPathComponent("hang")
        try Data("#!/bin/sh\nexec /bin/sleep 120\n".utf8).write(to: hang)
        try fm.setAttributes([.posixPermissions: 0o755], ofItemAtPath: hang.path)
        for tool in ["/usr/bin/pluginkit", "/sbin/mount", "/bin/df", "/usr/bin/nfsstat", "/usr/bin/log",
                     "/usr/bin/sw_vers", "/usr/bin/pgrep"] {
            exporter.toolStandIns[tool] = hang.path
        }
        let hung = try await export(exporter, root, "every tool hangs, a service that does not answer", from: from)
        expect(hung["juicemount.log"]?.contains("late line 0 ") == true, "the log is in the zip when everything hangs")
        expect(hung["mount.txt"] == "(mount did not answer)\n", "mount.txt says that mount did not answer")
        expect(hung["pluginkit.txt"] == "(pluginkit did not answer)\n", "pluginkit.txt says that pluginkit did not answer")
    }

    static func export(_ exporter: DiagnosticsExporter, _ root: URL, _ name: String,
                       from: Int) async throws -> [String: String] {
        let fm = FileManager.default
        let zip = root.appendingPathComponent("export.zip")
        let started = Date()
        try await exporter.export(to: zip)
        let seconds = Date().timeIntervalSince(started)
        expect(seconds < 60, "\(name): took \(seconds) s")

        let extracted = root.appendingPathComponent("extracted-\(UUID().uuidString)")
        try fm.createDirectory(at: extracted, withIntermediateDirectories: true)
        let ditto = exporter.runProcess(launchPath: "/usr/bin/ditto", args: ["-x", "-k", zip.path, extracted.path], timeout: 60)
        guard ditto.exitCode == 0, let folder = try fm.contentsOfDirectory(atPath: extracted.path).first else {
            fatalError("ditto: \(ditto.stderr)")
        }
        let unpacked = extracted.appendingPathComponent(folder)
        var files: [String: String] = [:]
        let size = try fm.attributesOfItem(atPath: zip.path)[.size] as? Int ?? 0
        print("===== zip, \(name): \(size) bytes, made in \(String(format: "%.1f", seconds)) s")
        for file in try fm.contentsOfDirectory(atPath: unpacked.path).sorted() {
            let data = try Data(contentsOf: unpacked.appendingPathComponent(file))
            let text = String(decoding: data, as: UTF8.self)
            files[file] = text
            print(String(format: "%10d  ", data.count) + file)
            expect(!canaries[from...].contains(where: text.contains), "\(name): \(file) holds a secret")
        }
        return files
    }
}
