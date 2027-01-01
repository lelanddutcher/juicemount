import Foundation

/// Manager version history client and pure state helpers (M2 V-5).
///
/// Talks to the Manager's existing `/api/history`, `/api/history/list`,
/// `/api/history/versions`, `/api/history/restore`, and `/api/sources`
/// endpoints (`internal/manager/history_api.go`, `api.go`, `trash_volume.go`).
///
/// Auth note: on `origin/main`, all `/api/history*` routes use `a.auth`
/// (`X-JuiceMount-Admin-Key` when configured, or open when `adminKey == ""`).
/// This client never sends Mac enrollment tokens to endpoints that do not
/// accept them, never persists an admin key to disk, and strips
/// `X-JuiceMount-Admin-Key` on cross-origin or scheme-downgrade HTTP redirects.
enum PreviousVersions {
    static let adminKeyHeader = "X-JuiceMount-Admin-Key"
    static let fallbackDestMount = "/jfs"

    /// Strips Unicode format characters (bidi overrides, zero-width spaces)
    /// and turns control characters into spaces so untrusted Manager text
    /// cannot reorder or spoof UI labels. Use raw strings (not this helper)
    /// when constructing filesystem/Finder paths so ZWJ/emoji names match disk.
    static func cleanText(_ s: String) -> String {
        var out = String.UnicodeScalarView()
        for u in s.unicodeScalars {
            switch u.properties.generalCategory {
            case .format:
                continue
            case .control:
                out.append(" ")
            default:
                out.append(u)
            }
        }
        return String(out)
    }

    // MARK: - Wire models (matching internal/manager/history_api.go)

    struct Folder: Decodable, Equatable, Identifiable, Sendable {
        var ino: String
        var name: String
        var on: Bool
        var missing: Bool

        var id: String { ino }

        enum CodingKeys: String, CodingKey {
            case ino, name, on, missing
        }

        init(ino: String, name: String, on: Bool = false, missing: Bool = false) {
            self.ino = ino
            self.name = name
            self.on = on
            self.missing = missing
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            ino = try c.decode(String.self, forKey: .ino)
            name = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .name) ?? "")
            on = try c.decodeIfPresent(Bool.self, forKey: .on) ?? false
            missing = try c.decodeIfPresent(Bool.self, forKey: .missing) ?? false
        }
    }

    struct Settings: Decodable, Equatable, Sendable {
        var folders: [String]
        var kinds: [String]
        var maxSize: Int64
        var allDays: Int
        var hourlyDays: Int
        var spaceLimit: Int64
        var goneDays: Int

        enum CodingKeys: String, CodingKey {
            case folders, kinds
            case maxSize = "max_size"
            case allDays = "all_days"
            case hourlyDays = "hourly_days"
            case spaceLimit = "space_limit"
            case goneDays = "gone_days"
        }

        init(
            folders: [String] = [],
            kinds: [String] = [],
            maxSize: Int64 = 0,
            allDays: Int = 0,
            hourlyDays: Int = 0,
            spaceLimit: Int64 = 0,
            goneDays: Int = 0
        ) {
            self.folders = folders
            self.kinds = kinds
            self.maxSize = maxSize
            self.allDays = allDays
            self.hourlyDays = hourlyDays
            self.spaceLimit = spaceLimit
            self.goneDays = goneDays
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            folders = try c.decodeIfPresent([String].self, forKey: .folders) ?? []
            kinds = (try c.decodeIfPresent([String].self, forKey: .kinds) ?? []).map(PreviousVersions.cleanText)
            maxSize = try c.decodeIfPresent(Int64.self, forKey: .maxSize) ?? 0
            allDays = try c.decodeIfPresent(Int.self, forKey: .allDays) ?? 0
            hourlyDays = try c.decodeIfPresent(Int.self, forKey: .hourlyDays) ?? 0
            spaceLimit = try c.decodeIfPresent(Int64.self, forKey: .spaceLimit) ?? 0
            goneDays = try c.decodeIfPresent(Int.self, forKey: .goneDays) ?? 0
        }
    }

    /// GET /api/history response (`historyJSON`).
    struct StatusSummary: Decodable, Equatable, Sendable {
        var available: Bool
        var folders: [Folder]
        var settings: Settings
        var zone: String
        var status: String

        enum CodingKeys: String, CodingKey {
            case available, folders, settings, zone, status
        }

        init(
            available: Bool,
            folders: [Folder] = [],
            settings: Settings = Settings(),
            zone: String = "",
            status: String = ""
        ) {
            self.available = available
            self.folders = folders
            self.settings = settings
            self.zone = zone
            self.status = status
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            available = try c.decodeIfPresent(Bool.self, forKey: .available) ?? false
            folders = try c.decodeIfPresent([Folder].self, forKey: .folders) ?? []
            settings = try c.decodeIfPresent(Settings.self, forKey: .settings) ?? Settings()
            zone = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .zone) ?? "")
            status = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .status) ?? "")
        }
    }

    /// One file row from GET /api/history/list (`historyFileJSON`).
    struct FileEntry: Decodable, Equatable, Identifiable, Sendable {
        var name: String
        /// Raw filename bytes encoded as base64url (passed back verbatim as `key`).
        var key: String
        var live: Bool
        var size: Int64
        var savedAtMS: Int64
        var versions: Int
        var lastAtMS: Int64
        var skip: String
        var inPlace: Bool
        var beside: [String]

        var id: String { key }
        var savedAt: Date? { savedAtMS > 0 ? Date(timeIntervalSince1970: Double(savedAtMS) / 1000.0) : nil }
        var lastAt: Date? { lastAtMS > 0 ? Date(timeIntervalSince1970: Double(lastAtMS) / 1000.0) : nil }
        var canInspect: Bool { versions > 0 || !beside.isEmpty }

        enum CodingKeys: String, CodingKey {
            case name, key, live, size, versions, skip, beside
            case savedAtMS = "saved_at"
            case lastAtMS = "last_at"
            case inPlace = "in_place"
        }

        init(
            name: String,
            key: String,
            live: Bool = true,
            size: Int64 = 0,
            savedAtMS: Int64 = 0,
            versions: Int = 0,
            lastAtMS: Int64 = 0,
            skip: String = "",
            inPlace: Bool = false,
            beside: [String] = []
        ) {
            self.name = name
            self.key = key
            self.live = live
            self.size = size
            self.savedAtMS = savedAtMS
            self.versions = versions
            self.lastAtMS = lastAtMS
            self.skip = skip
            self.inPlace = inPlace
            self.beside = beside
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            name = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .name) ?? "")
            key = try c.decode(String.self, forKey: .key)
            live = try c.decodeIfPresent(Bool.self, forKey: .live) ?? false
            size = try c.decodeIfPresent(Int64.self, forKey: .size) ?? 0
            savedAtMS = try c.decodeIfPresent(Int64.self, forKey: .savedAtMS) ?? 0
            versions = try c.decodeIfPresent(Int.self, forKey: .versions) ?? 0
            lastAtMS = try c.decodeIfPresent(Int64.self, forKey: .lastAtMS) ?? 0
            skip = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .skip) ?? "")
            inPlace = try c.decodeIfPresent(Bool.self, forKey: .inPlace) ?? false
            beside = (try c.decodeIfPresent([String].self, forKey: .beside) ?? []).map(PreviousVersions.cleanText)
        }
    }

    /// GET /api/history/list response (`historyListJSON`).
    struct ListResponse: Decodable, Equatable, Sendable {
        /// Sanitized folder path for UI display.
        var path: String
        /// Unsanitized volume-relative folder path (preserves ZWJ/emoji for Finder reveal).
        var rawPath: String
        var state: String
        var skip: String
        var folders: [Folder]
        var gone: [Folder]
        var files: [FileEntry]
        var kinds: [String: Int]
        var more: Bool

        enum CodingKeys: String, CodingKey {
            case path, state, skip, folders, gone, files, kinds, more
        }

        init(
            path: String = "/",
            rawPath: String? = nil,
            state: String = "",
            skip: String = "",
            folders: [Folder] = [],
            gone: [Folder] = [],
            files: [FileEntry] = [],
            kinds: [String: Int] = [:],
            more: Bool = false
        ) {
            self.rawPath = rawPath ?? path
            self.path = PreviousVersions.cleanText(path)
            self.state = state
            self.skip = skip
            self.folders = folders
            self.gone = gone
            self.files = files
            self.kinds = kinds
            self.more = more
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            let raw = try c.decodeIfPresent(String.self, forKey: .path) ?? "/"
            rawPath = raw
            path = PreviousVersions.cleanText(raw)
            state = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .state) ?? "")
            skip = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .skip) ?? "")
            folders = try c.decodeIfPresent([Folder].self, forKey: .folders) ?? []
            gone = try c.decodeIfPresent([Folder].self, forKey: .gone) ?? []
            files = try c.decodeIfPresent([FileEntry].self, forKey: .files) ?? []
            kinds = try c.decodeIfPresent([String: Int].self, forKey: .kinds) ?? [:]
            more = try c.decodeIfPresent(Bool.self, forKey: .more) ?? false
        }
    }

    /// One restorable version from GET /api/history/versions (`historyVersionJSON`).
    struct VersionEntry: Decodable, Equatable, Identifiable, Sendable {
        var id: String
        var savedAtMS: Int64
        var replacedAtMS: Int64
        var size: Int64
        var name: String
        var who: String
        var waiting: Bool

        var savedAt: Date { Date(timeIntervalSince1970: Double(savedAtMS) / 1000.0) }
        var replacedAt: Date { Date(timeIntervalSince1970: Double(replacedAtMS) / 1000.0) }

        enum CodingKeys: String, CodingKey {
            case id, size, name, who, waiting
            case savedAtMS = "saved_at"
            case replacedAtMS = "replaced_at"
        }

        init(
            id: String,
            savedAtMS: Int64,
            replacedAtMS: Int64,
            size: Int64,
            name: String = "",
            who: String = "",
            waiting: Bool = false
        ) {
            self.id = id
            self.savedAtMS = savedAtMS
            self.replacedAtMS = replacedAtMS
            self.size = size
            self.name = name
            self.who = who
            self.waiting = waiting
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            id = try c.decode(String.self, forKey: .id)
            savedAtMS = try c.decodeIfPresent(Int64.self, forKey: .savedAtMS) ?? 0
            replacedAtMS = try c.decodeIfPresent(Int64.self, forKey: .replacedAtMS) ?? 0
            size = try c.decodeIfPresent(Int64.self, forKey: .size) ?? 0
            name = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .name) ?? "")
            who = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .who) ?? "")
            waiting = try c.decodeIfPresent(Bool.self, forKey: .waiting) ?? false
        }
    }

    /// One ordinary beside-save kept by the app (`besideJSON`).
    struct BesideEntry: Decodable, Equatable, Identifiable, Sendable {
        /// Sanitized display name.
        var name: String
        /// Unsanitized on-disk filename (preserves ZWJ/emoji for Finder reveal).
        var rawName: String
        var size: Int64
        var savedAtMS: Int64

        var id: String { rawName }
        var savedAt: Date { Date(timeIntervalSince1970: Double(savedAtMS) / 1000.0) }

        enum CodingKeys: String, CodingKey {
            case name, size
            case savedAtMS = "saved_at"
        }

        init(name: String, rawName: String? = nil, size: Int64, savedAtMS: Int64) {
            self.rawName = rawName ?? name
            self.name = PreviousVersions.cleanText(name)
            self.size = size
            self.savedAtMS = savedAtMS
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            let raw = try c.decodeIfPresent(String.self, forKey: .name) ?? ""
            rawName = raw
            name = PreviousVersions.cleanText(raw)
            size = try c.decodeIfPresent(Int64.self, forKey: .size) ?? 0
            savedAtMS = try c.decodeIfPresent(Int64.self, forKey: .savedAtMS) ?? 0
        }
    }

    /// GET /api/history/versions response (`historyVersionsJSON`).
    struct VersionsResponse: Decodable, Equatable, Sendable {
        var name: String
        var key: String
        var live: Bool
        var versions: [VersionEntry]
        var beside: [BesideEntry]
        var goneAtMS: Int64
        var leavesAtMS: Int64

        var goneAt: Date? { goneAtMS > 0 ? Date(timeIntervalSince1970: Double(goneAtMS) / 1000.0) : nil }
        var leavesAt: Date? { leavesAtMS > 0 ? Date(timeIntervalSince1970: Double(leavesAtMS) / 1000.0) : nil }

        enum CodingKeys: String, CodingKey {
            case name, key, live, versions, beside
            case goneAtMS = "gone_at"
            case leavesAtMS = "leaves_at"
        }

        init(
            name: String,
            key: String,
            live: Bool = true,
            versions: [VersionEntry] = [],
            beside: [BesideEntry] = [],
            goneAtMS: Int64 = 0,
            leavesAtMS: Int64 = 0
        ) {
            self.name = name
            self.key = key
            self.live = live
            self.versions = versions
            self.beside = beside
            self.goneAtMS = goneAtMS
            self.leavesAtMS = leavesAtMS
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            name = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .name) ?? "")
            key = try c.decodeIfPresent(String.self, forKey: .key) ?? ""
            live = try c.decodeIfPresent(Bool.self, forKey: .live) ?? false
            versions = try c.decodeIfPresent([VersionEntry].self, forKey: .versions) ?? []
            beside = try c.decodeIfPresent([BesideEntry].self, forKey: .beside) ?? []
            goneAtMS = try c.decodeIfPresent(Int64.self, forKey: .goneAtMS) ?? 0
            leavesAtMS = try c.decodeIfPresent(Int64.self, forKey: .leavesAtMS) ?? 0
        }
    }

    /// POST /api/history/restore 200 OK response (`restoredJSON`).
    struct RestoreResult: Decodable, Equatable, Sendable {
        var id: String
        /// Sanitized display path.
        var restoredAt: String
        /// Unsanitized Manager `restored_at` path (preserves ZWJ/emoji for Finder reveal).
        var rawRestoredAt: String
        var renamed: Bool
        var folderGone: Bool
        var nameCut: Bool
        var items: Int
        var left: Int
        var lost: Int
        var inHistory: Int
        var error: String

        enum CodingKeys: String, CodingKey {
            case id, renamed, items, left, lost, error
            case restoredAt = "restored_at"
            case folderGone = "folder_gone"
            case nameCut = "name_cut"
            case inHistory = "in_history"
        }

        init(
            id: String = "",
            restoredAt: String = "",
            rawRestoredAt: String? = nil,
            renamed: Bool = false,
            folderGone: Bool = false,
            nameCut: Bool = false,
            items: Int = 0,
            left: Int = 0,
            lost: Int = 0,
            inHistory: Int = 0,
            error: String = ""
        ) {
            self.id = id
            self.rawRestoredAt = rawRestoredAt ?? restoredAt
            self.restoredAt = PreviousVersions.cleanText(restoredAt)
            self.renamed = renamed
            self.folderGone = folderGone
            self.nameCut = nameCut
            self.items = items
            self.left = left
            self.lost = lost
            self.inHistory = inHistory
            self.error = error
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            id = try c.decodeIfPresent(String.self, forKey: .id) ?? ""
            let raw = try c.decodeIfPresent(String.self, forKey: .restoredAt) ?? ""
            rawRestoredAt = raw
            restoredAt = PreviousVersions.cleanText(raw)
            renamed = try c.decodeIfPresent(Bool.self, forKey: .renamed) ?? false
            folderGone = try c.decodeIfPresent(Bool.self, forKey: .folderGone) ?? false
            nameCut = try c.decodeIfPresent(Bool.self, forKey: .nameCut) ?? false
            items = try c.decodeIfPresent(Int.self, forKey: .items) ?? 0
            left = try c.decodeIfPresent(Int.self, forKey: .left) ?? 0
            lost = try c.decodeIfPresent(Int.self, forKey: .lost) ?? 0
            inHistory = try c.decodeIfPresent(Int.self, forKey: .inHistory) ?? 0
            error = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .error) ?? "")
        }
    }

    /// Outcome of POST /api/history/restore.
    ///
    /// Note: Manager starts history restores with `long=false`
    /// (`internal/manager/history_api.go:517`), so `GET /api/trash/op` does not
    /// publish history-restore status. On HTTP 202 we therefore report
    /// `.inProgress` directly instead of polling `/api/trash/op`.
    enum RestoreOutcome: Equatable, Sendable {
        case completed(RestoreResult)
        case inProgress(opID: String)
    }

    private struct AcceptedOpBody: Decodable {
        var id: String?
    }

    private struct SourcesBody: Decodable {
        var destination: String?
    }

    struct TrailItem: Equatable, Identifiable, Sendable {
        var ino: String
        var name: String
        var id: String { ino }
    }

    // MARK: - Errors & plain-English copy

    enum ClientError: Error, Equatable, Sendable {
        case invalidManagerURL
        case authRequired
        case unavailable(String)
        case unsupportedManager
        case serverError(status: Int, message: String)
        case invalidResponse
        case unreachable(String)
    }

    static func userMessage(for error: ClientError) -> String {
        switch error {
        case .invalidManagerURL:
            return "No Manager address is configured. Set the Manager URL in Preferences."
        case .authRequired:
            return "This Manager requires an admin key to inspect or restore previous versions."
        case .unavailable(let detail):
            let trimmed = detail.trimmingCharacters(in: .whitespacesAndNewlines)
            return trimmed.isEmpty
                ? "Version history is unavailable on this Manager. It requires the standard install with JM_META."
                : trimmed
        case .unsupportedManager:
            return "This Manager does not support version history yet. Update the server to enable Previous Versions."
        case .serverError(_, let message):
            let trimmed = message.trimmingCharacters(in: .whitespacesAndNewlines)
            return trimmed.isEmpty ? "The Manager could not complete the request." : trimmed
        case .invalidResponse:
            return "The Manager returned an unexpected answer."
        case .unreachable(let detail):
            let trimmed = detail.trimmingCharacters(in: .whitespacesAndNewlines)
            return trimmed.isEmpty
                ? "The Manager could not be reached. Check that your server is online and reachable."
                : "The Manager could not be reached (\(trimmed))."
        }
    }

    /// True when version history is available on the Manager, but no folder is
    /// currently switched on for capturing new saves. Callers still allow
    /// browsing existing folders so previously saved versions remain accessible.
    static func isHistorySwitchedOff(summary: StatusSummary, rootList: ListResponse) -> Bool {
        guard summary.available else { return false }
        let anyEnabled = !summary.settings.folders.isEmpty
            || summary.folders.contains(where: { $0.on })
            || rootList.folders.contains(where: { $0.on })
        return !anyEnabled
    }

    static func skipReasonText(_ code: String) -> String {
        switch code {
        case "off":
            return "History is switched off here"
        case "autosave":
            return "Skipped (hidden or autosave folder)"
        case "kind":
            return "File type is not kept by history rules"
        case "too_big":
            return "File is larger than the history size limit"
        default:
            return code.isEmpty ? "" : "No history (\(code))"
        }
    }

    static func listNote(for list: ListResponse) -> String? {
        var parts: [String] = []
        if list.skip == "off" {
            parts.append("Version history is switched off for this folder. Only versions saved earlier are shown.")
        } else if list.skip == "autosave" {
            parts.append("No history here: this is a hidden folder or an app autosave folder.")
        }
        if list.state == "gone" || list.state == "in_trash" {
            let label = list.path.isEmpty ? "This folder" : list.path
            parts.append("\(label) is no longer on the volume. Restored copies land in “Restored versions” at the top of the volume.")
        }
        if list.more {
            parts.append("This folder has more items than can be shown at once.")
        }
        return parts.isEmpty ? nil : parts.joined(separator: " ")
    }

    static func versionsNote(for response: VersionsResponse, goneDays: Int?) -> String? {
        var parts: [String] = []
        if response.versions.isEmpty && response.beside.isEmpty {
            parts.append("No previous versions of this file are kept.")
        }
        if !response.live && !response.versions.isEmpty {
            if let leavesAt = response.leavesAt {
                let df = DateFormatter()
                df.dateStyle = .medium
                df.timeStyle = .none
                parts.append("The file is no longer on the volume. Its saved versions expire on \(df.string(from: leavesAt)) unless it returns.")
            } else if let goneDays, goneDays > 0 {
                parts.append("The file is no longer on the volume. Its saved versions stay for \(goneDays) days.")
            } else {
                parts.append("The file is no longer on the volume.")
            }
        }
        let otherNames = Array(Set(response.versions.compactMap { $0.name.isEmpty ? nil : $0.name })).sorted()
        if !otherNames.isEmpty {
            parts.append("Also includes earlier saves named \(otherNames.joined(separator: ", ")).")
        }
        return parts.isEmpty ? nil : parts.joined(separator: " ")
    }

    // MARK: - URL, auth, redirect, timezone, and Finder path helpers

    static func normalizedBaseURL(_ raw: String?) -> URL? {
        guard let raw else { return nil }
        var trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        while trimmed.hasSuffix("/") { trimmed.removeLast() }
        guard !trimmed.isEmpty,
              let comps = URLComponents(string: trimmed),
              let scheme = comps.scheme?.lowercased(),
              (scheme == "http" || scheme == "https"),
              let host = comps.host, !host.isEmpty else {
            return nil
        }
        return comps.url
    }

    static func isPlainHTTPToRemote(_ url: URL) -> Bool {
        guard url.scheme?.lowercased() == "http" else { return false }
        let host = (url.host ?? "").lowercased()
        return host != "localhost" && host != "::1" && !host.hasPrefix("127.")
    }

    /// Strips `X-JuiceMount-Admin-Key` whenever an HTTP redirect changes scheme,
    /// host, or effective port (including `https` → `http` downgrade).
    static func sanitizedRedirectRequest(from original: URLRequest, to redirected: URLRequest) -> URLRequest {
        guard let origURL = original.url, let newURL = redirected.url else {
            var copy = redirected
            copy.setValue(nil, forHTTPHeaderField: adminKeyHeader)
            return copy
        }
        if isSameOrigin(origURL, newURL) {
            return redirected
        }
        var copy = redirected
        copy.setValue(nil, forHTTPHeaderField: adminKeyHeader)
        return copy
    }

    private static func isSameOrigin(_ a: URL, _ b: URL) -> Bool {
        guard let sA = a.scheme?.lowercased(), let sB = b.scheme?.lowercased(), sA == sB,
              let hA = a.host?.lowercased(), let hB = b.host?.lowercased(), hA == hB else {
            return false
        }
        let defaultPort: (String) -> Int? = { $0 == "https" ? 443 : ($0 == "http" ? 80 : nil) }
        return (a.port ?? defaultPort(sA)) == (b.port ?? defaultPort(sB))
    }

    /// Minutes east of UTC at `savedAtMS`, clamped to Manager's accepted
    /// `-1440...1440` window (`internal/manager/history_api.go:520`).
    static func restoreZoneMinutes(savedAtMS: Int64, timeZone: TimeZone = .current) -> Int {
        let date = Date(timeIntervalSince1970: Double(savedAtMS) / 1000.0)
        let minutes = timeZone.secondsFromGMT(for: date) / 60
        return min(max(minutes, -24 * 60), 24 * 60)
    }

    /// Strips ONE leading Manager `destMount` prefix (matching Manager's
    /// `userPath(p) = strings.TrimSuffix(a.destMount, "/") + p`) from a raw
    /// `restored_at` path, preserving raw Unicode bytes (including ZWJ/emoji).
    /// Pass `destMount: ""` when the Manager uses no mount prefix; pass `nil`
    /// only when `/api/sources` could not be fetched (falls back to `"/jfs"`).
    static func volumeRelativePath(fromRestoredAt raw: String, destMount: String? = fallbackDestMount) -> String {
        var s = raw
        if let mount = destMount {
            var trimmedMount = mount.trimmingCharacters(in: .whitespacesAndNewlines)
            while trimmedMount.hasSuffix("/") { trimmedMount.removeLast() }
            if !trimmedMount.isEmpty {
                let prefix = trimmedMount + "/"
                if s.hasPrefix(prefix) {
                    s = String(s.dropFirst(prefix.count))
                }
            }
        }
        while s.hasPrefix("/") { s.removeFirst() }
        return s
    }

    /// Sanitized display string for a Manager `restored_at` path.
    static func displayVolumePath(_ restoredAt: String, destMount: String? = fallbackDestMount) -> String {
        cleanText(volumeRelativePath(fromRestoredAt: restoredAt, destMount: destMount))
            .trimmingCharacters(in: .whitespacesAndNewlines)
    }

    /// Maps an unsanitized volume-relative path (such as `list.rawPath + "/" + beside.rawName`,
    /// or `volumeRelativePath(fromRestoredAt: result.rawRestoredAt, destMount: ...)`)
    /// to a local Finder URL inside `mountPoint`. Preserves ZWJ/emoji scalars
    /// while rejecting NUL/control bytes, empty segments, `.` / `..` traversal,
    /// and any path escaping `mountPoint`.
    static func localFileURL(forVolumePath rawVolumePath: String, mountPoint: String) -> URL? {
        var rel = rawVolumePath
        while rel.hasPrefix("/") { rel.removeFirst() }
        guard !rel.isEmpty else { return nil }
        // Reject NUL or ASCII control characters, but preserve Unicode format
        // scalars (e.g. ZWJ U+200D) that legitimately appear in emoji filenames.
        for scalar in rel.unicodeScalars {
            if scalar.value == 0 || scalar.properties.generalCategory == .control {
                return nil
            }
        }
        let segments = rel.split(separator: "/", omittingEmptySubsequences: false)
        guard !segments.isEmpty,
              !segments.contains(where: { $0.isEmpty || $0 == "." || $0 == ".." }) else {
            return nil
        }
        let trimmedMount = mountPoint.trimmingCharacters(in: .whitespacesAndNewlines)
        guard trimmedMount.hasPrefix("/") else { return nil }
        let root = URL(fileURLWithPath: trimmedMount, isDirectory: true).standardizedFileURL
        var candidate = root
        for seg in segments {
            candidate.appendPathComponent(String(seg))
        }
        let standardized = candidate.standardizedFileURL
        let rootPrefix = root.path.hasSuffix("/") ? root.path : root.path + "/"
        guard standardized.path.hasPrefix(rootPrefix) else { return nil }
        return standardized
    }

    /// Convenience wrapper for `restored_at` values from Manager.
    static func localFileURL(
        forRestoredPath rawRestoredAt: String,
        mountPoint: String,
        destMount: String? = fallbackDestMount
    ) -> URL? {
        let rel = volumeRelativePath(fromRestoredAt: rawRestoredAt, destMount: destMount)
        return localFileURL(forVolumePath: rel, mountPoint: mountPoint)
    }

    // MARK: - Request builders

    private static func makeRequest(
        baseURL: URL,
        path: String,
        queryItems: [URLQueryItem] = [],
        method: String = "GET",
        adminKey: String? = nil,
        timeout: TimeInterval = 30
    ) throws -> URLRequest {
        guard var comps = URLComponents(url: baseURL, resolvingAgainstBaseURL: false) else {
            throw ClientError.invalidManagerURL
        }
        let basePath = comps.path.hasSuffix("/") ? String(comps.path.dropLast()) : comps.path
        comps.path = basePath + path
        if !queryItems.isEmpty {
            comps.queryItems = queryItems
        }
        guard let url = comps.url else { throw ClientError.invalidManagerURL }
        var req = URLRequest(url: url)
        req.httpMethod = method
        req.timeoutInterval = timeout
        if let key = adminKey?.trimmingCharacters(in: .whitespacesAndNewlines), !key.isEmpty {
            req.setValue(key, forHTTPHeaderField: adminKeyHeader)
        }
        return req
    }

    static func statusRequest(baseURL: URL, adminKey: String? = nil) throws -> URLRequest {
        try makeRequest(baseURL: baseURL, path: "/api/history", adminKey: adminKey)
    }

    static func sourcesRequest(baseURL: URL, adminKey: String? = nil) throws -> URLRequest {
        try makeRequest(baseURL: baseURL, path: "/api/sources", adminKey: adminKey, timeout: 10)
    }

    static func listRequest(baseURL: URL, folderIno: String? = nil, adminKey: String? = nil) throws -> URLRequest {
        let items: [URLQueryItem]
        if let folderIno, !folderIno.isEmpty {
            items = [URLQueryItem(name: "folder", value: folderIno)]
        } else {
            items = []
        }
        return try makeRequest(baseURL: baseURL, path: "/api/history/list", queryItems: items, adminKey: adminKey)
    }

    static func versionsRequest(baseURL: URL, folderIno: String, key: String, adminKey: String? = nil) throws -> URLRequest {
        try makeRequest(
            baseURL: baseURL,
            path: "/api/history/versions",
            queryItems: [
                URLQueryItem(name: "folder", value: folderIno),
                URLQueryItem(name: "key", value: key)
            ],
            adminKey: adminKey
        )
    }

    private struct RestoreRequestBody: Encodable {
        let id: String
        let zone: Int
    }

    static func restoreRequest(
        baseURL: URL,
        versionID: String,
        zoneMinutes: Int,
        adminKey: String? = nil
    ) throws -> URLRequest {
        var req = try makeRequest(
            baseURL: baseURL,
            path: "/api/history/restore",
            method: "POST",
            adminKey: adminKey,
            timeout: 35
        )
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        let clampedZone = min(max(zoneMinutes, -24 * 60), 24 * 60)
        req.httpBody = try JSONEncoder().encode(RestoreRequestBody(id: versionID, zone: clampedZone))
        return req
    }

    // MARK: - Response parsing & async client

    static func parseErrorBody(_ data: Data) -> String {
        guard let text = String(data: data, encoding: .utf8) else { return "" }
        let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
        if let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
           let errMsg = obj["error"] as? String {
            return cleanText(errMsg).trimmingCharacters(in: .whitespacesAndNewlines)
        }
        return cleanText(trimmed)
    }

    static func classifyFailure(statusCode: Int, data: Data, endpoint: String) -> ClientError {
        let body = parseErrorBody(data)
        switch statusCode {
        case 401:
            return .authRequired
        case 501:
            return .unavailable(body)
        case 404 where endpoint == "/api/history":
            return .unsupportedManager
        default:
            return .serverError(status: statusCode, message: body)
        }
    }

    /// Strips `X-JuiceMount-Admin-Key` on cross-origin or scheme-downgrade redirects.
    private final class RedirectAuthStripDelegate: NSObject, URLSessionTaskDelegate, @unchecked Sendable {
        func urlSession(
            _ session: URLSession,
            task: URLSessionTask,
            willPerformHTTPRedirection response: HTTPURLResponse,
            newRequest request: URLRequest,
            completionHandler: @escaping (URLRequest?) -> Void
        ) {
            if let orig = task.originalRequest {
                completionHandler(PreviousVersions.sanitizedRedirectRequest(from: orig, to: request))
            } else {
                var stripped = request
                stripped.setValue(nil, forHTTPHeaderField: PreviousVersions.adminKeyHeader)
                completionHandler(stripped)
            }
        }
    }

    /// Async HTTP client with injectable transport for deterministic probes.
    struct Client: Sendable {
        typealias Transport = @Sendable (URLRequest) async throws -> (Data, HTTPURLResponse)

        let baseURL: URL
        let adminKey: String?
        let transport: Transport

        private static let redirectDelegate = RedirectAuthStripDelegate()
        private static let ephemeralSession: URLSession = {
            let cfg = URLSessionConfiguration.ephemeral
            cfg.timeoutIntervalForRequest = 30
            cfg.timeoutIntervalForResource = 45
            cfg.waitsForConnectivity = false
            cfg.requestCachePolicy = .reloadIgnoringLocalAndRemoteCacheData
            cfg.urlCache = nil
            cfg.httpCookieStorage = nil
            return URLSession(configuration: cfg, delegate: redirectDelegate, delegateQueue: nil)
        }()

        static func liveTransport(_ request: URLRequest) async throws -> (Data, HTTPURLResponse) {
            let (data, response) = try await ephemeralSession.data(for: request)
            guard let http = response as? HTTPURLResponse else {
                throw ClientError.invalidResponse
            }
            return (data, http)
        }

        init(
            baseURL: URL,
            adminKey: String? = nil,
            transport: @escaping Transport = Client.liveTransport
        ) {
            self.baseURL = baseURL
            self.adminKey = adminKey
            self.transport = transport
        }

        private func send(_ request: URLRequest) async throws -> (Data, HTTPURLResponse) {
            do {
                return try await transport(request)
            } catch let err as ClientError {
                throw err
            } catch {
                throw ClientError.unreachable(cleanText(error.localizedDescription))
            }
        }

        func fetchStatus() async throws -> StatusSummary {
            let req = try PreviousVersions.statusRequest(baseURL: baseURL, adminKey: adminKey)
            let (data, http) = try await send(req)
            guard http.statusCode == 200 else {
                throw PreviousVersions.classifyFailure(statusCode: http.statusCode, data: data, endpoint: "/api/history")
            }
            do {
                return try JSONDecoder().decode(StatusSummary.self, from: data)
            } catch {
                throw ClientError.invalidResponse
            }
        }

        /// Best-effort fetch of Manager's configured `destination` mount prefix
        /// (`GET /api/sources`, e.g. `"/jfs"` or `""`). Returns `nil` if unavailable.
        func fetchDestMount() async -> String? {
            guard let req = try? PreviousVersions.sourcesRequest(baseURL: baseURL, adminKey: adminKey),
                  let (data, http) = try? await send(req),
                  http.statusCode == 200,
                  let body = try? JSONDecoder().decode(SourcesBody.self, from: data) else {
                return nil
            }
            return body.destination
        }

        func fetchList(folderIno: String? = nil) async throws -> ListResponse {
            let req = try PreviousVersions.listRequest(baseURL: baseURL, folderIno: folderIno, adminKey: adminKey)
            let (data, http) = try await send(req)
            guard http.statusCode == 200 else {
                throw PreviousVersions.classifyFailure(statusCode: http.statusCode, data: data, endpoint: "/api/history/list")
            }
            do {
                return try JSONDecoder().decode(ListResponse.self, from: data)
            } catch {
                throw ClientError.invalidResponse
            }
        }

        func fetchVersions(folderIno: String, key: String) async throws -> VersionsResponse {
            let req = try PreviousVersions.versionsRequest(baseURL: baseURL, folderIno: folderIno, key: key, adminKey: adminKey)
            let (data, http) = try await send(req)
            guard http.statusCode == 200 else {
                throw PreviousVersions.classifyFailure(statusCode: http.statusCode, data: data, endpoint: "/api/history/versions")
            }
            do {
                return try JSONDecoder().decode(VersionsResponse.self, from: data)
            } catch {
                throw ClientError.invalidResponse
            }
        }

        /// Restores a version as a copy beside the file.
        ///
        /// - HTTP `200 OK`: returns `.completed(RestoreResult)` (or throws if `error` is non-empty).
        /// - HTTP `202 Accepted`: returns `.inProgress(opID:)` directly without
        ///   polling `/api/trash/op` (Manager runs history restores with `long=false`
        ///   and does not publish them on `/api/trash/op`).
        func restore(versionID: String, savedAtMS: Int64, timeZone: TimeZone = .current) async throws -> RestoreOutcome {
            let zone = PreviousVersions.restoreZoneMinutes(savedAtMS: savedAtMS, timeZone: timeZone)
            let req = try PreviousVersions.restoreRequest(
                baseURL: baseURL,
                versionID: versionID,
                zoneMinutes: zone,
                adminKey: adminKey
            )
            let (data, http) = try await send(req)
            if http.statusCode == 200 {
                let res: RestoreResult
                do {
                    res = try JSONDecoder().decode(RestoreResult.self, from: data)
                } catch {
                    throw ClientError.invalidResponse
                }
                if !res.error.isEmpty {
                    throw ClientError.serverError(status: 200, message: res.error)
                }
                return .completed(res)
            }
            if http.statusCode == 202 {
                let body = try? JSONDecoder().decode(AcceptedOpBody.self, from: data)
                return .inProgress(opID: cleanText(body?.id ?? ""))
            }
            throw PreviousVersions.classifyFailure(statusCode: http.statusCode, data: data, endpoint: "/api/history/restore")
        }
    }
}
