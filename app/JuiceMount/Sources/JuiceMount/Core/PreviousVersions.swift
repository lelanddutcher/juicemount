import Foundation

/// Manager version history client and pure state helpers (M2 V-5).
///
/// Talks to the Manager's existing `/api/history`, `/api/history/list`,
/// `/api/history/versions`, `/api/history/restore`, and `/api/trash/op`
/// endpoints (`internal/manager/history_api.go`, `trash_volume.go`).
///
/// Auth note: on `origin/main`, all `/api/history*` routes use `a.auth`
/// (`X-JuiceMount-Admin-Key` when configured, or open when `adminKey == ""`).
/// This client never sends Mac enrollment tokens to endpoints that do not
/// accept them and never persists an admin key to disk.
enum PreviousVersions {
    static let adminKeyHeader = "X-JuiceMount-Admin-Key"
    static let defaultDestMountPrefixes = ["/jfs"]

    /// Strips Unicode format characters (bidi overrides, zero-width spaces)
    /// and turns control characters into spaces so untrusted Manager text
    /// cannot reorder or spoof UI labels.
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
        var path: String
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
            state: String = "",
            skip: String = "",
            folders: [Folder] = [],
            gone: [Folder] = [],
            files: [FileEntry] = [],
            kinds: [String: Int] = [:],
            more: Bool = false
        ) {
            self.path = path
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
            path = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .path) ?? "/")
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
        var name: String
        var size: Int64
        var savedAtMS: Int64

        var id: String { name }
        var savedAt: Date { Date(timeIntervalSince1970: Double(savedAtMS) / 1000.0) }

        enum CodingKeys: String, CodingKey {
            case name, size
            case savedAtMS = "saved_at"
        }

        init(name: String, size: Int64, savedAtMS: Int64) {
            self.name = name
            self.size = size
            self.savedAtMS = savedAtMS
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            name = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .name) ?? "")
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
        var restoredAt: String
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
            self.restoredAt = restoredAt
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
            restoredAt = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .restoredAt) ?? "")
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

    /// 202 Accepted response from POST /api/history/restore and GET /api/trash/op (`trashOp`).
    struct AsyncOpStatus: Decodable, Equatable, Sendable {
        var id: String
        var kind: String
        var running: Bool
        var done: Int
        var total: Int
        var result: RestoreResult?
        var error: String

        enum CodingKeys: String, CodingKey {
            case id, kind, running, done, total, result, error
        }

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            id = try c.decodeIfPresent(String.self, forKey: .id) ?? ""
            kind = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .kind) ?? "")
            running = try c.decodeIfPresent(Bool.self, forKey: .running) ?? false
            done = try c.decodeIfPresent(Int.self, forKey: .done) ?? 0
            total = try c.decodeIfPresent(Int.self, forKey: .total) ?? 0
            result = try c.decodeIfPresent(RestoreResult.self, forKey: .result)
            error = PreviousVersions.cleanText(try c.decodeIfPresent(String.self, forKey: .error) ?? "")
        }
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

    /// True when the Manager has version history available, none of the
    /// top-level folders are enabled, and there are no preserved folders
    /// from earlier runs.
    static func isHistorySwitchedOff(summary: StatusSummary, rootList: ListResponse) -> Bool {
        guard summary.available else { return false }
        let anyEnabled = !summary.settings.folders.isEmpty
            || summary.folders.contains(where: { $0.on })
            || rootList.folders.contains(where: { $0.on })
        return !anyEnabled && rootList.gone.isEmpty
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

    // MARK: - URL, auth, timezone, and Finder path helpers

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

    /// Minutes east of UTC at `savedAtMS`, clamped to Manager's accepted
    /// `-1440...1440` window (`internal/manager/history_api.go:520`).
    static func restoreZoneMinutes(savedAtMS: Int64, timeZone: TimeZone = .current) -> Int {
        let date = Date(timeIntervalSince1970: Double(savedAtMS) / 1000.0)
        let minutes = timeZone.secondsFromGMT(for: date) / 60
        return min(max(minutes, -24 * 60), 24 * 60)
    }

    /// Strips Manager's mount prefix (e.g. `/jfs/`) to present a clean
    /// volume-relative path in the UI.
    static func displayVolumePath(_ restoredAt: String, destMountPrefixes: [String] = defaultDestMountPrefixes) -> String {
        var cleaned = cleanText(restoredAt).trimmingCharacters(in: .whitespacesAndNewlines)
        for prefix in destMountPrefixes {
            let norm = prefix.hasSuffix("/") ? prefix : prefix + "/"
            if cleaned.hasPrefix(norm) {
                cleaned = String(cleaned.dropFirst(norm.count))
                break
            }
        }
        while cleaned.hasPrefix("/") { cleaned.removeFirst() }
        return cleaned
    }

    /// Maps a Manager volume path (`restored_at`) to a local Finder URL inside
    /// `mountPoint`, rejecting empty paths or `..` traversal components.
    static func localFileURL(
        forRestoredPath restoredAt: String,
        mountPoint: String,
        destMountPrefixes: [String] = defaultDestMountPrefixes
    ) -> URL? {
        let rel = displayVolumePath(restoredAt, destMountPrefixes: destMountPrefixes)
        guard !rel.isEmpty else { return nil }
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

    static func trashOpRequest(baseURL: URL, adminKey: String? = nil) throws -> URLRequest {
        try makeRequest(baseURL: baseURL, path: "/api/trash/op", adminKey: adminKey, timeout: 15)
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

    /// Async HTTP client with injectable transport for deterministic probes.
    struct Client: Sendable {
        typealias Transport = @Sendable (URLRequest) async throws -> (Data, HTTPURLResponse)

        let baseURL: URL
        let adminKey: String?
        let transport: Transport
        let pollDelayNanoseconds: UInt64
        let maxPollAttempts: Int

        private static let ephemeralSession: URLSession = {
            let cfg = URLSessionConfiguration.ephemeral
            cfg.timeoutIntervalForRequest = 30
            cfg.timeoutIntervalForResource = 45
            cfg.waitsForConnectivity = false
            cfg.requestCachePolicy = .reloadIgnoringLocalAndRemoteCacheData
            cfg.urlCache = nil
            cfg.httpCookieStorage = nil
            return URLSession(configuration: cfg)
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
            transport: @escaping Transport = Client.liveTransport,
            pollDelayNanoseconds: UInt64 = 500_000_000,
            maxPollAttempts: Int = 60
        ) {
            self.baseURL = baseURL
            self.adminKey = adminKey
            self.transport = transport
            self.pollDelayNanoseconds = pollDelayNanoseconds
            self.maxPollAttempts = maxPollAttempts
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

        /// Restores a version as a copy beside the file. Handles both immediate
        /// `200 OK` (`restoredJSON`) and `202 Accepted` (`trashOp`) by polling
        /// `GET /api/trash/op` until the operation completes.
        func restore(versionID: String, savedAtMS: Int64, timeZone: TimeZone = .current) async throws -> RestoreResult {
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
                return res
            }
            if http.statusCode == 202 {
                let op: AsyncOpStatus
                do {
                    op = try JSONDecoder().decode(AsyncOpStatus.self, from: data)
                } catch {
                    throw ClientError.invalidResponse
                }
                return try await pollRestoreOp(expectedID: op.id)
            }
            throw PreviousVersions.classifyFailure(statusCode: http.statusCode, data: data, endpoint: "/api/history/restore")
        }

        private func pollRestoreOp(expectedID: String) async throws -> RestoreResult {
            for _ in 0..<maxPollAttempts {
                try Task.checkCancellation()
                if pollDelayNanoseconds > 0 {
                    try await Task.sleep(nanoseconds: pollDelayNanoseconds)
                }
                let req = try PreviousVersions.trashOpRequest(baseURL: baseURL, adminKey: adminKey)
                let (data, http) = try await send(req)
                guard http.statusCode == 200 else {
                    throw PreviousVersions.classifyFailure(statusCode: http.statusCode, data: data, endpoint: "/api/trash/op")
                }
                let op: AsyncOpStatus
                do {
                    op = try JSONDecoder().decode(AsyncOpStatus.self, from: data)
                } catch {
                    throw ClientError.invalidResponse
                }
                if !expectedID.isEmpty && !op.id.isEmpty && op.id != expectedID {
                    throw ClientError.serverError(status: 409, message: "Another restore operation replaced this one on the Manager. Check the folder before retrying.")
                }
                if op.running {
                    continue
                }
                if !op.error.isEmpty {
                    throw ClientError.serverError(status: 200, message: op.error)
                }
                if let res = op.result {
                    if !res.error.isEmpty {
                        throw ClientError.serverError(status: 200, message: res.error)
                    }
                    return res
                }
                throw ClientError.invalidResponse
            }
            throw ClientError.serverError(status: 202, message: "The restore is still running on the Manager. Check the volume folder in a moment.")
        }
    }
}
