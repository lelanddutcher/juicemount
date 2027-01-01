import Foundation

// MARK: - E-10 / E-20: Plain-English Server Address Resolution

/// Parses a plain hostname, IP address, Manager web URL, or Redis URL into
/// the app's Redis and Manager endpoints so first-time users never have to
/// hand-type `redis://host:port/db` and changing a NAS IP preserves existing
/// credentials/ports cleanly.
enum ServerAddressInput {
    /// Standard published ports for a JuiceMount NAS stack (server/README.md).
    static let defaultRedisPort = 30179
    static let defaultManagerPort = 30190
    static let defaultRedisDB = "/1"

    struct ResolvedEndpoints: Equatable, Sendable {
        let redisURL: String
        /// Empty means "derive http://<redis-host>:30190 automatically".
        let managerURL: String
        let host: String
        /// Non-nil only when an existing S3 endpoint override pointed at the
        /// previous Redis host and can safely follow the new host.
        let updatedS3Override: String?
    }

    enum ParseError: Error, Equatable, LocalizedError {
        case empty
        case unsupportedScheme(String)
        case invalidAddress
        case invalidPort

        var errorDescription: String? {
            switch self {
            case .empty:
                return "Enter your NAS hostname, IP address, or Manager web address."
            case .unsupportedScheme(let scheme):
                return "Unsupported address scheme \"\(scheme)\". Enter a hostname, IP address, http(s):// Manager address, or redis:// address."
            case .invalidAddress:
                return "Enter a valid hostname or IP address (for example, nas.local, 10.0.0.5, or http://10.0.0.5:30190)."
            case .invalidPort:
                return "Port numbers must be between 1 and 65535."
            }
        }
    }

    /// True when the stored Redis URL is empty or still the unconfigured
    /// loopback placeholder (`redis://127.0.0.1:6379/1`).
    static func isUnconfiguredDefaultRedisURL(_ raw: String) -> Bool {
        let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed.isEmpty { return true }
        guard let c = URLComponents(string: trimmed),
              let scheme = c.scheme?.lowercased(),
              scheme == "redis",
              (c.user ?? "").isEmpty,
              (c.password ?? "").isEmpty,
              let host = c.host?.lowercased() else {
            return false
        }
        let port = c.port ?? 6379
        let path = c.path.isEmpty ? "/1" : c.path
        return (host == "127.0.0.1" || host == "localhost" || host == "::1") && port == 6379 && path == "/1"
    }

    /// Friendly initial text for a "Server address" field derived from current
    /// preferences. Returns empty for the unconfigured loopback default so a
    /// new user sees a clean prompt rather than `127.0.0.1`.
    static func displayAddress(redisURL: String, managerURL: String) -> String {
        let trimmedManager = managerURL.trimmingCharacters(in: .whitespacesAndNewlines)
        if !trimmedManager.isEmpty {
            return trimmedManager
        }
        if isUnconfiguredDefaultRedisURL(redisURL) {
            return ""
        }
        guard let c = URLComponents(string: RedisURLCredential.split(redisURL).url),
              let host = c.host, !host.isEmpty else {
            return ""
        }
        return host
    }

    /// Resolves user-typed input (e.g. `10.0.0.5`, `nas.local`,
    /// `http://10.0.0.5:30190`, `10.0.0.5:30179`, `redis://10.0.0.5:30179/1`)
    /// into normalized Redis + Manager URLs.
    static func resolve(
        _ rawInput: String,
        existingRedisURL: String = "",
        existingManagerURL: String = "",
        existingS3Override: String = ""
    ) -> Result<ResolvedEndpoints, ParseError> {
        let cleaned = rawInput.replacingOccurrences(of: "\\s+", with: "", options: .regularExpression)
        guard !cleaned.isEmpty else { return .failure(.empty) }

        let prevRedisComponents: URLComponents? = isUnconfiguredDefaultRedisURL(existingRedisURL)
            ? nil
            : URLComponents(string: RedisURLCredential.split(existingRedisURL).url)
        let prevHost = prevRedisComponents?.host?.lowercased()

        // 1. Explicit scheme present (`://`).
        if let schemeRange = cleaned.range(of: "://") {
            let scheme = String(cleaned[..<schemeRange.lowerBound]).lowercased()
            switch scheme {
            case "redis", "rediss":
                guard var comps = URLComponents(string: cleaned),
                      let host = comps.host, !host.isEmpty else {
                    return .failure(.invalidAddress)
                }
                if let port = comps.port, !(1...65535).contains(port) {
                    return .failure(.invalidPort)
                }
                comps.scheme = scheme
                if comps.path.isEmpty || comps.path == "/" {
                    comps.path = defaultRedisDB
                }
                guard let resolvedRedis = comps.string else { return .failure(.invalidAddress) }
                let resolvedManager = updatedManagerURL(
                    existingManagerURL: existingManagerURL,
                    previousHost: prevHost,
                    newHost: host
                )
                let updatedS3 = updatedS3OverrideURL(
                    existingS3Override: existingS3Override,
                    previousHost: prevHost,
                    newHost: host
                )
                return .success(ResolvedEndpoints(
                    redisURL: resolvedRedis,
                    managerURL: resolvedManager,
                    host: host,
                    updatedS3Override: updatedS3
                ))

            case "http", "https":
                guard let comps = URLComponents(string: cleaned),
                      let host = comps.host, !host.isEmpty else {
                    return .failure(.invalidAddress)
                }
                if let port = comps.port, !(1...65535).contains(port) {
                    return .failure(.invalidPort)
                }
                let formattedHost = formatHost(host)
                let portSuffix = comps.port.map { ":\($0)" } ?? ""
                let normalizedManager = "\(scheme)://\(formattedHost)\(portSuffix)"
                let resolvedRedis = buildRedisURL(
                    host: host,
                    explicitPort: nil,
                    preserving: prevRedisComponents
                )
                let updatedS3 = updatedS3OverrideURL(
                    existingS3Override: existingS3Override,
                    previousHost: prevHost,
                    newHost: host
                )
                return .success(ResolvedEndpoints(
                    redisURL: resolvedRedis,
                    managerURL: normalizedManager,
                    host: host,
                    updatedS3Override: updatedS3
                ))

            default:
                return .failure(.unsupportedScheme(scheme))
            }
        }

        // 2. Bare host, IPv4, IPv6, or host:port (strip any accidental trailing path/slash).
        var authority = cleaned
        if let slash = authority.firstIndex(of: "/") {
            authority = String(authority[..<slash])
        }
        guard !authority.isEmpty else { return .failure(.invalidAddress) }

        // Bare unbracketed IPv6 literal (e.g. `fd7a:115c::1`).
        let colonCount = authority.filter { $0 == ":" }.count
        if colonCount > 1 && !authority.hasPrefix("[") {
            authority = "[\(authority)]"
        }

        guard let comps = URLComponents(string: "redis://\(authority)"),
              let host = comps.host, !host.isEmpty,
              (comps.user ?? "").isEmpty,
              (comps.password ?? "").isEmpty else {
            return .failure(.invalidAddress)
        }
        if let port = comps.port, !(1...65535).contains(port) {
            return .failure(.invalidPort)
        }
        // Reject malformed port text like `nas.local:abc` that URLComponents drops.
        if authority.contains(":"), !authority.hasSuffix("]") {
            guard comps.port != nil else { return .failure(.invalidPort) }
        }

        let formattedHost = formatHost(host)
        let explicitPort = comps.port
        let isExplicitManagerPort = (explicitPort == defaultManagerPort)
        let resolvedRedis = buildRedisURL(
            host: host,
            explicitPort: isExplicitManagerPort ? nil : explicitPort,
            preserving: prevRedisComponents
        )
        let resolvedManager: String
        if isExplicitManagerPort {
            resolvedManager = "http://\(formattedHost):\(defaultManagerPort)"
        } else {
            resolvedManager = updatedManagerURL(
                existingManagerURL: existingManagerURL,
                previousHost: prevHost,
                newHost: host
            )
        }
        let updatedS3 = updatedS3OverrideURL(
            existingS3Override: existingS3Override,
            previousHost: prevHost,
            newHost: host
        )
        return .success(ResolvedEndpoints(
            redisURL: resolvedRedis,
            managerURL: resolvedManager,
            host: host,
            updatedS3Override: updatedS3
        ))
    }

    /// E-20: allow explicit saved-password reuse ONLY when scheme, port, and
    /// username all match and only the host changed — never across a
    /// `rediss -> redis` TLS downgrade, a username change, or a port change.
    static func canReuseSavedPassword(fromAccount previous: String, toAccount current: String) -> Bool {
        guard previous != current,
              let prev = URLComponents(string: previous),
              let curr = URLComponents(string: current),
              let prevScheme = prev.scheme?.lowercased(),
              let currScheme = curr.scheme?.lowercased(),
              prevScheme == currScheme,
              let prevHost = prev.host?.lowercased(), !prevHost.isEmpty,
              let currHost = curr.host?.lowercased(), !currHost.isEmpty,
              prevHost != currHost else {
            return false
        }
        let prevUser = prev.user ?? ""
        let currUser = curr.user ?? ""
        let prevPort = prev.port ?? 6379
        let currPort = curr.port ?? 6379
        return prevUser == currUser && prevPort == currPort
    }

    private static func stripBrackets(_ host: String) -> String {
        if host.hasPrefix("["), host.hasSuffix("]") {
            return String(host.dropFirst().dropLast())
        }
        return host
    }

    private static func formatHost(_ host: String) -> String {
        let bare = stripBrackets(host)
        if bare.contains(":") {
            return "[\(bare)]"
        }
        return bare
    }

    private static func buildRedisURL(
        host: String,
        explicitPort: Int?,
        preserving existing: URLComponents?
    ) -> String {
        var comps = URLComponents()
        comps.scheme = existing?.scheme?.lowercased() ?? "redis"
        if comps.scheme != "redis" && comps.scheme != "rediss" {
            comps.scheme = "redis"
        }
        if let user = existing?.user, !user.isEmpty {
            comps.percentEncodedUser = RedisURLCredential.escape(user)
        }
        let cleanHost = stripBrackets(host)
        comps.host = cleanHost
        comps.port = explicitPort ?? existing?.port ?? defaultRedisPort
        let existingPath = existing?.path ?? ""
        comps.path = (existingPath.isEmpty || existingPath == "/") ? defaultRedisDB : existingPath
        if let query = existing?.percentEncodedQuery, !query.isEmpty {
            comps.percentEncodedQuery = query
        }
        return comps.string ?? "redis://\(formatHost(host)):\(explicitPort ?? defaultRedisPort)\(defaultRedisDB)"
    }

    private static func updatedManagerURL(
        existingManagerURL: String,
        previousHost: String?,
        newHost: String
    ) -> String {
        let trimmed = existingManagerURL.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty,
              let previousHost,
              var comps = URLComponents(string: trimmed),
              let mgrHost = comps.host?.lowercased(),
              mgrHost == previousHost else {
            return trimmed
        }
        comps.host = stripBrackets(newHost)
        return comps.string ?? trimmed
    }

    private static func updatedS3OverrideURL(
        existingS3Override: String,
        previousHost: String?,
        newHost: String
    ) -> String? {
        let trimmed = existingS3Override.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty,
              let previousHost,
              previousHost != newHost.lowercased(),
              var comps = URLComponents(string: trimmed),
              let s3Host = comps.host?.lowercased(),
              s3Host == previousHost else {
            return nil
        }
        comps.host = stripBrackets(newHost)
        return comps.string
    }
}

// MARK: - E-25: App Location Guard (Downloads / Disk Image / Translocation)

/// Detects when JuiceMount.app is running from an unsafe location
/// (~/Downloads, a disk image, Gatekeeper App Translocation, or a temp/Trash
/// folder) before attempting SMAppService LaunchAgent/LaunchDaemon/LoginItem
/// setup. Allows /Applications, ~/Applications (standard users), and local
/// developer build paths.
enum AppLocationGuard {
    static let refusalPrefix = "Move JuiceMount to the Applications folder"

    enum Issue: Equatable, Sendable {
        case translocated
        case diskImage
        case downloads
        case temporaryLocation

        var headline: String { "Move JuiceMount to Applications" }

        var shortExplanation: String {
            switch self {
            case .translocated:
                return "JuiceMount is running from a temporary macOS quarantine folder (usually after opening it straight from Downloads)."
            case .diskImage:
                return "JuiceMount is running from a disk image or mounted volume."
            case .downloads:
                return "JuiceMount is running from your Downloads folder."
            case .temporaryLocation:
                return "JuiceMount is running from a temporary or Trash folder."
            }
        }

        var guidance: String {
            switch self {
            case .translocated:
                return "Drag JuiceMount.app into Applications in Finder, then open it from Applications. Background helpers cannot be registered from a quarantined temporary path."
            case .diskImage:
                return "Copy JuiceMount.app into Applications, eject the disk image, and open JuiceMount from Applications before setting up background helpers."
            case .downloads, .temporaryLocation:
                return "Move JuiceMount.app into Applications and open it from there before enabling background helpers or Start at Login."
            }
        }

        var registrationRefusalMessage: String {
            "\(AppLocationGuard.refusalPrefix) before starting. \(shortExplanation) \(guidance)"
        }

        /// Translocated bundles live on a read-only randomized mount whose
        /// copy keeps the quarantine flag; Finder drag from the original
        /// location is the reliable path.
        var canOfferAutomaticMove: Bool {
            self != .translocated
        }

        /// Disk images are read-only, so installation copies rather than moves.
        var copiesInsteadOfMoves: Bool {
            self == .diskImage
        }
    }

    static func issue(
        forBundlePath rawPath: String,
        home: String = NSHomeDirectory(),
        isolated: Bool = false
    ) -> Issue? {
        if isolated { return nil }
        let trimmed = rawPath.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return nil }
        let standardized = (trimmed as NSString).standardizingPath
        guard standardized.hasSuffix(".app") else { return nil }

        let stdHome = (home as NSString).standardizingPath
        let cleanHome = stdHome.hasSuffix("/") ? String(stdHome.dropLast()) : stdHome

        if standardized.hasPrefix("/Applications/")
            || standardized.hasPrefix("/System/Applications/")
            || standardized.hasPrefix("\(cleanHome)/Applications/") {
            return nil
        }
        if trimmed.contains("/AppTranslocation/") || standardized.contains("/AppTranslocation/") {
            return .translocated
        }
        if standardized.hasPrefix("/Volumes/") {
            return .diskImage
        }
        if standardized.hasPrefix("\(cleanHome)/Downloads/") {
            return .downloads
        }
        if standardized.hasPrefix("\(cleanHome)/Desktop/")
            || standardized.hasPrefix("\(cleanHome)/.Trash/")
            || standardized.contains("/.Trashes/")
            || standardized.hasPrefix("/tmp/")
            || standardized.hasPrefix("/private/tmp/")
            || standardized.hasPrefix("/var/folders/")
            || standardized.hasPrefix("/private/var/folders/") {
            return .temporaryLocation
        }
        return nil
    }

    static func isLocationRefusal(_ rawError: String) -> Bool {
        rawError.trimmingCharacters(in: .whitespacesAndNewlines)
            .lowercased()
            .hasPrefix(refusalPrefix.lowercased())
    }
}

// MARK: - E-21: Opt-In, Fail-Silent Release Update Notice

/// Represents a newer published JuiceMount release. Read-only notice only —
/// never triggers silent downloads or automatic installation.
struct UpdateNotice: Equatable, Sendable {
    let version: String
    let build: String?
    let releaseURL: URL
}

enum UpdateCheckPolicy {
    static let defaultFeedURL = URL(string: "https://github.com/lelanddutcher/juicemount/releases/latest/download/appcast.xml")!
    static let defaultReleasesPageURL = URL(string: "https://github.com/lelanddutcher/juicemount/releases/latest")!
    static let defaultCheckInterval: TimeInterval = 24 * 60 * 60

    static func shouldCheckAutomatically(
        enabled: Bool,
        isolated: Bool,
        lastCheckedAt: Date?,
        now: Date = Date(),
        interval: TimeInterval = defaultCheckInterval
    ) -> Bool {
        guard enabled, !isolated else { return false }
        guard let lastCheckedAt else { return true }
        return now.timeIntervalSince(lastCheckedAt) >= interval
    }

    /// Parses a dotted release version (`0.5.3` or `v0.5.3`). Rejects
    /// pre-release strings containing `-` (e.g. `0.5.3-rc1`) so automatic
    /// notices never prompt users onto pre-release builds.
    static func parseStableVersion(_ raw: String) -> [Int]? {
        var s = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if s.hasPrefix("v") || s.hasPrefix("V") {
            s.removeFirst()
        }
        guard !s.isEmpty, !s.contains("-") else { return nil }
        let parts = s.split(separator: ".", omittingEmptySubsequences: false)
        guard !parts.isEmpty else { return nil }
        var nums: [Int] = []
        for part in parts {
            guard !part.isEmpty, let n = Int(part), n >= 0 else { return nil }
            nums.append(n)
        }
        return nums
    }

    /// Compares semantic versions first, then integer build numbers when
    /// versions match.
    static func isNewer(
        candidateVersion: String,
        candidateBuild: String? = nil,
        currentVersion: String,
        currentBuild: String? = nil
    ) -> Bool {
        guard let cand = parseStableVersion(candidateVersion),
              let curr = parseStableVersion(currentVersion) else {
            return false
        }
        let count = max(cand.count, curr.count)
        for i in 0..<count {
            let c = i < cand.count ? cand[i] : 0
            let u = i < curr.count ? curr[i] : 0
            if c != u { return c > u }
        }
        if let cbRaw = candidateBuild?.trimmingCharacters(in: .whitespacesAndNewlines),
           let ubRaw = currentBuild?.trimmingCharacters(in: .whitespacesAndNewlines),
           let cb = Int(cbRaw), let ub = Int(ubRaw), cb > 0, ub > 0 {
            return cb > ub
        }
        return false
    }

    /// Validates that any release link we open uses HTTPS on github.com.
    static func safeReleaseURL(_ raw: String?) -> URL {
        guard let raw,
              let url = URL(string: raw.trimmingCharacters(in: .whitespacesAndNewlines)),
              url.scheme?.lowercased() == "https",
              let host = url.host?.lowercased(),
              host == "github.com" else {
            return defaultReleasesPageURL
        }
        return url
    }

    /// Parses a Sparkle `appcast.xml` feed and returns the highest stable
    /// release newer than `(currentVersion, currentBuild)`, or nil.
    static func parseAppcast(
        _ data: Data,
        currentVersion: String,
        currentBuild: String? = nil
    ) -> UpdateNotice? {
        let delegate = AppcastXMLCollector()
        let parser = XMLParser(data: data)
        parser.delegate = delegate
        guard parser.parse() else { return nil }

        var best: UpdateNotice?
        for item in delegate.items {
            guard let version = item.shortVersion, !version.isEmpty else { continue }
            guard isNewer(
                candidateVersion: version,
                candidateBuild: item.build,
                currentVersion: currentVersion,
                currentBuild: currentBuild
            ) else { continue }
            if let existing = best {
                if isNewer(
                    candidateVersion: version,
                    candidateBuild: item.build,
                    currentVersion: existing.version,
                    currentBuild: existing.build
                ) {
                    best = UpdateNotice(version: version, build: item.build, releaseURL: safeReleaseURL(item.link))
                }
            } else {
                best = UpdateNotice(version: version, build: item.build, releaseURL: safeReleaseURL(item.link))
            }
        }
        return best
    }

    /// Parses a GitHub Releases `/releases/latest` JSON payload and returns
    /// an UpdateNotice when a newer non-draft, non-prerelease tag exists.
    static func parseGitHubReleaseJSON(
        _ data: Data,
        currentVersion: String,
        currentBuild: String? = nil
    ) -> UpdateNotice? {
        guard let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any] else { return nil }
        if (obj["draft"] as? Bool) == true { return nil }
        if (obj["prerelease"] as? Bool) == true { return nil }
        guard let tag = obj["tag_name"] as? String else { return nil }
        let normalized = tag.trimmingCharacters(in: .whitespacesAndNewlines)
        let display = (normalized.hasPrefix("v") || normalized.hasPrefix("V"))
            ? String(normalized.dropFirst())
            : normalized
        guard isNewer(
            candidateVersion: display,
            candidateBuild: nil,
            currentVersion: currentVersion,
            currentBuild: currentBuild
        ) else { return nil }
        return UpdateNotice(
            version: display,
            build: nil,
            releaseURL: safeReleaseURL(obj["html_url"] as? String)
        )
    }

    /// Fail-silent, privacy-clean, read-only background fetch of the release
    /// feed. Never sends cookies, never caches to disk, never throws or alerts.
    static func fetchUpdateNotice(
        feedURL: URL,
        currentVersion: String,
        currentBuild: String?
    ) async -> UpdateNotice? {
        guard feedURL.scheme?.lowercased() == "https" else { return nil }
        let cfg = URLSessionConfiguration.ephemeral
        cfg.httpCookieAcceptPolicy = .never
        cfg.httpShouldSetCookies = false
        cfg.urlCache = nil
        cfg.requestCachePolicy = .reloadIgnoringLocalCacheData
        cfg.timeoutIntervalForRequest = 8
        cfg.timeoutIntervalForResource = 10
        cfg.waitsForConnectivity = false
        let session = URLSession(configuration: cfg)
        defer { session.invalidateAndCancel() }

        var req = URLRequest(url: feedURL)
        req.httpMethod = "GET"
        req.setValue("JuiceMount/\(currentVersion)", forHTTPHeaderField: "User-Agent")

        guard let (data, response) = try? await session.data(for: req),
              let http = response as? HTTPURLResponse,
              http.statusCode == 200,
              !data.isEmpty,
              data.count <= 1_048_576 else {
            return nil
        }
        if let appcast = parseAppcast(data, currentVersion: currentVersion, currentBuild: currentBuild) {
            return appcast
        }
        return parseGitHubReleaseJSON(data, currentVersion: currentVersion, currentBuild: currentBuild)
    }

    private final class AppcastXMLCollector: NSObject, XMLParserDelegate {
        struct Item {
            var shortVersion: String?
            var build: String?
            var link: String?
        }

        var items: [Item] = []
        private var currentItem: Item?
        private var textBuffer = ""

        func parser(
            _ parser: XMLParser,
            didStartElement elementName: String,
            namespaceURI: String?,
            qualifiedName qName: String?,
            attributes attributeDict: [String: String] = [:]
        ) {
            let local = localName(elementName)
            textBuffer = ""
            if local == "item" {
                currentItem = Item()
            } else if local == "enclosure", currentItem != nil {
                if let sv = attributeDict["sparkle:shortVersionString"], !sv.isEmpty {
                    currentItem?.shortVersion = sv
                }
                if let v = attributeDict["sparkle:version"], !v.isEmpty {
                    currentItem?.build = v
                }
            }
        }

        func parser(_ parser: XMLParser, foundCharacters string: String) {
            if currentItem != nil {
                textBuffer += string
            }
        }

        func parser(
            _ parser: XMLParser,
            didEndElement elementName: String,
            namespaceURI: String?,
            qualifiedName qName: String?
        ) {
            let local = localName(elementName)
            let trimmed = textBuffer.trimmingCharacters(in: .whitespacesAndNewlines)
            if currentItem != nil {
                switch local {
                case "shortVersionString":
                    if !trimmed.isEmpty { currentItem?.shortVersion = trimmed }
                case "version":
                    if !trimmed.isEmpty { currentItem?.build = trimmed }
                case "link":
                    if !trimmed.isEmpty { currentItem?.link = trimmed }
                case "item":
                    if let finished = currentItem { items.append(finished) }
                    currentItem = nil
                default:
                    break
                }
            }
            textBuffer = ""
        }

        private func localName(_ name: String) -> String {
            if let colon = name.lastIndex(of: ":") {
                return String(name[name.index(after: colon)...])
            }
            return name
        }
    }
}

// MARK: - E-10: Pure Remediation Advice (No Bogus Terminal Commands, Always Shows Real Error)

enum RemediationKind: Equatable, Sendable {
    case pinFailed
    case unpinFailed
    case reclaimFailed
    case clearCacheFailed
    case diagnosticsExportFailed
    case syncNowFailed
    case startFailed
    case stopFailed
    case mountFailed
    case generic(action: String)

    var title: String {
        switch self {
        case .pinFailed: return "Pin failed"
        case .unpinFailed: return "Un-pin failed"
        case .reclaimFailed: return "Reclaim failed"
        case .clearCacheFailed: return "Clear cache failed"
        case .diagnosticsExportFailed: return "Diagnostics export failed"
        case .syncNowFailed: return "Sync Now failed"
        case .startFailed: return "Start failed"
        case .stopFailed: return "Stop failed"
        case .mountFailed: return "Mount failed"
        case .generic(let action): return "\(action) failed"
        }
    }
}

enum RemediationAdvice {
    struct Content: Equatable, Sendable {
        let title: String
        let cause: String
        let detail: String?
        let tryThis: String

        var informativeText: String {
            var blocks = [cause]
            if let detail, !detail.isEmpty {
                blocks.append("Details:\n\(detail)")
            }
            blocks.append("Try this:\n\(tryThis)")
            return blocks.joined(separator: "\n\n")
        }
    }

    /// Removes embedded credentials from any URL inside an error string and
    /// bounds length so dialogs remain readable and never expose secrets.
    static func sanitizeErrorDetail(_ raw: String) -> String {
        let collapsed = raw
            .replacingOccurrences(of: "\\s+", with: " ", options: .regularExpression)
            .trimmingCharacters(in: .whitespacesAndNewlines)
        guard !collapsed.isEmpty else { return "" }
        // Redact `scheme://user:secret@host` -> `scheme://user:***@host`.
        // Greedy match up to the last `@` inside the authority so passwords
        // containing `@` never leak their suffix.
        let redacted: String
        if let regex = try? NSRegularExpression(
            pattern: "(rediss?|https?)://([^/\\s:@]*):([^/\\s,\"')\\]]+)@",
            options: [.caseInsensitive]
        ) {
            let range = NSRange(collapsed.startIndex..<collapsed.endIndex, in: collapsed)
            redacted = regex.stringByReplacingMatches(in: collapsed, options: [], range: range, withTemplate: "$1://$2:***@")
        } else {
            redacted = collapsed
        }
        if redacted.count > 320 {
            return String(redacted.prefix(317)) + "…"
        }
        return redacted
    }

    static func build(kind: RemediationKind, rawError: String) -> Content {
        let sanitized = sanitizeErrorDetail(rawError)
        let lower = sanitized.lowercased()
        let cause = resolveCause(kind: kind, lower: lower)
        let tryThis = resolveTryThis(kind: kind, lower: lower)
        let includeDetail: String? = (!sanitized.isEmpty && !cause.lowercased().contains(lower))
            ? sanitized
            : nil
        return Content(title: kind.title, cause: cause, detail: includeDetail, tryThis: tryThis)
    }

    private static func resolveCause(kind: RemediationKind, lower: String) -> String {
        if AppLocationGuard.isLocationRefusal(lower) || lower.contains("move juicemount to the applications folder") {
            return "JuiceMount must be in the Applications folder before macOS can register its background service and eject helper."
        }
        if lower.contains("previous shutdown is incomplete") || lower.contains("shutdown is incomplete") {
            return "JuiceMount's previous stop did not finish cleanly, so a new start is blocked until teardown completes."
        }
        if lower.contains("server already running") {
            return "The background JuiceMount service is still running from an earlier session or unhealthy mount."
        }
        if lower.contains("cache volume identity is not qualified") || lower.contains("bind selected cache volume") {
            return "The NAS volume looks newly created or reformatted and no longer matches this Mac's saved cache."
        }
        if lower.contains("legacy desired state") || lower.contains("desired record")
            || lower.contains("belongs to another app build") || lower.contains("background service is unavailable") {
            return "Another JuiceMount version or a stale Login Item registration is holding the background service. Your existing files and pending uploads were left untouched."
        }
        if lower.contains("address already in use") {
            return "Another copy of JuiceMount or another app is already using JuiceMount's local network port on this Mac."
        }
        if lower.contains("wrongpass") || lower.contains("noauth") || lower.contains("auth_required")
            || lower.contains("invalid username-password") || lower.contains("authentication failed") {
            return "The server rejected this Mac's login or password."
        }
        if lower.contains("nfs target is not empty") || lower.contains("mount target is not empty") || lower.contains("directory not empty") {
            return "The mount folder already contains files on this Mac, so JuiceMount did not mount over them."
        }
        if lower.contains("user canceled") || lower.contains("(-128)") {
            return "The macOS administrator password prompt was cancelled before the mount folder could be created."
        }
        if lower.contains("macfuse") || lower.contains("mount_macfuse") || lower.contains("system extension") {
            return "macFUSE is not installed or its system software has not been approved in macOS Privacy & Security."
        }
        if lower.contains("no route to host") {
            return "Your NAS is unreachable from this Mac. Wi-Fi or your VPN may have disconnected, or the NAS address changed."
        }
        if lower.contains("connection refused") {
            return "The NAS is reachable, but the JuiceMount service on it is not accepting connections yet."
        }
        if lower.contains("permission denied") || lower.contains("eacces") {
            return "macOS denied permission. Creating the mount folder needs administrator approval, and macOS separately asks for access to network volumes."
        }

        switch kind {
        case .pinFailed:
            if lower.contains("not initialized") {
                return "The offline pin store isn't ready yet — the volume may still be starting."
            }
            return "JuiceMount couldn't pin that folder. Confirm the volume is mounted and the folder is inside the JuiceMount volume."
        case .unpinFailed:
            return "JuiceMount couldn't remove that pin. It may already be un-pinned or another pin operation is running."
        case .reclaimFailed:
            return "macOS reported purgeable space, but Time Machine couldn't release any right now."
        case .clearCacheFailed:
            return "Some cached files couldn't be removed because they are still open or protected by permissions."
        case .diagnosticsExportFailed:
            return "Couldn't write the diagnostics archive. Check free disk space and write permission for the chosen folder."
        case .syncNowFailed:
            return "The local JuiceMount service didn't answer the sync request. It may be stopping or already stopped."
        case .startFailed:
            return "JuiceMount couldn't start the volume."
        case .stopFailed:
            return "JuiceMount couldn't finish stopping the volume cleanly."
        case .mountFailed:
            if lower.contains("mount already in flight") {
                return "A mount or macOS administrator permission prompt is already waiting. The password dialog may be behind other windows."
            }
            return "macOS couldn't mount the volume. The administrator prompt may have been cancelled, or another mount is using the folder."
        case .generic:
            return "An unexpected error occurred."
        }
    }

    private static func resolveTryThis(kind: RemediationKind, lower: String) -> String {
        if lower.contains("move juicemount to the applications folder") {
            return "Move JuiceMount.app into Applications, open it from Applications, and click Start again."
        }
        if lower.contains("previous shutdown is incomplete") || lower.contains("shutdown is incomplete") {
            return "Close any apps still using files on the volume, then click Stop everything, then Start."
        }
        if lower.contains("server already running") {
            return "Click Stop everything, wait a moment for teardown to finish, then click Start."
        }
        if lower.contains("cache volume identity is not qualified") || lower.contains("bind selected cache volume") {
            return "Confirm no unsent uploads remain on this Mac, then reset or archive this Mac's local metadata cache before starting against the new NAS volume. Click Copy diagnostic if you need support."
        }
        if lower.contains("legacy desired state") || lower.contains("desired record")
            || lower.contains("belongs to another app build") || lower.contains("background service is unavailable") {
            return "Quit any other copy of JuiceMount, open System Settings → General → Login Items & Extensions, toggle JuiceMount off and on, and click Start again."
        }
        if lower.contains("address already in use") {
            return "Quit any other copy of JuiceMount and click Retry Start. If another app uses ports 11049 or 11050, change them under Preferences → Connection → Advanced addresses."
        }
        if lower.contains("wrongpass") || lower.contains("noauth") || lower.contains("auth_required")
            || lower.contains("invalid username-password") || lower.contains("authentication failed") {
            return "Open Preferences → Connection to check your Server access approval or save your Redis password (or reuse your saved password if the NAS IP changed), then click Retry Start."
        }
        if lower.contains("nfs target is not empty") || lower.contains("mount target is not empty") || lower.contains("directory not empty") {
            return "Open the mount folder in Finder, move any files inside it somewhere safe, and click Retry Start."
        }
        if lower.contains("user canceled") || lower.contains("(-128)") {
            return "Click Retry Start (or Mount Now) and enter an administrator password when macOS asks to create the mount folder."
        }
        if lower.contains("macfuse") || lower.contains("mount_macfuse") || lower.contains("system extension") {
            return "Open Setup Assistant… to verify macFUSE, approve its system software in System Settings → Privacy & Security, restart your Mac if prompted, and click Retry Start."
        }

        switch kind {
        case .pinFailed:
            return "Check the menu popover to confirm the volume is Healthy, then try pinning again."
        case .unpinFailed:
            return "Try Stop mount and finish sync, then Start. If the pin still remains, click Copy diagnostic to share the details."
        case .reclaimFailed:
            return "Wait an hour and try again — macOS purges local snapshots on its own schedule."
        case .clearCacheFailed:
            return "Click Stop mount and finish sync, close any apps using files on the volume, and try Clear Cache again."
        case .diagnosticsExportFailed:
            return "Try saving to your Desktop and confirm at least 100 MB of free disk space."
        case .syncNowFailed:
            return "Open the menu popover to check whether the volume is still running and connected, then try Sync Now again."
        case .startFailed:
            return "Check your server address and access in Preferences → Connection (or Setup Assistant…), then click Retry Start. Use Copy diagnostic if the problem persists."
        case .stopFailed:
            return "Close any apps with open files on the volume and try Stop again. If the volume remains busy, quit JuiceMount and restart your Mac."
        case .mountFailed:
            if lower.contains("mount already in flight") {
                return "Check behind other windows for a macOS password dialog and approve it. If it already closed, wait a moment and check the menu bar."
            }
            return "Click Mount Now again and approve the administrator password prompt. If a stuck mount still occupies the folder, quit JuiceMount and restart your Mac."
        case .generic:
            return "Click Retry Start or Stop everything → Start. If the error repeats, click Copy diagnostic to share the details."
        }
    }
}

// MARK: - LIFE-8: Popover Scroll Bounds & Stopped-State Decisions

enum PopoverLayoutPolicy {
    static let minScrollHeight: Double = 220
    static let maxScrollHeightCap: Double = 440
    /// Vertical headroom reserved for menu bar, popover chrome, pinned header,
    /// pinned primary Start/Stop controls, and Dock clearance.
    static let reservedChromeHeight: Double = 300

    static func maxScrollHeight(visibleScreenHeight: Double) -> Double {
        guard visibleScreenHeight.isFinite, visibleScreenHeight > 0 else {
            return 380
        }
        let available = visibleScreenHeight - reservedChromeHeight
        return min(maxScrollHeightCap, max(minScrollHeight, floor(available)))
    }

    static func clampedScrollHeight(measuredContentHeight: Double, visibleScreenHeight: Double) -> Double {
        let cap = maxScrollHeight(visibleScreenHeight: visibleScreenHeight)
        guard measuredContentHeight.isFinite, measuredContentHeight > 0 else {
            return min(300, cap)
        }
        return min(ceil(measuredContentHeight), cap)
    }
}

enum StoppedStateDecision {
    /// Health details should auto-expand only when the volume is active and a
    /// component is unhealthy — never when the volume is deliberately stopped.
    static func shouldAutoExpandHealth(isStopped: Bool, allComponentsHealthy: Bool) -> Bool {
        !isStopped && !allComponentsHealthy
    }

    /// A non-running stats snapshot should mark the UI as red Disconnected only
    /// when the server was running (or awaiting first health) AND the user did
    /// not request Stop.
    static func shouldMarkDisconnected(
        wasRunning: Bool,
        awaitingFirstHealth: Bool,
        userStopRequested: Bool
    ) -> Bool {
        guard !userStopRequested else { return false }
        return wasRunning || awaitingFirstHealth
    }

    /// Whether a manual Start button click should be accepted from the current
    /// state (E-10: allow Start directly from error/disconnected so a failed
    /// Start is never a dead end).
    static func canStartManually(isIdle: Bool, isError: Bool, isDisconnected: Bool) -> Bool {
        isIdle || isError || isDisconnected
    }
}
