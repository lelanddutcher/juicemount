import Foundation
import JuiceMountCore

/// Swift wrapper around the Go control client (libnfsd.a). Storage lives in the
/// independent serving service; an unavailable service never falls back here.
/// All calls are blocking — wrap in a background queue if calling from the UI thread.
public enum NFSBridge {

    /// Per-call ephemeral session for loopback metrics calls. URLSession.shared
    /// caches connections aggressively; after a wifi/interface switch the
    /// cached HTTP/1.1 connection to 127.0.0.1 can be stuck in a "reachable
    /// but unusable" state for many minutes — the call times out silently
    /// even though `curl` to the same URL succeeds. An ephemeral session has
    /// no on-disk cache and short connection reuse windows, so each call
    /// opens a fresh TCP socket. The wall-clock cost on loopback is single-
    /// digit milliseconds; well worth the resilience.
    fileprivate static func loopbackSession() -> URLSession {
        let cfg = URLSessionConfiguration.ephemeral
        cfg.timeoutIntervalForRequest = 2
        cfg.timeoutIntervalForResource = 5
        cfg.waitsForConnectivity = false
        return URLSession(configuration: cfg)
    }

    public struct ServerConfig: Codable, Equatable, Sendable {
        public var redisURL: String
        public var fusePath: String
        public var mountPoint: String
        public var listenAddr: String
        public var dbPath: String
        public var cacheSize: String
        public var metricsAddr: String
        public var logFile: String
        public var spoolDir: String = ""
        public var fuseMetricsAddr: String = ""
        public var logLevel: String
        public var bucketOverride: String
        public var netControlURL: String = ""
        public var netAuthKey: String = ""
        public var netHostname: String = ""
        // Retained for compatibility with pre-RC Link configs. The Go bridge
        // now reaches the original LAN endpoint through the NAS subnet route,
        // so desktop users never need to supply a NAS tailnet address.
        public var netNASAddr: String = ""
        public var spoolEnable: Bool
        public var spoolSizeGB: Int
        /// Explicit replacement recovery opt-in. Older config JSON stays off.
        public var replacementRecovery: Bool
        /// LB-4 (Phase 3b) tuning knobs. 0 means "Go-side default"
        /// (2048 MB membuf budget / 128 MB file limit / 30 s reconcile)
        /// so config JSON without these fields keeps prior behavior.
        public var memoryBufferMB: Int
        public var memBufFileLimitMB: Int
        public var reconcileSeconds: Int
        /// juicefs `--open-cache` duration, e.g. "5s". "" = off (every open
        /// re-validates against Redis, today's behavior).
        ///
        /// This is a MEASUREMENT LEVER, not a shipping feature, and it is
        /// deliberately absent from the Preferences UI. On a real cellular link
        /// on 2026-07-29 the first open of a file cost 1226-5660 ms and the
        /// second cost 24-36 ms — a ~66x difference that is per-FILE, not
        /// per-byte. The reason it is off by default is that juicefs offers no
        /// external cache invalidation, so the exposure is a stale slice map:
        /// WRONG BYTES from a file that still exists. Set it only for a
        /// measured test, on a volume whose files nobody else is rewriting.
        public var openCacheTTL: String
        /// Explicit app opt-in. Older JSON without this key decodes as off.
        public var nativePreviewWarm: Bool
        /// H-8B: this Mac's object-store key from Manager enrollment, read
        /// from the Keychain and held in memory only. The service strips it
        /// before saving its config and gives it to juicefs as
        /// MINIO_ACCESS_KEY / MINIO_SECRET_KEY (never argv). Empty = juicefs
        /// uses the key in the volume settings (before the server's switch).
        public var objectAccessKey: String = ""
        public var objectSecretKey: String = ""
        /// Engine-direct switch (`JM_ENGINE`). nil = today's behaviour; the
        /// key is then absent from the JSON. "direct" serves without a macFUSE
        /// mount; "shadow" runs an idle helper beside it. Hidden:
        /// `defaults write com.juicemount.app engineLevel -string direct`.
        public var engineLevel: String? = nil

        enum CodingKeys: String, CodingKey {
            case redisURL = "redis_url"
            case fusePath = "fuse_path"
            case mountPoint = "mount_point"
            case listenAddr = "listen_addr"
            case dbPath = "db_path"
            case cacheSize = "cache_size"
            case metricsAddr = "metrics_addr"
            case logFile = "log_file"
            case spoolDir = "spool_dir"
            case fuseMetricsAddr = "fuse_metrics_addr"
            case logLevel = "log_level"
            case bucketOverride = "bucket_override"
            case spoolEnable = "spool_enable"
            case spoolSizeGB = "spool_size_gb"
            case replacementRecovery = "replacement_recovery"
            case memoryBufferMB = "memory_buffer_mb"
            case memBufFileLimitMB = "membuf_file_limit_mb"
            case reconcileSeconds = "reconcile_seconds"
            case openCacheTTL = "open_cache_ttl"
            case nativePreviewWarm = "native_preview_warm"
            case netControlURL = "net_control_url"
            case netAuthKey = "net_authkey"
            case netHostname = "net_hostname"
            case netNASAddr = "net_nas_addr"
            case objectAccessKey = "object_access_key"
            case objectSecretKey = "object_secret_key"
            case engineLevel = "engine_level"
        }

        public init(
            redisURL: String,
            fusePath: String,
            mountPoint: String,
            listenAddr: String = "127.0.0.1:11049",
            dbPath: String,
            cacheSize: String = "100000",
            metricsAddr: String = "127.0.0.1:11050",
            logFile: String = "",
            spoolDir: String = "",
            fuseMetricsAddr: String = "",
            logLevel: String = "info",
            bucketOverride: String = "",
            spoolEnable: Bool = false,
            spoolSizeGB: Int = 0, // 0 = Auto (Go core sizes to free disk minus floor)
            replacementRecovery: Bool = false,
            memoryBufferMB: Int = 0,
            memBufFileLimitMB: Int = 0,
            reconcileSeconds: Int = 0,
            openCacheTTL: String = "",
            nativePreviewWarm: Bool = false
        ) {
            self.redisURL = redisURL
            self.fusePath = fusePath
            self.mountPoint = mountPoint
            self.listenAddr = listenAddr
            self.dbPath = dbPath
            self.cacheSize = cacheSize
            self.metricsAddr = metricsAddr
            self.logFile = logFile
            self.spoolDir = spoolDir
            self.fuseMetricsAddr = fuseMetricsAddr
            self.logLevel = logLevel
            self.bucketOverride = bucketOverride
            self.spoolEnable = spoolEnable
            self.spoolSizeGB = spoolSizeGB
            self.replacementRecovery = replacementRecovery
            self.memoryBufferMB = memoryBufferMB
            self.memBufFileLimitMB = memBufFileLimitMB
            self.reconcileSeconds = reconcileSeconds
            self.openCacheTTL = openCacheTTL
            self.nativePreviewWarm = nativePreviewWarm
        }

        public init(from decoder: Decoder) throws {
            let values = try decoder.container(keyedBy: CodingKeys.self)
            redisURL = try values.decode(String.self, forKey: .redisURL)
            fusePath = try values.decode(String.self, forKey: .fusePath)
            mountPoint = try values.decode(String.self, forKey: .mountPoint)
            listenAddr = try values.decode(String.self, forKey: .listenAddr)
            dbPath = try values.decode(String.self, forKey: .dbPath)
            cacheSize = try values.decode(String.self, forKey: .cacheSize)
            metricsAddr = try values.decode(String.self, forKey: .metricsAddr)
            logFile = try values.decode(String.self, forKey: .logFile)
            spoolDir = try values.decode(String.self, forKey: .spoolDir)
            fuseMetricsAddr = try values.decode(String.self, forKey: .fuseMetricsAddr)
            logLevel = try values.decode(String.self, forKey: .logLevel)
            bucketOverride = try values.decode(String.self, forKey: .bucketOverride)
            netControlURL = try values.decode(String.self, forKey: .netControlURL)
            netAuthKey = try values.decode(String.self, forKey: .netAuthKey)
            netHostname = try values.decode(String.self, forKey: .netHostname)
            netNASAddr = try values.decode(String.self, forKey: .netNASAddr)
            spoolEnable = try values.decode(Bool.self, forKey: .spoolEnable)
            spoolSizeGB = try values.decode(Int.self, forKey: .spoolSizeGB)
            replacementRecovery = try values.decodeIfPresent(Bool.self, forKey: .replacementRecovery) ?? false
            memoryBufferMB = try values.decode(Int.self, forKey: .memoryBufferMB)
            memBufFileLimitMB = try values.decode(Int.self, forKey: .memBufFileLimitMB)
            reconcileSeconds = try values.decode(Int.self, forKey: .reconcileSeconds)
            openCacheTTL = try values.decode(String.self, forKey: .openCacheTTL)
            nativePreviewWarm = try values.decodeIfPresent(Bool.self, forKey: .nativePreviewWarm) ?? false
            objectAccessKey = try values.decodeIfPresent(String.self, forKey: .objectAccessKey) ?? ""
            objectSecretKey = try values.decodeIfPresent(String.self, forKey: .objectSecretKey) ?? ""
            engineLevel = try values.decodeIfPresent(String.self, forKey: .engineLevel)
        }
    }

    public struct LinkTestResult: Codable, Equatable, Sendable {
        public var ok: Bool
        public var authorized: Bool
        public var online: Bool
        public var backendReachable: Bool
        public var redisReachable: Bool
        public var objectStoreReachable: Bool
        public var hostname: String?
        public var addresses: [String]
        public var rttMS: Int64?
        public var transportMode: String?
        public var uploadMbps: Double?
        public var downloadMbps: Double?
        public var error: String?

        enum CodingKeys: String, CodingKey {
            case ok, authorized, online, hostname, addresses, error
            case backendReachable = "backend_reachable"
            case redisReachable = "redis_reachable"
            case objectStoreReachable = "object_store_reachable"
            case rttMS = "rtt_ms"
            case transportMode = "transport_mode"
            case uploadMbps = "upload_mbps"
            case downloadMbps = "download_mbps"
        }

        public init(
            ok: Bool,
            authorized: Bool,
            online: Bool,
            backendReachable: Bool,
            redisReachable: Bool,
            objectStoreReachable: Bool,
            hostname: String?,
            addresses: [String],
            rttMS: Int64?,
            transportMode: String? = nil,
            uploadMbps: Double? = nil,
            downloadMbps: Double? = nil,
            error: String?
        ) {
            self.ok = ok
            self.authorized = authorized
            self.online = online
            self.backendReachable = backendReachable
            self.redisReachable = redisReachable
            self.objectStoreReachable = objectStoreReachable
            self.hostname = hostname
            self.addresses = addresses
            self.rttMS = rttMS
            self.transportMode = transportMode
            self.uploadMbps = uploadMbps
            self.downloadMbps = downloadMbps
            self.error = error
        }

        // Decode additively so the desktop can still display a useful result
        // when paired with a Manager/bridge from the immediately preceding RC.
        // Link status is a diagnostic surface; one newly-added boolean must not
        // turn the entire Apply & Test response into an opaque decode failure.
        public init(from decoder: Decoder) throws {
            let values = try decoder.container(keyedBy: CodingKeys.self)
            ok = try values.decodeIfPresent(Bool.self, forKey: .ok) ?? false
            authorized = try values.decodeIfPresent(Bool.self, forKey: .authorized) ?? false
            online = try values.decodeIfPresent(Bool.self, forKey: .online) ?? false
            backendReachable = try values.decodeIfPresent(Bool.self, forKey: .backendReachable) ?? false
            redisReachable = try values.decodeIfPresent(Bool.self, forKey: .redisReachable) ?? backendReachable
            objectStoreReachable = try values.decodeIfPresent(Bool.self, forKey: .objectStoreReachable) ?? backendReachable
            hostname = try values.decodeIfPresent(String.self, forKey: .hostname)
            addresses = try values.decodeIfPresent([String].self, forKey: .addresses) ?? []
            rttMS = try values.decodeIfPresent(Int64.self, forKey: .rttMS)
            transportMode = try values.decodeIfPresent(String.self, forKey: .transportMode)
            uploadMbps = try values.decodeIfPresent(Double.self, forKey: .uploadMbps)
            downloadMbps = try values.decodeIfPresent(Double.self, forKey: .downloadMbps)
            error = try values.decodeIfPresent(String.self, forKey: .error)
        }
    }

    public struct Stats: Codable, Equatable {
        public var running: Bool
        public var entryCount: Int
        public var lastSyncMs: Int64
        public var lastSyncTime: String
        public var serverAddr: String
        public var healthRedis: Bool
        public var healthMinIO: Bool
        public var healthFUSE: Bool

        enum CodingKeys: String, CodingKey {
            case running
            case entryCount = "entry_count"
            case lastSyncMs = "last_sync_ms"
            case lastSyncTime = "last_sync_time"
            case serverAddr = "server_addr"
            case healthRedis = "health_redis"
            case healthMinIO = "health_minio"
            case healthFUSE = "health_fuse"
        }

        public static let zero = Stats(
            running: false, entryCount: 0, lastSyncMs: 0,
            lastSyncTime: "", serverAddr: "",
            healthRedis: false, healthMinIO: false, healthFUSE: false
        )
    }

    // MARK: - Pin / cache status

    public struct AggregateStats: Codable, Equatable {
        public var TotalFiles: Int = 0
        public var ReadyFiles: Int = 0
        public var PendingFiles: Int = 0
        public var FailedFiles: Int = 0
        public var TotalBytes: Int64 = 0
        public var CachedBytes: Int64 = 0

        // Contract JM-3: the Go core emits snake_case wire keys (was capitalized
        // Go field names). Map them to the existing Swift property names.
        private enum CodingKeys: String, CodingKey {
            case TotalFiles = "total_files", ReadyFiles = "ready_files"
            case PendingFiles = "pending_files", FailedFiles = "failed_files"
            case TotalBytes = "total_bytes", CachedBytes = "cached_bytes"
        }
    }

    public struct RootSummary: Codable, Identifiable, Equatable {
        public var Root: String
        public var TotalFiles: Int = 0
        public var ReadyFiles: Int = 0
        public var PendingFiles: Int = 0
        public var FailedFiles: Int = 0
        public var TotalBytes: Int64 = 0
        public var CachedBytes: Int64 = 0
        public var id: String { Root }

        // Contract JM-3: snake_case wire keys.
        private enum CodingKeys: String, CodingKey {
            case Root = "root"
            case TotalFiles = "total_files", ReadyFiles = "ready_files"
            case PendingFiles = "pending_files", FailedFiles = "failed_files"
            case TotalBytes = "total_bytes", CachedBytes = "cached_bytes"
        }
    }

    public struct LiveCacheStats: Codable, Equatable {
        public var BytesPrefetched: Int64 = 0
        public var FilesPrefetched: Int64 = 0
        public var CurrentFile: String = ""
        public var Workers: Int = 0

        // Contract JM-3: snake_case wire keys.
        private enum CodingKeys: String, CodingKey {
            case BytesPrefetched = "bytes_prefetched", FilesPrefetched = "files_prefetched"
            case CurrentFile = "current_file", Workers = "workers"
        }
    }

    /// Pinned-set-vs-disk-capacity verdict (R-1). `over_capacity` true means the
    /// pinned set is larger than the cache disk can keep fully resident, so some
    /// pinned files will never be available offline until the user frees disk or
    /// unpins a folder. `shortfall_bytes` is how much to free / unpin.
    public struct CapacityVerdict: Codable, Equatable {
        public var over_capacity: Bool = false
        public var pinned_bytes: Int64 = 0
        public var cache_capacity_bytes: Int64 = 0
        public var shortfall_bytes: Int64 = 0
        public var disk_free_bytes: Int64 = 0
        public var cache_usage_bytes: Int64 = 0
        /// Effective JuiceFS eviction floor selected by the Go mount policy.
        /// Zero means an older core omitted the additive field.
        public var cache_free_floor_bytes: Int64 = 0

        public init() {}

        private enum CodingKeys: String, CodingKey {
            case over_capacity, pinned_bytes, cache_capacity_bytes
            case shortfall_bytes, disk_free_bytes, cache_usage_bytes
            case cache_free_floor_bytes
        }

        // Absence-tolerant: an older Go core (or the no-pinstore branch) omits
        // `capacity`, and JSON null on any field must not abort the parent
        // CacheStatus decode (the roots:null lesson — see CacheStatus below).
        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.over_capacity = try c.decodeIfPresent(Bool.self, forKey: .over_capacity) ?? false
            self.pinned_bytes = try c.decodeIfPresent(Int64.self, forKey: .pinned_bytes) ?? 0
            self.cache_capacity_bytes = try c.decodeIfPresent(Int64.self, forKey: .cache_capacity_bytes) ?? 0
            self.shortfall_bytes = try c.decodeIfPresent(Int64.self, forKey: .shortfall_bytes) ?? 0
            self.disk_free_bytes = try c.decodeIfPresent(Int64.self, forKey: .disk_free_bytes) ?? 0
            self.cache_usage_bytes = try c.decodeIfPresent(Int64.self, forKey: .cache_usage_bytes) ?? 0
            self.cache_free_floor_bytes = try c.decodeIfPresent(Int64.self, forKey: .cache_free_floor_bytes) ?? 0
        }
    }

    /// One pin root whose subtree is still being enumerated (R-2). Rendered as
    /// a "Scanning <folder>…" row so a click on Pin shows feedback immediately,
    /// before any pinned_files rows exist.
    public struct ScanningRoot: Codable, Identifiable, Equatable {
        public var root: String = ""
        public var files_found: Int = 0
        public var bytes_found: Int64 = 0
        public var since_sec: Int64 = 0
        public var id: String { root }

        public init() {}

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.root = try c.decodeIfPresent(String.self, forKey: .root) ?? ""
            self.files_found = try c.decodeIfPresent(Int.self, forKey: .files_found) ?? 0
            self.bytes_found = try c.decodeIfPresent(Int64.self, forKey: .bytes_found) ?? 0
            self.since_sec = try c.decodeIfPresent(Int64.self, forKey: .since_sec) ?? 0
        }

        private enum CodingKeys: String, CodingKey {
            case root, files_found, bytes_found, since_sec
        }
    }

    public struct CacheStatus: Codable, Equatable {
        public var aggregate: AggregateStats = AggregateStats()
        public var roots: [RootSummary] = []
        public var live: LiveCacheStats = LiveCacheStats()
        public var offline_mode: Bool = false
        public var capacity: CapacityVerdict = CapacityVerdict()
        public var scanning: [ScanningRoot] = []
        /// TRUE on-disk JuiceFS block-cache size in bytes — the honest "cache
        /// used" number. Sourced from the `juicefs_blockcache_bytes` gauge
        /// (every block read but not necessarily pinned), NOT the pinned-only
        /// `aggregate.CachedBytes`. Default 0 = null/absence-safe for an older
        /// core that omits the field. Pair with `capacity.cache_capacity_bytes`
        /// for the used-vs-capacity view. See CONSUMER_STATUS.md.
        public var cache_used_bytes: Int64 = 0

        public init() {}

        private enum CodingKeys: String, CodingKey {
            case aggregate, roots, live, offline_mode, capacity, scanning
            case cache_used_bytes
        }

        /// Null/absence-tolerant decode. ROOT CAUSE of the long-standing
        /// "offline toggle is write-only / can't turn off" bug (2026-06-03):
        /// the Go cgo emits `"roots": null` whenever nothing is pinned (a nil
        /// Go slice marshals to JSON null). Swift's *synthesized* Codable uses
        /// `decode` (not `decodeIfPresent`) for non-optional properties and
        /// ignores their default values — so a null `roots` threw
        /// `valueNotFound`, aborting the ENTIRE decode. `NFSBridge.cacheStatus()`
        /// then silently returned a default `CacheStatus()` whose `offline_mode`
        /// is false. The `"offline_mode": true` sat right there in the JSON but
        /// was never read. Result: with no pins, the Swift-side offline_mode was
        /// hard-pinned false, so the toggle always showed "online" and every tap
        /// sent setOffline(true) — offline could never be cleared from the UI.
        /// (Verified: /tmp/cachestatus_proof.swift — OLD throws→false, NEW→true.)
        /// decodeIfPresent + per-field defaults make every field tolerant of a
        /// null or missing value so `offline_mode` is always read correctly.
        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.aggregate = try c.decodeIfPresent(AggregateStats.self, forKey: .aggregate) ?? AggregateStats()
            self.roots = try c.decodeIfPresent([RootSummary].self, forKey: .roots) ?? []
            self.live = try c.decodeIfPresent(LiveCacheStats.self, forKey: .live) ?? LiveCacheStats()
            self.offline_mode = try c.decodeIfPresent(Bool.self, forKey: .offline_mode) ?? false
            self.capacity = try c.decodeIfPresent(CapacityVerdict.self, forKey: .capacity) ?? CapacityVerdict()
            self.scanning = try c.decodeIfPresent([ScanningRoot].self, forKey: .scanning) ?? []
            self.cache_used_bytes = try c.decodeIfPresent(Int64.self, forKey: .cache_used_bytes) ?? 0
        }
    }

    public struct PinResult: Codable {
        public var ok: Bool = false
        public var files_pinned: Int = 0
        public var bytes_total: Int64 = 0
        public var error: String?
        /// R-2: true when the subtree walk was kicked off asynchronously —
        /// files_pinned/bytes_total are 0 and the real counts arrive via
        /// /cache-status as the walk lands. Defaults false for older cores.
        public var scanning: Bool = false
    }

    @discardableResult
    public static func pin(_ path: String) throws -> PinResult {
        let c = strdup(path); defer { free(c) }
        guard let cstr = NFSServerPin(c) else {
            throw BridgeError.notRunning
        }
        defer { NFSServerFreeString(cstr) }
        let json = String(cString: cstr)
        return try JSONDecoder().decode(PinResult.self, from: Data(json.utf8))
    }

    @discardableResult
    public static func unpin(_ path: String) throws -> PinResult {
        let c = strdup(path); defer { free(c) }
        guard let cstr = NFSServerUnpin(c) else {
            throw BridgeError.notRunning
        }
        defer { NFSServerFreeString(cstr) }
        let json = String(cString: cstr)
        return try JSONDecoder().decode(PinResult.self, from: Data(json.utf8))
    }

    public static func cacheStatus() -> CacheStatus? {
        guard let cstr = NFSServerCacheStatus() else { return nil }
        defer { NFSServerFreeString(cstr) }
        let json = String(cString: cstr)
        do {
            return try JSONDecoder().decode(CacheStatus.self, from: Data(json.utf8))
        } catch {
            // Surface decode failures LOUDLY rather than silently returning a
            // default CacheStatus (offline_mode=false). A silent default here is
            // exactly how the roots:null decode bug stayed invisible across many
            // sessions while the offline toggle appeared stuck. With the
            // null-tolerant CacheStatus.init(from:) this should never fire.
            appLog("cacheStatus unavailable — retaining the last confirmed state: \(error)")
            return nil
        }
    }

    @discardableResult public static func setOffline(_ on: Bool) throws -> Bool {
        guard let cstr = NFSServerSetOffline(on ? 1 : 0) else { throw BridgeError.notRunning }
        defer { NFSServerFreeString(cstr) }
        return try ServingControlSafety.offlineAcknowledgement(String(cString: cstr))
    }

    public static var isOffline: Bool {
        NFSServerIsOffline() != 0
    }

    public static func confirmedOfflineState() throws -> Bool {
        let value = NFSServerIsOffline()
        guard value >= 0 else { throw BridgeError.startFailed("The service's offline state is unknown.") }
        return value != 0
    }

    public struct ArchiveMetadataResult: Codable, Equatable, Sendable {
        public var ok: Bool
        public var archivedFiles: [String]
        public var backupDir: String
        public var code: String
        public var error: String
        public var pendingSpool: Int
        public var failedSpool: Int
        public var pendingOther: Int

        enum CodingKeys: String, CodingKey {
            case ok
            case archivedFiles = "archived_files"
            case backupDir = "backup_dir"
            case code
            case error
            case pendingSpool = "pending_spool"
            case failedSpool = "failed_spool"
            case pendingOther = "pending_other"
        }

        public init(
            ok: Bool,
            archivedFiles: [String] = [],
            backupDir: String = "",
            code: String = "",
            error: String = "",
            pendingSpool: Int = 0,
            failedSpool: Int = 0,
            pendingOther: Int = 0
        ) {
            self.ok = ok
            self.archivedFiles = archivedFiles
            self.backupDir = backupDir
            self.code = code
            self.error = error
            self.pendingSpool = pendingSpool
            self.failedSpool = failedSpool
            self.pendingOther = pendingOther
        }
    }

    /// Service-managed safe metadata archive (Bug 8). Forwards to the serving
    /// process, which refuses while active or while any spool/offline write
    /// rows remain pending, in-progress, or failed, archives metadata.db (plus
    /// -wal/-shm if present) into a timestamped backup directory instead of
    /// deleting it, and clears the stale volume binding so the next Start
    /// resyncs cleanly from a re-created NAS.
    public static func archiveMetadata(dbPath: String) throws -> ArchiveMetadataResult {
        let c = strdup(dbPath); defer { free(c) }
        guard let cstr = NFSServerArchiveMetadata(c) else {
            throw ServingControlSafety.Failure.rejected(ServingControlSafety.resetUnavailable)
        }
        defer { NFSServerFreeString(cstr) }
        let reply = try ServingControlSafety.decodeArchiveMetadataReply(String(cString: cstr))
        return ArchiveMetadataResult(
            ok: reply.ok,
            archivedFiles: reply.archivedFiles,
            backupDir: reply.backupDir,
            code: reply.code,
            error: reply.error,
            pendingSpool: reply.pendingSpool,
            failedSpool: reply.failedSpool,
            pendingOther: reply.pendingOther
        )
    }

    public static var usesServingService: Bool { NFSServerUsesServingService() != 0 }

    // MARK: - Offline state (iter 5 — tier-1.7/1.8/1.9)
    //
    // Mirrors `pin.OfflineState` on the Go side. Two independent
    // sources can engage offline mode: a manual user-intent toggle
    // (`user_offline`) and the reachability monitor's auto-engage
    // (`auto_offline`). The effective state is the OR. The `reason`
    // and `since` fields are populated only for auto-engage and let
    // the UI surface "disconnected for M:SS" without timestamp math.

    public struct OfflineState: Codable, Equatable {
        public var offline: Bool = false
        public var user_offline: Bool = false
        public var auto_offline: Bool = false
        public var reason: String = ""
        public var since: String = ""    // RFC3339 timestamp
        public var since_sec: Int64 = 0

        /// True when offline mode is engaged by automatic reachability
        /// detection (vs. user toggle). The UI uses this to pick a
        /// distinct color (blue) and message — distinguishes "offline
        /// because the network dropped" from "offline because you
        /// flipped the switch."
        public var isAutoEngaged: Bool {
            auto_offline && !user_offline
        }
    }

    /// Independent /health probe. Defensive backstop: when the cgo Stats
    /// path is for any reason reporting unhealthy (or being missed by the
    /// state machine) we still want to know whether the Go-side monitor
    /// considers itself healthy. Returns nil on any failure (timeout,
    /// decode error, non-200 status). Successful nil-`reason` + `healthy`
    /// means "Go thinks every backend is up right now."
    public struct HealthProbe: Codable, Equatable {
        public var healthy: Bool = false
        public var components: [String: String] = [:]
        public var reason: String?

        private enum CodingKeys: String, CodingKey {
            case healthy, components, reason
        }

        /// Null/absence-tolerant decode. Same root cause as the long-standing
        /// CacheStatus.roots:null bug (see `CacheStatus.init(from:)`): the Go
        /// `/health` handler builds `components` from a Go map that is nil
        /// before the health provider is wired up or after the monitor stops,
        /// and a nil Go map marshals to JSON `null` (or, under `,omitempty`,
        /// the key is dropped entirely). Swift's *synthesized* Codable uses
        /// `decode` (not `decodeIfPresent`) for the non-optional `components`,
        /// so a null OR a missing key throws (valueNotFound / keyNotFound) and
        /// aborts the ENTIRE decode — silently discarding the `healthy` flag the
        /// caller actually reads. `decodeIfPresent` + defaults make every field
        /// tolerant of a null/missing value. (Go side also normalizes to `{}`.)
        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.healthy = try c.decodeIfPresent(Bool.self, forKey: .healthy) ?? false
            self.components = try c.decodeIfPresent([String: String].self, forKey: .components) ?? [:]
            self.reason = try c.decodeIfPresent(String.self, forKey: .reason)
        }

        /// Core backend reachability — FUSE/Redis/MinIO all "ok", IGNORING NFS.
        /// R-8: the menu-bar `.disconnected` state is ENTERED on a FUSE-only
        /// criterion, but the loopback NFS mount recovers on a slower timeline
        /// than the backend (deferred remount up to ~180s). `healthy` (= /health
        /// Overall) ANDs in NFS, so gating recovery on it leaves the red
        /// "Disconnected" latched while the backend — and actual reads — are
        /// already fine. Recovery backstops gate on THIS instead, matching the
        /// `fullyHealthy = FUSE&&Redis&&MinIO` criterion the primary state path
        /// uses. NFS-mount health is surfaced separately via `volumeMounted`.
        public var coreHealthy: Bool {
            components["fuse"] == "ok" && components["redis"] == "ok" && components["minio"] == "ok"
        }

        /// True when the serving backend positively detected a different
        /// JuiceFS volume UUID on the configured Redis endpoint (re-created or
        /// reformatted NAS — Bug 8).
        public var volumeUUIDMismatch: Bool {
            components["volume_identity"]?.hasPrefix("uuid_mismatch") == true
        }

        /// Raw informational detail for `volume_identity` when refused (e.g.
        /// `"uuid_mismatch: saved=... server=..."`), or nil when healthy.
        public var volumeIdentityDetail: String? {
            guard let value = components["volume_identity"], !value.isEmpty, value != "ok" else {
                return nil
            }
            return value
        }
    }

    public static func healthProbe(metricsAddr: String = "127.0.0.1:11050") -> HealthProbe? {
        guard let url = URL(string: "http://\(metricsAddr)/health") else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = "GET"
        req.timeoutInterval = 2
        let sem = DispatchSemaphore(value: 0)
        var result: HealthProbe?
        let session = loopbackSession()
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            // Log decode failures rather than swallowing them with `try?` —
            // a silent failure here is exactly how the roots:null decode bug
            // hid for so long (see `cacheStatus()`). nil is still returned
            // (= "/health unreachable or unparseable"), now with a log line.
            do {
                result = try JSONDecoder().decode(HealthProbe.self, from: data)
            } catch {
                appLog("healthProbe decode failed — returning nil: \(error)")
            }
        }.resume()
        // URLRequest's timeout normally completes the callback, but it is not
        // a contract that the callback must run. Never let the independent
        // recovery lane park forever when the embedded control plane is wedged.
        guard sem.wait(timeout: .now() + 3) == .success else {
            session.invalidateAndCancel()
            appLog("healthProbe timed out — returning nil")
            return nil
        }
        session.finishTasksAndInvalidate()
        return result
    }

    /// Fetch the offline state from the local metrics server. Blocking
    /// — call from a background queue. Endpoint: `/offline` (GET, no
    /// `?on=` param returns state JSON; `?on=true/false` is the toggle).
    public static func offlineState(metricsAddr: String = "127.0.0.1:11050") -> OfflineState? {
        guard let url = URL(string: "http://\(metricsAddr)/offline") else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = "GET"
        req.timeoutInterval = 2
        let sem = DispatchSemaphore(value: 0)
        var result: OfflineState?
        let session = loopbackSession()
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            result = try? JSONDecoder().decode(OfflineState.self, from: data)
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    // MARK: - Write spool (Option 2)
    //
    // Mirrors `nfs.SpoolStatusResponse` on the Go side, served at `/spool`
    // on the metrics port. The endpoint returns 503 with `enabled:false`
    // when the spool is off (JM_SPOOL_ENABLE != 1) — the body still decodes,
    // so a non-nil `SpoolStatus{enabled:false}` means "reachable but off",
    // whereas nil means the metrics server itself was unreachable.

    public enum SpoolSafetyState {
        case verifiedEmpty
        case pending
        case unknown
    }

    /// Fetch the write-spool status from the local metrics server. Blocking
    /// — call from a background queue. Endpoint: `/spool` (GET). Returns nil
    /// only when the metrics server is unreachable; an enabled:false body
    /// (HTTP 503) still decodes to a non-nil value.
    public static func spoolStatus(metricsAddr: String = "127.0.0.1:11050") -> SpoolStatus? {
        guard let url = URL(string: "http://\(metricsAddr)/spool") else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = "GET"
        req.timeoutInterval = 2
        let sem = DispatchSemaphore(value: 0)
        var result: SpoolStatus?
        let session = loopbackSession()
        session.dataTask(with: req) { data, response, _ in
            defer { sem.signal() }
            guard let data else { return }
            // Log decode failures rather than swallowing them with `try?` (see
            // `cacheStatus()` and the roots:null root cause). nil is still
            // returned (= "/spool unreachable or unparseable").
            do {
                var status = try JSONDecoder().decode(SpoolStatus.self, from: data)
                status.httpStatusCode = (response as? HTTPURLResponse)?.statusCode
                result = status
            } catch {
                appLog("spoolStatus decode failed — returning nil: \(error)")
            }
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    /// Result of a `/spool-recover` action (LB-5).
    public struct SpoolRecoverResult: Codable, Equatable {
        public var ok: Bool = false
        public var action: String = ""
        public var recovered: Int = 0
        public var error: String?

        /// Tolerant decode — same discipline as SpoolStatus above.
        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.ok = try c.decodeIfPresent(Bool.self, forKey: .ok) ?? false
            self.action = try c.decodeIfPresent(String.self, forKey: .action) ?? ""
            self.recovered = try c.decodeIfPresent(Int.self, forKey: .recovered) ?? 0
            self.error = try c.decodeIfPresent(String.self, forKey: .error)
        }
    }

    /// Trigger a spool recovery action on the Go side (LB-5). Blocking —
    /// call from a background queue. Endpoint: `POST /spool-recover`.
    ///
    ///   - `clear-stalled`: force-finalize leaked-handle writing entries
    ///                      so their bytes drain (never deletes data).
    ///
    /// Returns nil when the metrics server is unreachable or the body is
    /// unparseable (logged, not swallowed).
    public static func spoolRecover(action: String, metricsAddr: String = "127.0.0.1:11050") -> SpoolRecoverResult? {
        var comps = URLComponents()
        comps.scheme = "http"
        // host:port split — metricsAddr is "127.0.0.1:11050".
        let parts = metricsAddr.split(separator: ":", maxSplits: 1)
        comps.host = parts.first.map(String.init) ?? "127.0.0.1"
        comps.port = parts.count > 1 ? Int(parts[1]) : nil
        comps.path = "/spool-recover"
        comps.queryItems = [URLQueryItem(name: "action", value: action)]
        guard let url = comps.url else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = "POST"
        req.setValue("1", forHTTPHeaderField: "X-JM-Control")
        // clear-stalled fsyncs + finalizes entries; allow headroom.
        req.timeoutInterval = 15
        let sem = DispatchSemaphore(value: 0)
        var result: SpoolRecoverResult?
        let session = loopbackSession()
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            do {
                result = try JSONDecoder().decode(SpoolRecoverResult.self, from: data)
            } catch {
                appLog("spoolRecover(\(action)) decode failed — returning nil: \(error)")
            }
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    // MARK: - Failed saves (FailedSaves.swift)

    /// The failed saves with their true sizes. Blocking; changes nothing. nil
    /// when the service does not answer.
    static func failedSaves(metricsAddr: String = "127.0.0.1:11050") -> FailedSaveList? {
        spoolRecoverCall(FailedSaveList.self, "clear-failed", method: "GET", metricsAddr: metricsAddr)
    }

    /// Start the uploads that can start again.
    static func retryFailed(metricsAddr: String = "127.0.0.1:11050") -> RetryFailedResult? {
        spoolRecoverCall(RetryFailedResult.self, "retry-failed", metricsAddr: metricsAddr)
    }

    /// Move every save that cannot be uploaded to a folder in the home folder.
    /// When that folder is on another disk the files are copied, so this waits
    /// long. The service goes on when nobody waits any more.
    static func saveKept(metricsAddr: String = "127.0.0.1:11050") -> SaveKeptResult? {
        spoolRecoverCall(SaveKeptResult.self, "save-kept", timeout: 6 * 3600, metricsAddr: metricsAddr)
    }

    /// DELETE the saves of `list`, for ever. Only after a person agreed to
    /// `FailedSaves.discardWindow` of this very list.
    static func discardFailed(_ list: FailedSaveList, metricsAddr: String = "127.0.0.1:11050") -> DiscardFailedResult? {
        spoolRecoverCall(DiscardFailedResult.self, "clear-failed",
                         extra: [URLQueryItem(name: "confirm", value: "true"), URLQueryItem(name: "list_id", value: list.listID)],
                         timeout: 60, metricsAddr: metricsAddr)
    }

    private static func spoolRecoverCall<T: Decodable>(_ type: T.Type, _ action: String, extra: [URLQueryItem] = [],
                                                       method: String = "POST", timeout: TimeInterval = 15,
                                                       metricsAddr: String) -> T? {
        var comps = URLComponents()
        comps.scheme = "http"
        let parts = metricsAddr.split(separator: ":", maxSplits: 1)
        comps.host = parts.first.map(String.init) ?? "127.0.0.1"
        comps.port = parts.count > 1 ? Int(parts[1]) : nil
        comps.path = "/spool-recover"
        comps.queryItems = [URLQueryItem(name: "action", value: action)] + extra
        guard let url = comps.url else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = method
        if method == "POST" { req.setValue("1", forHTTPHeaderField: "X-JM-Control") }
        req.timeoutInterval = timeout
        let cfg = URLSessionConfiguration.ephemeral
        cfg.timeoutIntervalForRequest = timeout
        cfg.timeoutIntervalForResource = timeout
        cfg.waitsForConnectivity = false
        let session = URLSession(configuration: cfg)
        let sem = DispatchSemaphore(value: 0)
        var result: T?
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            do {
                result = try JSONDecoder().decode(T.self, from: data)
            } catch {
                appLog("spool-recover \(action): the answer cannot be read: \(error)")
            }
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    // MARK: - Background activity (roadmap 4.10)

    /// One background operation surfaced by `/activity`. Mirrors
    /// activityOperation in cbridge.go.
    public struct ActivityOperation: Codable, Equatable, Identifiable {
        public var kind: String = ""
        public var active: Bool = false
        public var detail: String = ""
        public var id: String { kind }

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.kind = try c.decodeIfPresent(String.self, forKey: .kind) ?? ""
            self.active = try c.decodeIfPresent(Bool.self, forKey: .active) ?? false
            self.detail = try c.decodeIfPresent(String.self, forKey: .detail) ?? ""
        }
        enum CodingKeys: String, CodingKey { case kind, active, detail }
    }

    /// The `/activity` snapshot — what background work (reconcile / drain /
    /// prefetch) is running, with a plain-language `summary`.
    public struct Activity: Codable, Equatable {
        public var busy: Bool = false
        public var summary: String = ""
        public var operations: [ActivityOperation] = []

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.busy = try c.decodeIfPresent(Bool.self, forKey: .busy) ?? false
            self.summary = try c.decodeIfPresent(String.self, forKey: .summary) ?? ""
            self.operations = try c.decodeIfPresent([ActivityOperation].self, forKey: .operations) ?? []
        }
        enum CodingKeys: String, CodingKey { case busy, summary, operations }
    }

    /// Fetch the background-activity snapshot. Blocking — call from a
    /// background queue. Endpoint: `/activity` (GET). Returns nil only when the
    /// metrics server is unreachable.
    public static func activity(metricsAddr: String = "127.0.0.1:11050") -> Activity? {
        guard let url = URL(string: "http://\(metricsAddr)/activity") else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = "GET"
        req.timeoutInterval = 5
        let sem = DispatchSemaphore(value: 0)
        var result: Activity?
        let session = loopbackSession()
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            result = try? JSONDecoder().decode(Activity.self, from: data)
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    // MARK: - Warm-up phase (INSTANT-NAV)

    /// The `/warmup` snapshot — where the core is in its startup ladder:
    /// "starting" | "indexing" | "warming" | "steady". The popover shows a
    /// progress card until the phase reaches steady. `hint` is authored by
    /// the Go side and rendered verbatim (it already explains "may be
    /// slower until done"). The index_* fields let the indexing phase show
    /// "N / ~M entries"; the counters are decoded for tooltips/diagnostics.
    public struct WarmupStatus: Codable, Equatable {
        public var phase: String = ""
        public var progressPct: Double = 0
        public var hint: String = ""
        public var uptimeSec: Int64 = 0
        public var serving: Bool = false
        public var indexPct: Double = 0
        public var indexScanned: Int64 = 0
        public var indexTotalEst: Int64 = 0
        public var sidecarCachePut: Int64 = 0
        public var thumbWarmHydrated: Int64 = 0

        public var isSteady: Bool { phase == "steady" }

        enum CodingKeys: String, CodingKey {
            case phase, hint, serving
            case progressPct = "progress_pct"
            case uptimeSec = "uptime_sec"
            case indexPct = "index_pct"
            case indexScanned = "index_scanned"
            case indexTotalEst = "index_total_est"
            case sidecarCachePut = "sidecar_cache_put"
            case thumbWarmHydrated = "thumb_warm_hydrated"
        }

        public init() {}

        /// Null/absence-tolerant decode — same JSON-null discipline as
        /// CacheStatus et al. (a nil Go value must never abort the decode
        /// and silently blank the card).
        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.phase = try c.decodeIfPresent(String.self, forKey: .phase) ?? ""
            self.progressPct = try c.decodeIfPresent(Double.self, forKey: .progressPct) ?? 0
            self.hint = try c.decodeIfPresent(String.self, forKey: .hint) ?? ""
            self.uptimeSec = try c.decodeIfPresent(Int64.self, forKey: .uptimeSec) ?? 0
            self.serving = try c.decodeIfPresent(Bool.self, forKey: .serving) ?? false
            self.indexPct = try c.decodeIfPresent(Double.self, forKey: .indexPct) ?? 0
            self.indexScanned = try c.decodeIfPresent(Int64.self, forKey: .indexScanned) ?? 0
            self.indexTotalEst = try c.decodeIfPresent(Int64.self, forKey: .indexTotalEst) ?? 0
            self.sidecarCachePut = try c.decodeIfPresent(Int64.self, forKey: .sidecarCachePut) ?? 0
            self.thumbWarmHydrated = try c.decodeIfPresent(Int64.self, forKey: .thumbWarmHydrated) ?? 0
        }
    }

    /// Fetch the warm-up snapshot. Blocking — call from a background queue.
    /// Endpoint: `/warmup` (GET). Returns nil when the metrics server is
    /// unreachable or the body is unparseable (logged, not swallowed) —
    /// the popover hides the card on nil rather than blocking anything.
    public static func warmupStatus(metricsAddr: String = "127.0.0.1:11050") -> WarmupStatus? {
        guard let url = URL(string: "http://\(metricsAddr)/warmup") else { return nil }
        // `/warmup` is live process state. Never replay the initial 5%
        // response from URLCache after the core has confirmed the mount.
        var req = URLRequest(url: url,
                             cachePolicy: .reloadIgnoringLocalCacheData,
                             timeoutInterval: 2)
        req.httpMethod = "GET"
        req.setValue("no-cache", forHTTPHeaderField: "Cache-Control")
        let sem = DispatchSemaphore(value: 0)
        var result: WarmupStatus?
        let session = loopbackSession()
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            do {
                result = try JSONDecoder().decode(WarmupStatus.self, from: data)
            } catch {
                appLog("warmupStatus decode failed — returning nil: \(error)")
            }
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    // MARK: - Self-diagnosis (INSTANT-NAV #14 "Why is it slow?")

    /// One check from `/diagnose`. Mirrors diagnoseCheck in
    /// bridge/diagnose.go: id/title identify the probe, status is
    /// "ok" | "warn" | "fail", and remedy is the concrete next step for a
    /// non-ok check.
    public struct DiagnoseCheck: Codable, Equatable, Identifiable {
        public var checkID: String = ""
        public var title: String = ""
        public var status: String = ""
        public var detail: String = ""
        public var remedy: String = ""
        public var id: String { checkID }

        public var isOK: Bool { status == "ok" }

        enum CodingKeys: String, CodingKey {
            case checkID = "id"
            case title, status, detail, remedy
        }

        /// Tolerant decode — same JSON-null discipline as Activity et al.
        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.checkID = try c.decodeIfPresent(String.self, forKey: .checkID) ?? ""
            self.title = try c.decodeIfPresent(String.self, forKey: .title) ?? ""
            self.status = try c.decodeIfPresent(String.self, forKey: .status) ?? ""
            self.detail = try c.decodeIfPresent(String.self, forKey: .detail) ?? ""
            self.remedy = try c.decodeIfPresent(String.self, forKey: .remedy) ?? ""
        }
    }

    /// The `/diagnose` report — overall is "ok" | "degraded" | "broken".
    public struct DiagnoseReport: Codable, Equatable {
        public var overall: String = ""
        public var checks: [DiagnoseCheck] = []

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.overall = try c.decodeIfPresent(String.self, forKey: .overall) ?? ""
            self.checks = try c.decodeIfPresent([DiagnoseCheck].self, forKey: .checks) ?? []
        }
        enum CodingKeys: String, CodingKey { case overall, checks }
    }

    /// Run the on-demand "Why is it slow?" self-diagnosis. Blocking — call
    /// from a background queue, never the main thread. The Go side runs six
    /// bounded probes concurrently under a 5 s budget, so this uses its own
    /// ephemeral session with more headroom than loopbackSession()'s 5 s
    /// resource cap (a broken-network diagnosis rides the full budget by
    /// design — that's exactly the case the user is diagnosing).
    public static func diagnose(metricsAddr: String = "127.0.0.1:11050") -> DiagnoseReport? {
        guard let url = URL(string: "http://\(metricsAddr)/diagnose") else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = "GET"
        req.timeoutInterval = 10
        let cfg = URLSessionConfiguration.ephemeral
        cfg.timeoutIntervalForRequest = 10
        cfg.timeoutIntervalForResource = 12
        cfg.waitsForConnectivity = false
        let session = URLSession(configuration: cfg)
        let sem = DispatchSemaphore(value: 0)
        var result: DiagnoseReport?
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            do {
                result = try JSONDecoder().decode(DiagnoseReport.self, from: data)
            } catch {
                appLog("diagnose decode failed: \(error)")
            }
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    // MARK: - Mount Now (LB-2)

    /// Result of `/mount-now` — the control-plane action that re-runs the
    /// user-visible NFS mount. Mirrors handleMountNowHTTP in cbridge.go.
    public struct MountNowResult: Codable, Equatable {
        public var ok: Bool = false
        public var mountPoint: String = ""
        public var alreadyMounted: Bool = false
        public var error: String?

        enum CodingKeys: String, CodingKey {
            case ok
            case mountPoint = "mount_point"
            case alreadyMounted = "already_mounted"
            case error
        }

        /// Tolerant decode — same JSON-null discipline as SpoolStatus et al.
        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.ok = try c.decodeIfPresent(Bool.self, forKey: .ok) ?? false
            self.mountPoint = try c.decodeIfPresent(String.self, forKey: .mountPoint) ?? ""
            self.alreadyMounted = try c.decodeIfPresent(Bool.self, forKey: .alreadyMounted) ?? false
            self.error = try c.decodeIfPresent(String.self, forKey: .error)
        }
    }

    /// Trigger the LB-2 "Mount Now" action. Blocking — call from a
    /// background queue, NEVER the serial workQueue: the Go side may sit
    /// inside the macOS admin-password prompt for as long as the user
    /// stares at it, and parking workQueue would freeze stats polling.
    ///
    /// Idempotent server-side (already-mounted → ok). Returns nil when the
    /// metrics server is unreachable or the body is unparseable (logged).
    public static func mountNow(metricsAddr: String = "127.0.0.1:11050") -> MountNowResult? {
        guard let url = URL(string: "http://\(metricsAddr)/mount-now") else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = "POST"
        req.setValue("1", forHTTPHeaderField: "X-JM-Control")
        // Generous: the AppleScript admin prompt waits on the human.
        req.timeoutInterval = 180
        // Deliberately NOT loopbackSession(): its 5 s resource timeout
        // would kill the request while the password prompt is up.
        let cfg = URLSessionConfiguration.ephemeral
        cfg.timeoutIntervalForRequest = 180
        cfg.timeoutIntervalForResource = 180
        cfg.waitsForConnectivity = false
        let session = URLSession(configuration: cfg)
        let sem = DispatchSemaphore(value: 0)
        var result: MountNowResult?
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            do {
                result = try JSONDecoder().decode(MountNowResult.self, from: data)
            } catch {
                appLog("mountNow decode failed — returning nil: \(error)")
            }
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    // MARK: - Self-test (A2)
    //
    // Phase A production-hardening: a 10 MB read measured against the live
    // mount, classified into green (>=200 MB/s), yellow (50–200 MB/s), or
    // red (<50 MB/s). Served by Go over HTTP on the metrics port so we don't
    // need to add a new C symbol for it.

    public struct SelfTestResult: Codable, Equatable {
        public var elapsed_ms: Int64 = 0
        public var bytes_read: Int64 = 0
        public var mb_per_sec: Double = 0
        public var status: String = ""     // "green" | "yellow" | "red" | "error"
        public var hint: String = ""
        public var ran_at: String = ""     // RFC3339
        public var target: String = ""

        /// Write probe results — mirrors the Go-side fields added to expose
        /// whether the user-visible write path is healthy. If `write_ok`
        /// is false, the status above has been downgraded accordingly.
        public var write_ok: Bool = true
        public var write_ms: Int64 = 0
        public var write_hint: String = ""

        /// B.6 (2026-05-17): first-byte read latency in milliseconds.
        /// Round-trip signal distinct from mb_per_sec — high
        /// first-byte-ms + high MB/s = cold cache hit after a slow
        /// metadata hop; low both = uniformly slow backend. Popover
        /// surfaces both alongside each other.
        public var first_byte_ms: Int64 = 0

        enum CodingKeys: String, CodingKey {
            case elapsed_ms, bytes_read, mb_per_sec, status, hint, ran_at, target
            case write_ok, write_ms, write_hint, first_byte_ms
        }

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            elapsed_ms = try c.decode(Int64.self, forKey: .elapsed_ms)
            bytes_read = try c.decode(Int64.self, forKey: .bytes_read)
            mb_per_sec = try c.decode(Double.self, forKey: .mb_per_sec)
            status = try c.decode(String.self, forKey: .status)
            hint = try c.decode(String.self, forKey: .hint)
            ran_at = try c.decode(String.self, forKey: .ran_at)
            target = try c.decode(String.self, forKey: .target)
            write_ok = try c.decode(Bool.self, forKey: .write_ok)
            write_ms = try c.decode(Int64.self, forKey: .write_ms)
            // Go omits these zero-value fields, including on pending/deferred
            // results. Required health fields above must still be present.
            write_hint = try c.decodeIfPresent(String.self, forKey: .write_hint) ?? ""
            first_byte_ms = try c.decodeIfPresent(Int64.self, forKey: .first_byte_ms) ?? 0
        }

        /// True when the result represents something the user might care to
        /// see surfaced on the icon (anything not green, including errors).
        /// "pending" (no run yet — placeholder served while Go's background
        /// goroutine is still running its first probe) is NOT attention-worthy;
        /// it's a transient state, not a real problem.
        public var isAttentionWorthy: Bool {
            !(status == "green" || status == "deferred" || status == "constrained"
              || status.isEmpty || status == "pending")
        }
    }

    /// Fetch the self-test result from the local metrics server. Pass
    /// `force: true` to rerun the probe; otherwise the cached result is
    /// returned. Blocking — call from a background queue.
    ///
    /// The metrics server listens on 127.0.0.1:11050 by default; we read the
    /// configured address to avoid hard-coding (the Swift ServerConfig allows
    /// overriding `metrics_addr`).
    public static func selfTest(force: Bool = false, metricsAddr: String = "127.0.0.1:11050") -> SelfTestResult? {
        guard let url = URL(string: "http://\(metricsAddr)/self-test") else { return nil }
        var req = URLRequest(url: url)
        req.httpMethod = force ? "POST" : "GET"
        if force { req.setValue("1", forHTTPHeaderField: "X-JM-Control") }
        // The probe itself blocks up to ~200 ms on a healthy mount; allow
        // headroom for slow paths (a red mount measuring at 5 MB/s still
        // needs ~2 s).
        req.timeoutInterval = 30

        let sem = DispatchSemaphore(value: 0)
        var result: SelfTestResult?
        let session = loopbackSession()
        session.dataTask(with: req) { data, _, _ in
            defer { sem.signal() }
            guard let data else { return }
            result = try? JSONDecoder().decode(SelfTestResult.self, from: data)
        }.resume()
        sem.wait()
        session.finishTasksAndInvalidate()
        return result
    }

    public struct SearchResult: Codable, Identifiable, Hashable {
        public var path: String
        public var name: String
        public var isDir: Bool
        public var size: Int64
        public var mtime: String
        public var rank: Double

        public var id: String { path }

        enum CodingKeys: String, CodingKey {
            case path, name, size, mtime, rank
            case isDir = "is_dir"
        }
    }

    public enum BridgeError: Error, LocalizedError {
        case notRunning
        case startFailed(String)
        case decodingFailed(String)
        case searchFailed(String)

        public var errorDescription: String? {
            switch self {
            case .notRunning:                return "JuiceMount server is not running"
            case .startFailed(let msg):      return "Failed to start: \(msg)"
            case .decodingFailed(let msg):   return "Failed to decode response: \(msg)"
            case .searchFailed(let msg):     return "Search failed: \(msg)"
            }
        }
    }

    /// Bridge a one-line message into the Go-side rotating file log
    /// (~/Library/Logs/JuiceMount/juicemount.log). os.Logger info/warning lines
    /// are NOT persisted to `log show`, which kept the Swift state machine
    /// invisible across rounds of the stuck-offline bug. This routes key
    /// UI-state events into the same log everything else uses (prefixed
    /// "[swift]"). Cheap — a buffered file write on the Go side.
    public static func appLog(_ message: String) {
        message.withMutableCString { NFSServerLog($0) }
    }

    // MARK: - Lifecycle

    /// Start the NFS server with the given configuration. Returns the bound listen address.
    @discardableResult
    public static func start(config: ServerConfig) throws -> String {
		try start(config: config, automatic: false)
	}

	public static func autoStart(config: ServerConfig) throws -> String {
		try start(config: config, automatic: true)
	}

	private static func start(config: ServerConfig, automatic: Bool) throws -> String {
        try AppIsolation.validate(config)
        try ServingService.ensureAvailable()
        let json = try JSONEncoder().encode(config)
        let cString = String(data: json, encoding: .utf8) ?? ""
        return try cString.withMutableCString { ptr in
            guard let result = (automatic ? NFSServerStartAutomatic(ptr) : NFSServerStart(ptr)) else {
                throw BridgeError.startFailed("null response")
            }
            defer { NFSServerFreeString(result) }
            let str = String(cString: result)
            if str.hasPrefix("error:") {
                throw BridgeError.startFailed(String(str.dropFirst(6).trimmingCharacters(in: .whitespaces)))
            }
            return str
        }
    }

    /// Pair (or refresh an existing Link identity), then prove the encrypted
    /// subnet route can reach the configured Redis backend. A successful node
    /// is retained by the Go bridge so the next server start can immediately
    /// install its loopback proxies without pairing again.
    public static func testLink(config: ServerConfig) throws -> LinkTestResult {
        try AppIsolation.validate(config)
        try ServingService.ensureAvailable(forMount: false)
        let json = try JSONEncoder().encode(config)
        let cString = String(data: json, encoding: .utf8) ?? ""
        return try cString.withMutableCString { ptr in
            guard let result = NFSServerLinkTest(ptr) else {
                throw BridgeError.startFailed("Link test returned no response")
            }
            defer { NFSServerFreeString(result) }
            let raw = String(cString: result)
            guard let data = raw.data(using: .utf8) else {
                throw BridgeError.decodingFailed("invalid UTF-8 in Link test")
            }
            do {
                return try JSONDecoder().decode(LinkTestResult.self, from: data)
            } catch {
                throw BridgeError.decodingFailed("Link test: \(error.localizedDescription)")
            }
        }
    }

    /// User-visible Stop: tears everything down AND unmounts FUSE + NFS.
    /// This matches user expectations — "Stop" means the mount is gone.
    ///
    /// An incomplete stop retains the independent serving runtime. No pathname
    /// cleanup or GUI exit is allowed to substitute for verified completion.
    ///
    /// Returns the typed outcome: `complete` comes only from the C result;
    /// on failure the engine's recorded reason explains why.
    @discardableResult static func stop() -> ShutdownOutcome {
        shutdown(allowPending: false)
    }

    /// Legacy low-level soft stop. It leaves FUSE + NFS mounted, so it must not
    /// be followed by a new server with freshly-opened stores: cached NFS file
    /// handles would still reference the closed handler. Desktop restart and
    /// maintenance flows use stopMount() instead.
    @discardableResult public static func softStop() -> Bool {
        NFSServerStop() != 0
    }

    /// Hard stop (alias for `stop()`). Kept for callers that want to be
    /// explicit about intent (e.g. applicationWillTerminate).
    @discardableResult static func shutdown(allowPending: Bool = false) -> ShutdownOutcome {
        let result = allowPending ? NFSServerShutdownForced() : NFSServerShutdown()
        guard result == 0 else { return .completed }
        return ShutdownOutcome.resolve(cResult: result, fetchedJSON: lastShutdownOutcomeJSON())
    }

    /// Raw JSON from NFSServerLastShutdownOutcome, or nil when the engine gave
    /// no answer. Called only after a failed shutdown, off the main thread.
    static func lastShutdownOutcomeJSON() -> String? {
        guard let cstr = NFSServerLastShutdownOutcome() else { return nil }
        defer { NFSServerFreeString(cstr) }
        return String(cString: cstr)
    }

    /// Middle-ground stop (QA-7, 2026-05-17): unmounts NFS so the
    /// /Volumes/<name> path disappears from the user's view, then tears
    /// down the NFS server + metadata + caches + metrics. Leaves FUSE
    /// and the JuiceFS daemon alive so the subsequent Start avoids the
    /// admin password re-prompt for re-mount. Wired to the "Stop mount
    /// and finish sync" menu item.
    @discardableResult public static func stopMount() -> Bool {
        NFSServerStopMount() != 0
    }

    public static var isRunning: Bool {
        NFSServerIsRunning() != 0
    }

    public static var autoStartEligible: Bool {
        NFSServerAutoStartEligible() == 1
    }

    /// Feed macOS's authoritative path-cost signal into the Go policy engine.
    /// This is independent of server lifecycle: applying it before start lets
    /// immutable JuiceFS cache/prefetch flags be minted for the correct class,
    /// while live updates retune read QoS after a Wi-Fi/cellular transition.
    public static func setNetworkCost(expensive: Bool, constrained: Bool) {
        NFSServerSetNetworkCost(expensive ? 1 : 0, constrained ? 1 : 0)
    }

    // MARK: - Stats

    public static func stats() throws -> Stats {
        guard let cstr = NFSServerStats() else {
            return .zero
        }
        defer { NFSServerFreeString(cstr) }
        let json = String(cString: cstr)
        guard let data = json.data(using: .utf8) else {
            throw BridgeError.decodingFailed("invalid utf8")
        }
        do {
            return try JSONDecoder().decode(Stats.self, from: data)
        } catch {
            throw BridgeError.decodingFailed(error.localizedDescription)
        }
    }

    @discardableResult
    public static func syncNow() throws -> String {
        guard let cstr = NFSServerSyncNow() else {
            throw BridgeError.notRunning
        }
        defer { NFSServerFreeString(cstr) }
        let result = String(cString: cstr)
        if result.hasPrefix("error:") {
            throw BridgeError.startFailed(String(result.dropFirst(6).trimmingCharacters(in: .whitespaces)))
        }
        return result
    }

    // MARK: - Search

    /// Full-text search on filenames using the FTS5 trigram index.
    /// - Parameters:
    ///   - query: search string (partial matches supported, e.g. "explosion")
    ///   - limit: max results (default 50)
    ///   - parentPath: optional subtree scope (empty = whole filesystem)
    public static func search(_ query: String, limit: Int = 50, parentPath: String = "") throws -> [SearchResult] {
        if query.isEmpty { return [] }
        let cQuery = strdup(query)
        let cParent = strdup(parentPath)
        defer {
            free(cQuery)
            free(cParent)
        }
        guard let cstr = NFSServerSearch(cQuery, Int32(limit), cParent) else {
            throw BridgeError.searchFailed("null response")
        }
        defer { NFSServerFreeString(cstr) }
        let json = String(cString: cstr)
        if json.hasPrefix("error:") {
            throw BridgeError.searchFailed(String(json.dropFirst(6).trimmingCharacters(in: .whitespaces)))
        }
        guard let data = json.data(using: .utf8) else {
            throw BridgeError.decodingFailed("invalid utf8 in search response")
        }
        do {
            // Tolerate "null" response from Go (empty result)
            if json.trimmingCharacters(in: .whitespaces) == "null" { return [] }
            return try JSONDecoder().decode([SearchResult].self, from: data)
        } catch {
            throw BridgeError.decodingFailed(error.localizedDescription)
        }
    }
}

// MARK: - Helpers

private extension String {
    /// Run a closure with a mutable C string — the Go bridge expects `char*` not `const char*`.
    /// Even an empty string yields a one-element null-terminated array, so baseAddress
    /// is always non-nil in practice. We still guard explicitly to make intent clear.
    func withMutableCString<R>(_ body: (UnsafeMutablePointer<CChar>) throws -> R) rethrows -> R {
        var bytes = Array(self.utf8CString)
        return try bytes.withUnsafeMutableBufferPointer { buf in
            guard let ptr = buf.baseAddress else {
                // Empty buffer — fall back to a temporary null byte. utf8CString
                // always includes the trailing null so we shouldn't reach here.
                var nullByte: CChar = 0
                return try withUnsafeMutablePointer(to: &nullByte) { try body($0) }
            }
            return try body(ptr)
        }
    }
}
