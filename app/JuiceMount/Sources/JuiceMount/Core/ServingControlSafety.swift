import Foundation

/// Shared by the UI and the standalone failure fixtures. Transport loss never
/// grants permission to delete the service's database or claim offline success.
enum ServingControlSafety {
    static let resetUnavailable = "Cache reset is unavailable until the background service can verify that all writes are safe. Your cache has been kept."

    enum Failure: LocalizedError {
        case rejected(String)
        var errorDescription: String? { switch self { case .rejected(let reason): return reason } }
    }

    static func offlineAcknowledgement(_ raw: String) throws -> Bool {
        struct Reply: Decodable { let ok: Bool; let offline_mode: Bool }
        guard !raw.hasPrefix("error:") else { throw Failure.rejected(raw) }
        let reply = try JSONDecoder().decode(Reply.self, from: Data(raw.utf8))
        guard reply.ok else { throw Failure.rejected("The service did not confirm the offline change.") }
        return reply.offline_mode
    }

    struct ArchiveMetadataReply: Decodable, Equatable, Sendable {
        let ok: Bool
        let archivedFiles: [String]
        let backupDir: String
        let code: String
        let error: String
        let pendingSpool: Int
        let failedSpool: Int
        let pendingOther: Int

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

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            self.ok = try c.decode(Bool.self, forKey: .ok)
            self.archivedFiles = try c.decodeIfPresent([String].self, forKey: .archivedFiles) ?? []
            self.backupDir = try c.decodeIfPresent(String.self, forKey: .backupDir) ?? ""
            self.code = try c.decodeIfPresent(String.self, forKey: .code) ?? ""
            self.error = try c.decodeIfPresent(String.self, forKey: .error) ?? ""
            self.pendingSpool = try c.decodeIfPresent(Int.self, forKey: .pendingSpool) ?? 0
            self.failedSpool = try c.decodeIfPresent(Int.self, forKey: .failedSpool) ?? 0
            self.pendingOther = try c.decodeIfPresent(Int.self, forKey: .pendingOther) ?? 0
        }
    }

    static func decodeArchiveMetadataReply(_ raw: String) throws -> ArchiveMetadataReply {
        guard !raw.hasPrefix("error:") else { throw Failure.rejected(raw) }
        let reply = try JSONDecoder().decode(ArchiveMetadataReply.self, from: Data(raw.utf8))
        if reply.ok && !reply.archivedFiles.isEmpty && reply.backupDir.isEmpty {
            throw Failure.rejected("The service did not report a backup location for archived metadata.")
        }
        return reply
    }

    static func archiveMetadataAcknowledgement(_ raw: String) throws -> ArchiveMetadataReply {
        let reply = try decodeArchiveMetadataReply(raw)
        guard reply.ok else {
            throw Failure.rejected(reply.error.isEmpty ? resetUnavailable : reply.error)
        }
        return reply
    }

    static func deleteMetadataFiles(at path: String, serviceManaged: Bool, remove: (String) throws -> Void) throws {
        // The database contains durable write/spool records as well as a mirror.
        // A disconnected GUI, or even an idle service, is not deletion authority.
        guard !serviceManaged else { throw Failure.rejected(resetUnavailable) }
        for suffix in ["", "-wal", "-shm"] { try remove(path + suffix) }
    }
}
