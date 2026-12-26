import Foundation

/// A save that found somebody else's version on the server. That version keeps the
/// name, and this Mac's version is beside it with a name of its own (`file_conflicts`
/// of GET /spool, nfs/save_beside.go). No UI and no network here: TwoVersionsProbe
/// tests this file, with every text about it.
public struct TwoVersions: Codable, Equatable, Identifiable {
    /// The name, from the root of the volume. It has the other version.
    public var path: String
    /// The name of this Mac's version, in the same folder.
    public var conflictPath: String
    /// No program on this Mac has read the other version yet. Until then each further
    /// save from an open window goes to this Mac's version.
    public var unread: Bool

    public var id: String { "\(path)|\(conflictPath)" }

    enum CodingKeys: String, CodingKey {
        case path, unread
        case conflictPath = "conflict_path"
    }

    public init(path: String, conflictPath: String, unread: Bool) {
        self.path = path
        self.conflictPath = conflictPath
        self.unread = unread
    }

    /// An item that lacks something is shown as far as it goes. It must not empty the
    /// whole answer of /spool.
    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        path = try c.decodeIfPresent(String.self, forKey: .path) ?? ""
        conflictPath = try c.decodeIfPresent(String.self, forKey: .conflictPath) ?? ""
        unread = try c.decodeIfPresent(Bool.self, forKey: .unread) ?? false
    }

    /// How many the menu shows by name.
    static let shown = 2

    /// The ones that the menu tells the person about: nobody here has opened the other
    /// version yet. The service lists the newest first.
    static func open(_ all: [TwoVersions]) -> [TwoVersions] {
        all.filter { $0.unread && !$0.path.isEmpty && !$0.conflictPath.isEmpty }
    }

    var name: String { (path as NSString).lastPathComponent }

    var title: String { "Two versions of \(name)" }

    static let text = "Somebody else saved it while you worked on it. Your version is beside it. If you save again, that goes to your version, too."

    /// Both names, for the hover text.
    var detail: String {
        "\(name): the other version\n\((conflictPath as NSString).lastPathComponent): your version\nThis goes away when you open the other version."
    }

    static func more(_ open: [TwoVersions]) -> String? {
        open.count > shown ? "and \(open.count - shown) more" : nil
    }

    /// Both files, for Finder.
    func files(in mountPoint: String) -> [URL] {
        let root = URL(fileURLWithPath: mountPoint, isDirectory: true)
        return [path, conflictPath].map { root.appendingPathComponent($0) }
    }

    /// The end of the hover text of the menu-bar icon.
    static func iconText(_ open: [TwoVersions]) -> String? {
        switch open.count {
        case 0: return nil
        case 1: return "two versions of \(open[0].name)"
        default: return "two versions of \(open.count) files"
        }
    }
}
