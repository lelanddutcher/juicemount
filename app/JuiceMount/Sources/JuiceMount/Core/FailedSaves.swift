import Foundation

/// Failed saves as the menu shows them, what each button may do, and every text
/// about them. No UI and no network here: FailedSavesProbe tests this file.
///
/// The rule for all of it: a local copy can be the only copy of a save. No text
/// and no button may let a person delete one without its name, its true size and
/// the words "the only copy".

/// One failed save (`items` of GET /spool-recover?action=clear-failed).
struct FailedSave: Decodable, Equatable {
    /// `retry`: an upload can start again. `kept`: nothing uploads it any more.
    /// `no_name`: a file that this Mac has no record of; nothing touches it.
    /// `elsewhere`: its bytes are on the server too. `gone`: only a message.
    enum Kind: String { case retry, kept, noName = "no_name", elsewhere, gone }

    var path: String
    var kind: Kind
    var size: Int64
    var allocated: Int64
    var mayBeIncomplete: Bool
    /// Bytes of a large save that are only in a hidden file on the storage. "Save to this
    /// Mac" gets them back first.
    var onServer: Int64 = 0
    /// An upload stopped while it rewrote the file on the storage.
    var serverIncomplete: Bool

    enum CodingKeys: String, CodingKey {
        case path, kind, size, allocated
        case mayBeIncomplete = "may_be_incomplete"
        case onServer = "on_server"
        case serverIncomplete = "server_incomplete"
    }

    init(path: String, kind: Kind, size: Int64, allocated: Int64? = nil, serverIncomplete: Bool = false) {
        self.path = path
        self.kind = kind
        self.size = size
        self.allocated = allocated ?? size
        self.mayBeIncomplete = self.allocated < size
        self.serverIncomplete = serverIncomplete
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        path = try c.decode(String.self, forKey: .path)
        // A kind that this version does not know counts as the only copy.
        kind = Kind(rawValue: try c.decode(String.self, forKey: .kind)) ?? .kept
        size = try c.decode(Int64.self, forKey: .size)
        allocated = try c.decodeIfPresent(Int64.self, forKey: .allocated) ?? size
        mayBeIncomplete = try c.decodeIfPresent(Bool.self, forKey: .mayBeIncomplete) ?? (allocated < size)
        onServer = try c.decodeIfPresent(Int64.self, forKey: .onServer) ?? 0
        serverIncomplete = try c.decodeIfPresent(Bool.self, forKey: .serverIncomplete) ?? false
    }
}

/// The list as the service gave it. `listID` names exactly this list: the
/// service deletes nothing when its list is another one by then.
struct FailedSaveList: Decodable, Equatable {
    var ok: Bool
    var listID: String
    var items: [FailedSave]

    enum CodingKeys: String, CodingKey {
        case ok, items
        case listID = "list_id"
    }

    var kept: [FailedSave] { items.filter { $0.kind == .kept } }
    var onlyCopies: [FailedSave] { items.filter { $0.kind == .kept || $0.kind == .retry } }
    var noName: Int { items.filter { $0.kind == .noName }.count }
    var withoutLoss: Int { items.filter { $0.kind == .elsewhere || $0.kind == .gone }.count }
}

/// Answer of `retry-failed`.
struct RetryFailedResult: Decodable, Equatable {
    var ok: Bool
    var recovered: Int?
    var cannotUpload: Int?
    var error: String?

    enum CodingKeys: String, CodingKey {
        case ok, recovered, error
        case cannotUpload = "cannot_upload"
    }
}

/// Answer of `save-kept`.
struct SaveKeptResult: Decodable, Equatable {
    struct Saved: Decodable, Equatable {
        var path: String
        var size: Int64
        var mayBeIncomplete: Bool
        var serverIncomplete: Bool
        enum CodingKeys: String, CodingKey {
            case path, size
            case mayBeIncomplete = "may_be_incomplete"
            case serverIncomplete = "server_incomplete"
        }
    }
    struct Left: Decodable, Equatable {
        var path: String
        var error: String
    }

    var ok: Bool
    var folder: String?
    var saved: [Saved]?
    var left: [Left]?
    var error: String?
}

/// Answer of the confirmed `clear-failed`.
struct DiscardFailedResult: Decodable, Equatable {
    var ok: Bool
    var cleared: Int?
    var error: String?
}

/// Title, text and buttons of one window. The first button is the default.
struct FailedSavesWindow<Choice: Equatable>: Equatable {
    var title: String
    var text: String
    /// Shown in a scrolling list, one line each: every file, never "and more".
    var list: [String] = []
    var buttons: [Button]

    struct Button: Equatable {
        var choice: Choice
        var title: String
        var destructive = false
    }
}

enum FailedSaves {
    static func size(_ bytes: Int64) -> String {
        ByteCountFormatter.string(fromByteCount: bytes, countStyle: .file)
    }

    static func files(_ n: Int) -> String { n == 1 ? "1 file" : "\(n) files" }

    /// Files that no button touches: this Mac has no record of them.
    private static func noNameText(_ n: Int) -> String {
        "\(files(n)) without a name \(n == 1 ? "stays" : "stay") in JuiceMount's own folder."
    }

    private static func total(_ saves: [FailedSave]) -> String {
        size(saves.reduce(0) { $0 + $1.size })
    }

    static func line(_ save: FailedSave) -> String {
        var line = "\(save.path), \(size(save.size))"
        if save.mayBeIncomplete {
            line += " (may be incomplete: the disk holds \(size(save.allocated)) of it)"
        }
        if save.onServer > 0 {
            line += " (\(size(save.onServer)) of it is on the storage and comes back first)"
        }
        return line
    }

    // MARK: Menu

    /// The line above the buttons; nil when nothing needs a person.
    static func menuText(_ list: FailedSaveList?) -> String? {
        guard let kept = list?.kept, !kept.isEmpty else { return nil }
        let one = kept.count == 1
        return "\(files(kept.count)) (\(total(kept))) \(one ? "is" : "are") only on this Mac and cannot be uploaded. Save \(one ? "it" : "them") to a folder in your home folder."
    }

    static func retryText(_ r: RetryFailedResult?) -> String {
        guard let r else { return "JuiceMount did not answer. Try again." }
        guard r.ok else { return "The uploads did not start again: \(r.error ?? "unknown error")" }
        let started = r.recovered ?? 0, cannot = r.cannotUpload ?? 0
        var text: String
        switch started {
        case 0: text = cannot > 0 ? "No upload can start again." : "There is nothing to upload again."
        case 1: text = "1 upload starts again."
        default: text = "\(started) uploads start again."
        }
        if cannot > 0 {
            text += " \(files(cannot)) cannot be uploaded: save \(cannot == 1 ? "it" : "them") to this Mac."
        }
        return text
    }

    // MARK: Delete

    enum DiscardChoice: Equatable { case save, cancel, delete }

    /// nil when there is nothing to delete.
    static func discardWindow(_ list: FailedSaveList) -> FailedSavesWindow<DiscardChoice>? {
        let only = list.onlyCopies, spare = list.withoutLoss
        guard !only.isEmpty || spare > 0 else { return nil }
        var buttons: [FailedSavesWindow<DiscardChoice>.Button] = []
        var title: String, text: String
        if only.isEmpty {
            title = spare == 1 ? "Clear 1 entry?" : "Clear \(spare) entries?"
            text = "Nothing is lost: these entries hold no save that is only on this Mac."
            buttons = [.init(choice: .cancel, title: "Cancel"), .init(choice: .delete, title: "Clear")]
        } else {
            let one = only.count == 1
            title = "Delete the only copy of \(files(only.count))?"
            text = "\(one ? "This file" : "These \(only.count) files") (\(total(only))) never reached your storage. The copy on this Mac is the only copy. If you delete it, nobody can bring \(one ? "the file" : "the files") back."
            if spare > 0 { text += " \(spare == 1 ? "1 more entry is" : "\(spare) more entries are") cleared too; nothing is lost with \(spare == 1 ? "it" : "them")." }
            if !list.kept.isEmpty { buttons.append(.init(choice: .save, title: "Save to this Mac")) }
            buttons.append(.init(choice: .cancel, title: "Cancel"))
            buttons.append(.init(choice: .delete, title: "Delete \(files(only.count))", destructive: true))
        }
        if list.noName > 0 { text += " " + noNameText(list.noName) }
        let damaged = list.items.filter(\.serverIncomplete)
        if !damaged.isEmpty {
            text += " The version on your storage is damaged for \(files(damaged.count)), because the upload stopped half way."
        }
        return .init(title: title, text: text,
                     list: only.map(line) + damaged.map { "\($0.path): the version on your storage is damaged" }, buttons: buttons)
    }

    static func discardText(_ r: DiscardFailedResult?) -> String {
        guard let r else { return "JuiceMount did not answer in time. It can still delete the files that the window listed. Look at the list again." }
        guard r.ok else { return "Nothing was deleted: \(r.error ?? "unknown error")" }
        let n = r.cleared ?? 0
        return n == 1 ? "1 entry is gone." : "\(n) entries are gone."
    }

    // MARK: Save to this Mac

    enum SavedChoice: Equatable { case show, ok }

    static func savedWindow(_ r: SaveKeptResult?) -> FailedSavesWindow<SavedChoice> {
        let ok = [FailedSavesWindow<SavedChoice>.Button(choice: .ok, title: "OK")]
        guard let r else {
            return .init(title: "JuiceMount did not answer",
                         text: "The files may still be on their way. Look into the folder \"JuiceMount files kept from ...\" in your home folder, then at the menu. Nothing was deleted.",
                         buttons: ok)
        }
        let saved = r.saved ?? [], left = r.left ?? []
        guard r.ok, !saved.isEmpty, let folder = r.folder, !folder.isEmpty else {
            var text = "Nothing was deleted; the files are still on the list."
            if let error = r.error { text += " The reason: \(error)" }
            return .init(title: r.ok && left.isEmpty ? "There is nothing to save" : "The files were not saved",
                         text: r.ok && left.isEmpty ? "No file has to be saved to this Mac." : text,
                         list: left.map { "\($0.path): \($0.error)" }, buttons: ok)
        }
        let one = saved.count == 1
        var text = "\(one ? "It is" : "They are") in \(folder). JuiceMount could not prove that \(one ? "it is" : "they are") complete, so open \(one ? "it" : "them") before you delete the original\(one ? "" : "s"). To bring a file to your storage, copy it to the volume in Finder."
        var list: [String] = []
        for s in saved where s.mayBeIncomplete {
            list.append("\(s.path): may be incomplete, a part of it is not on this Mac")
        }
        for s in saved where s.serverIncomplete {
            list.append("\(s.path): the version on your storage is damaged, because its upload stopped half way. Copy the saved file over it")
        }
        if !left.isEmpty {
            text += " \(files(left.count)) could not be moved and \(left.count == 1 ? "is" : "are") still on the list."
            list += left.map { "\($0.path): not moved, \($0.error)" }
        }
        return .init(title: one ? "1 file is saved to this Mac" : "\(saved.count) files are saved to this Mac", text: text, list: list,
                     buttons: [.init(choice: .show, title: "Show in Finder")] + ok)
    }

    // MARK: Quit

    enum QuitChoice: Equatable { case wait, save, quit, cancel }

    /// `failed` counts all failed and declined entries of /spool. The list can be
    /// nil when the service did not give it.
    static func quitWindow(pendingFiles: Int, pendingBytes: Int64, pendingLinks: Int, stalled: Int,
                           failed: Int, list: FailedSaveList?) -> FailedSavesWindow<QuitChoice> {
        var parts: [String] = []
        let waits = pendingFiles > 0 || pendingLinks > 0
        if waits {
            var what = pendingFiles > 0 ? "\(files(pendingFiles)) (\(size(pendingBytes)))" : ""
            if pendingLinks > 0 { what += (what.isEmpty ? "" : " and ") + (pendingLinks == 1 ? "1 link" : "\(pendingLinks) links") }
            parts.append("\(what) \(pendingFiles + pendingLinks == 1 ? "is" : "are") not uploaded yet. If you quit now, the upload goes on the next time JuiceMount runs.")
        }
        let kept = list?.kept ?? []
        if !kept.isEmpty {
            let one = kept.count == 1
            parts.append("\(files(kept.count)) (\(total(kept))) \(one ? "is" : "are") only on this Mac and cannot be uploaded. Quitting does not delete \(one ? "it" : "them"). Save \(one ? "it" : "them") to a folder in your home folder, and JuiceMount stops asking about \(one ? "it" : "them").")
        }
        let noName = list?.noName ?? 0
        let others = max(0, failed - kept.count - noName)
        if others > 0 {
            parts.append("\(others) \(kept.isEmpty ? "" : "more ")failed \(others == 1 ? "entry needs" : "entries need") your attention in the menu.")
        }
        if noName > 0 { parts.append(noNameText(noName) + " The menu has no button for \(noName == 1 ? "it" : "them").") }
        if parts.isEmpty { parts.append("Some saves are not finished.") }
        var buttons: [FailedSavesWindow<QuitChoice>.Button] = []
        if waits || stalled > 0 || kept.isEmpty { buttons.append(.init(choice: .wait, title: "Wait for uploads")) }
        if !kept.isEmpty { buttons.append(.init(choice: .save, title: "Save to this Mac")) }
        buttons.append(.init(choice: .quit, title: "Quit anyway"))
        buttons.append(.init(choice: .cancel, title: "Cancel"))
        return .init(title: "Unfinished changes remain on this Mac", text: parts.joined(separator: "\n\n"),
                     list: kept.map(line), buttons: buttons)
    }
}
