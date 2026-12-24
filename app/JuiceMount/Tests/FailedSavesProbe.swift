import Foundation

// Compile this file with the production Core/FailedSaves.swift.
@main
struct FailedSavesProbe {
    static var failures = 0
    static func expect<T: Equatable>(_ name: String, _ got: T, _ want: T) {
        if got == want { print("PASS \(name)") } else { failures += 1; print("FAIL \(name)\n  got  \(got)\n  want \(want)") }
    }
    static func has(_ name: String, _ text: String?, _ part: String) {
        if text?.contains(part) == true { print("PASS \(name)") } else { failures += 1; print("FAIL \(name): \"\(part)\" is not in\n  \(text ?? "nil")") }
    }
    static func decode<T: Decodable>(_ type: T.Type, _ json: String) -> T? {
        try? JSONDecoder().decode(type, from: Data(json.utf8))
    }

    static func main() {
        let mb: Int64 = 1_000_000
        let a = FailedSave(path: "Day 1/a.mov", kind: .kept, size: 100 * mb)
        let b = FailedSave(path: "Day 1/b.mov", kind: .kept, size: 120 * mb, allocated: 60 * mb)
        let r = FailedSave(path: "r.mov", kind: .retry, size: 5 * mb)
        let gone = FailedSave(path: "g.mov", kind: .gone, size: 0)
        let copy = FailedSave(path: "c.mov", kind: .elsewhere, size: 7 * mb)
        let odd = FailedSave(path: "0ab1", kind: .noName, size: 9 * mb)
        func list(_ items: [FailedSave]) -> FailedSaveList { .init(ok: true, listID: "id", items: items) }

        // What the service sends.
        let json = #"{"ok":true,"action":"clear-failed","preview":true,"list_id":"0f","note":"x","items":[{"path":"Day 1/a.mov","kind":"kept","size":100000000,"allocated":100000000,"may_be_incomplete":false,"attempts":0,"last_error":"e","server_incomplete":false},{"path":"n","kind":"something new","size":3,"allocated":1,"may_be_incomplete":true}]}"#
        let decoded = decode(FailedSaveList.self, json)
        expect("list id", decoded?.listID, "0f")
        expect("item", decoded?.items.first, a)
        expect("damaged on the storage", decode(FailedSave.self, #"{"path":"a","kind":"kept","size":1,"server_incomplete":true}"#)?.serverIncomplete, true)
        expect("a kind of a later version is the only copy", decoded?.onlyCopies.count, 2)
        expect("an answer without a list id is no list", decode(FailedSaveList.self, #"{"ok":true,"items":[]}"#), nil)
        expect("an item without a size is no list", decode(FailedSaveList.self, #"{"ok":true,"list_id":"1","items":[{"path":"a","kind":"kept"}]}"#), nil)

        // Menu.
        expect("menu: nothing kept", FailedSaves.menuText(list([r, gone, copy, odd])), nil)
        expect("menu: no list", FailedSaves.menuText(nil), nil)
        expect("menu: two", FailedSaves.menuText(list([a, b, r])),
               "2 files (\(FailedSaves.size(220 * mb))) are only on this Mac and cannot be uploaded. Save them to a folder in your home folder.")
        expect("menu: one", FailedSaves.menuText(list([a])),
               "1 file (\(FailedSaves.size(100 * mb))) is only on this Mac and cannot be uploaded. Save it to a folder in your home folder.")

        // Retry always says what it did.
        func retry(_ n: Int, _ cannot: Int) -> String { FailedSaves.retryText(.init(ok: true, recovered: n, cannotUpload: cannot, error: nil)) }
        expect("retry 8 and 3", retry(8, 3), "8 uploads start again. 3 files cannot be uploaded: save them to this Mac.")
        expect("retry 0 and 11", retry(0, 11), "No upload can start again. 11 files cannot be uploaded: save them to this Mac.")
        expect("retry 1 and 1", retry(1, 1), "1 upload starts again. 1 file cannot be uploaded: save it to this Mac.")
        expect("retry 0 and 0", retry(0, 0), "There is nothing to upload again.")
        expect("retry without an answer", FailedSaves.retryText(nil), "JuiceMount did not answer. Try again.")
        has("retry refused", FailedSaves.retryText(.init(ok: false, recovered: nil, cannotUpload: nil, error: "disk full")), "disk full")

        // Delete: name, true size, "the only copy", and never the default button.
        let window = FailedSaves.discardWindow(list([a, b, r, gone, copy, odd]))
        expect("delete: title", window?.title, "Delete the only copy of 3 files?")
        has("delete: true size", window?.text, FailedSaves.size(225 * mb))
        has("delete: only copy", window?.text, "is the only copy")
        has("delete: entries without loss", window?.text, "2 more entries are cleared too; nothing is lost with them.")
        has("delete: a file without a name stays", window?.text, "1 file without a name stays")
        expect("delete: every name with its size", window?.list, [
            "Day 1/a.mov, \(FailedSaves.size(100 * mb))",
            "Day 1/b.mov, \(FailedSaves.size(120 * mb)) (may be incomplete: the disk holds \(FailedSaves.size(60 * mb)) of it)",
            "r.mov, \(FailedSaves.size(5 * mb))",
        ])
        expect("delete: order of the buttons", window?.buttons.map(\.choice), [.save, .cancel, .delete])
        expect("delete: only the last is destructive", window?.buttons.map(\.destructive), [false, false, true])
        expect("delete: 300 files, 300 names", FailedSaves.discardWindow(list(Array(repeating: a, count: 300)))?.list.count, 300)
        expect("delete: only retries, nothing to save", FailedSaves.discardWindow(list([r]))?.buttons.map(\.choice), [.cancel, .delete])
        let spare = FailedSaves.discardWindow(list([gone, copy]))
        expect("clear: title", spare?.title, "Clear 2 entries?")
        expect("clear: Cancel is the default", spare?.buttons.first?.choice, .cancel)
        expect("delete: nothing", FailedSaves.discardWindow(list([odd])), nil)
        let half = FailedSave(path: "h.mov", kind: .kept, size: 5 * mb, serverIncomplete: true)
        let halfWindow = FailedSaves.discardWindow(list([a, half]))
        has("delete: the version on the storage is damaged", halfWindow?.text, "The version on your storage is damaged for 1 file")
        expect("delete: which one is damaged", halfWindow?.list.last, "h.mov: the version on your storage is damaged")
        expect("delete: no word about damage without one", window?.text.contains("damaged"), false)
        has("clear: a damaged version is named too", FailedSaves.discardWindow(list([FailedSave(path: "c.mov", kind: .elsewhere, size: 1, serverIncomplete: true)]))?.text, "damaged for 1 file")
        has("delete: no answer in time", FailedSaves.discardText(nil), "It can still delete")
        has("delete: the list changed", FailedSaves.discardText(.init(ok: false, cleared: nil, error: "the list of failed saves changed")), "Nothing was deleted")

        // Save.
        let answer = decode(SaveKeptResult.self, #"{"ok":true,"action":"save-kept","folder":"/Users/x/JuiceMount files kept from V/2026-12-24 09.05.07","saved":[{"path":"a.mov","file":"/f","size":10,"may_be_incomplete":false,"server_incomplete":true},{"path":"b.mov","file":"/g","size":10,"may_be_incomplete":true,"server_incomplete":false}],"left":[{"path":"c.mov","error":"disk full"}],"no_name":0}"#)
        let saved = FailedSaves.savedWindow(answer)
        expect("saved: title", saved.title, "2 files are saved to this Mac")
        has("saved: where", saved.text, "/Users/x/JuiceMount files kept from V/2026-12-24 09.05.07")
        has("saved: look first", saved.text, "open them before you delete the originals")
        has("saved: what is left", saved.text, "1 file could not be moved and is still on the list")
        has("saved: a part is missing here", saved.list.first, "a part of it is not on this Mac")
        expect("saved: notes", saved.list.map { String($0.prefix(24)) }, ["b.mov: may be incomplete", "a.mov: the version on yo", "c.mov: not moved, disk f"])
        expect("saved: buttons", saved.buttons.map(\.choice), [.show, .ok])
        let failed = FailedSaves.savedWindow(.init(ok: false, folder: nil, saved: nil, left: nil, error: "no home folder"))
        expect("not saved: title", failed.title, "The files were not saved")
        has("not saved: reason", failed.text, "no home folder")
        has("not saved: nothing lost", failed.text, "Nothing was deleted")
        let none = FailedSaves.savedWindow(.init(ok: true, folder: "/x", saved: [], left: [.init(path: "c.mov", error: "disk full")], error: nil))
        expect("none saved: title", none.title, "The files were not saved")
        expect("none saved: which and why", none.list, ["c.mov: disk full"])
        expect("nothing to save", FailedSaves.savedWindow(.init(ok: true, folder: "", saved: [], left: [], error: nil)).title, "There is nothing to save")
        has("save without an answer", FailedSaves.savedWindow(nil).text, "Nothing was deleted")

        // Quit.
        func quit(_ files: Int, _ links: Int, _ stalled: Int, _ failed: Int, _ l: FailedSaveList?) -> FailedSavesWindow<FailedSaves.QuitChoice> {
            FailedSaves.quitWindow(pendingFiles: files, pendingBytes: 3 * mb, pendingLinks: links, stalled: stalled, failed: failed, list: l)
        }
        let onlyKept = quit(0, 0, 0, 2, list([a, b]))
        expect("quit: waiting does not help kept files", onlyKept.buttons.map(\.choice), [.save, .quit, .cancel])
        has("quit: quitting deletes nothing", onlyKept.text, "Quitting does not delete them.")
        has("quit: true size", onlyKept.text, FailedSaves.size(220 * mb))
        expect("quit: names", onlyKept.list.count, 2)
        let both = quit(3, 1, 0, 3, list([a, r]))
        expect("quit: uploads and kept", both.buttons.map(\.choice), [.wait, .save, .quit, .cancel])
        has("quit: uploads", both.text, "3 files (\(FailedSaves.size(3 * mb))) and 1 link are not uploaded yet.")
        has("quit: other failures", both.text, "2 more failed entries need your attention")
        let plain = quit(0, 1, 0, 0, list([]))
        expect("quit: uploads only", plain.buttons.map(\.choice), [.wait, .quit, .cancel])
        has("quit: one link", plain.text, "1 link is not uploaded yet.")
        let nameless = quit(0, 0, 0, 2, list([a, odd]))
        has("quit: a file without a name", nameless.text, "1 file without a name stays in JuiceMount's own folder. The menu has no button for it.")
        expect("quit: it does not need attention in the menu", nameless.text.contains("attention"), false)
        let unknown = quit(0, 0, 0, 4, nil)
        has("quit: without the list", unknown.text, "4 failed entries need your attention")
        expect("quit: without the list no Save", unknown.buttons.map(\.choice), [.wait, .quit, .cancel])
        has("quit: stalled only", quit(0, 0, 2, 0, nil).text, "not finished")

        guard failures == 0 else { print("FailedSavesProbe: \(failures) failed"); exit(1) }
        print("FailedSavesProbe: all passed")
    }
}
