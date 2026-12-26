import Foundation

// Compile this file with the production Core/TwoVersions.swift.
@main
struct TwoVersionsProbe {
    static var failures = 0
    static func expect<T: Equatable>(_ name: String, _ got: T, _ want: T) {
        if got == want { print("PASS \(name)") } else { failures += 1; print("FAIL \(name)\n  got  \(got)\n  want \(want)") }
    }

    static func main() {
        // What the service sends (FileConflictView in nfs/spool_status.go).
        let json = #"[{"path":"Day 1/Interview.prproj","conflict_path":"Day 1/Interview (conflict studio 2026-12-24 101500).prproj","at_unix":1,"unread":true},{"path":"b.txt","conflict_path":"b (conflict studio 2026-12-24 101400).txt","at_unix":2,"unread":false},{"path":"c.txt"},{"unread":true}]"#
        let all = (try? JSONDecoder().decode([TwoVersions].self, from: Data(json.utf8))) ?? []
        expect("an item without a name does not empty the list", all.count, 4)
        let open = TwoVersions.open(all)
        expect("only what nobody here has opened, and what has both names", open.map(\.path), ["Day 1/Interview.prproj"])
        guard let one = open.first else { exit(1) }
        expect("title", one.title, "Two versions of Interview.prproj")
        expect("both files, on the volume", one.files(in: "/Volumes/Team #1").map(\.path),
               ["/Volumes/Team #1/Day 1/Interview.prproj", "/Volumes/Team #1/Day 1/Interview (conflict studio 2026-12-24 101500).prproj"])
        expect("hover text names both", one.detail,
               "Interview.prproj: the other version\nInterview (conflict studio 2026-12-24 101500).prproj: your version\nThis goes away when you open the other version.")
        expect("icon: nothing to tell", TwoVersions.iconText([]), nil)
        expect("icon: one", TwoVersions.iconText(open), "two versions of Interview.prproj")
        func many(_ n: Int) -> [TwoVersions] {
            (0..<n).map { TwoVersions(path: "\($0).txt", conflictPath: "\($0) (conflict).txt", unread: true) }
        }
        expect("icon: three", TwoVersions.iconText(many(3)), "two versions of 3 files")
        expect("menu: two need no line for the rest", TwoVersions.more(many(2)), nil)
        expect("menu: five", TwoVersions.more(many(5)), "and 3 more")
        // Another save to the same copy is not another item.
        expect("the same two names are the same item", Set((many(2) + many(2)).map(\.id)).count, 2)
        exit(failures == 0 ? 0 : 1)
    }
}
