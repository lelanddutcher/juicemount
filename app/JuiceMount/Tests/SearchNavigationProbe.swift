import Foundation

// Compile this file with the production Core/SearchNavigation.swift.
@main
struct SearchNavigationProbe {
    static func expect<T: Equatable>(_ name: String, _ got: T, _ want: T) {
        guard got == want else {
            print("FAIL \(name): got \(got), want \(want)")
            exit(1)
        }
    }

    static func main() {
        let ids = ["a", "b", "c"]
        expect("down from the first", SearchNavigation.next(ids: ids, selection: ["a"], step: 1), "b")
        expect("up from the second", SearchNavigation.next(ids: ids, selection: ["b"], step: -1), "a")
        expect("down stops at the end", SearchNavigation.next(ids: ids, selection: ["c"], step: 1), "c")
        expect("up stops at the start", SearchNavigation.next(ids: ids, selection: ["a"], step: -1), "a")
        expect("down with nothing selected", SearchNavigation.next(ids: ids, selection: [], step: 1), "a")
        expect("up with nothing selected", SearchNavigation.next(ids: ids, selection: [], step: -1), "c")
        expect("down from several", SearchNavigation.next(ids: ids, selection: ["a", "b"], step: 1), "c")
        expect("a selection that is gone", SearchNavigation.next(ids: ids, selection: ["x"], step: 1), "a")
        expect("no results", SearchNavigation.next(ids: [String](), selection: [], step: 1), nil)
        expect("scopes", SearchNavigation.scopeFolders([
            ("Reel 10", true), ("Reel 2", true), (".hidden", true), ("notes.txt", false),
        ]), ["Reel 2", "Reel 10"])
        expect("a missing volume", SearchNavigation.scopeFolders(atMountPoint: "/nonexistent-juicemount"), nil)
        print("SearchNavigationProbe: all passed")
    }
}
