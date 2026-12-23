import Foundation

/// Decisions behind the Search window, kept free of SwiftUI so
/// Tests/SearchNavigationProbe.swift can run them.
enum SearchNavigation {
    /// The result to select after an arrow key. The ends stop, they do not
    /// wrap. With several results selected, the move starts at the edge in the
    /// direction of travel. nil when there are no results.
    static func next<ID: Hashable>(ids: [ID], selection: Set<ID>, step: Int) -> ID? {
        guard let first = ids.first, let last = ids.last else { return nil }
        let selected = ids.indices.filter { selection.contains(ids[$0]) }
        guard let from = step > 0 ? selected.last : selected.first else {
            return step > 0 ? first : last
        }
        return ids[min(max(from + step, 0), ids.count - 1)]
    }

    /// The folders offered as a search scope: the visible top-level folders of
    /// the volume, in Finder order.
    static func scopeFolders(_ entries: [(name: String, isDirectory: Bool)]) -> [String] {
        entries.filter { $0.isDirectory && !$0.name.hasPrefix(".") }
            .map(\.name)
            .sorted { $0.localizedStandardCompare($1) == .orderedAscending }
    }

    /// Reads the volume root, nil when that fails. It can wait on the volume:
    /// never call it on the main thread.
    static func scopeFolders(atMountPoint path: String) -> [String]? {
        let root = URL(fileURLWithPath: path, isDirectory: true)
        guard let items = try? FileManager.default.contentsOfDirectory(
            at: root, includingPropertiesForKeys: [.isDirectoryKey], options: [.skipsHiddenFiles]) else { return nil }
        return scopeFolders(items.map { item in
            (item.lastPathComponent,
             (try? item.resourceValues(forKeys: [.isDirectoryKey]))?.isDirectory ?? false)
        })
    }
}
