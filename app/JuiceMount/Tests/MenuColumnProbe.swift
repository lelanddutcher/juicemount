import AppKit
import SwiftUI

/// The menu is as tall as its content up to the limit; then the lists scroll, and the
/// header and the buttons stay whole.
@main
struct MenuColumnProbe {
    final class Seen { var top = CGRect.zero, buttons = CGRect.zero }

    @MainActor
    static func main() {
        var failures = 0
        for (rows, limit, want) in [(5, 700.0, 40 + 5 * 20 + 300.0), (100, 700.0, 700.0), (0, 700.0, 340.0), (100, 100.0, 340.0)] {
            let seen = Seen()
            let host = NSHostingController(rootView: MenuColumn(limit: limit) {
                Color.red.frame(height: 40).onGeometryChange(for: CGRect.self) { $0.frame(in: .global) } action: { seen.top = $0 }
            } lists: {
                ForEach(0..<rows, id: \.self) { Text("row \($0)").frame(height: 20) }
            } buttons: {
                Color.blue.frame(height: 300).onGeometryChange(for: CGRect.self) { $0.frame(in: .global) } action: { seen.buttons = $0 }
            }.frame(width: 340))
            let size = host.sizeThatFits(in: NSSize(width: 340, height: 10_000))
            let window = NSWindow(contentRect: NSRect(origin: .zero, size: size), styleMask: [.borderless], backing: .buffered, defer: false)
            window.contentView = host.view
            window.setContentSize(size)
            host.view.layoutSubtreeIfNeeded()
            let end = Date() + 1
            while Date() < end { _ = RunLoop.main.run(mode: .default, before: Date() + 0.05) }
            let ok = abs(size.height - want) < 1 && abs(seen.top.height - 40) < 1 && abs(seen.buttons.height - 300) < 1
                && abs(seen.top.minY) < 1 && abs(seen.buttons.maxY - size.height) < 1
            print("\(ok ? "ok  " : "FAIL") \(rows) rows, limit \(limit): \(size.height) (want \(want)), top \(seen.top), buttons \(seen.buttons)")
            if !ok { failures += 1 }
        }
        exit(failures == 0 ? 0 : 1)
    }
}
