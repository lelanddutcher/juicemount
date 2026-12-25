import SwiftUI

/// The menu from top to bottom: the header, the lists, the buttons. It is as tall as
/// its content, but never taller than `limit`. Then the lists scroll, and the header
/// and the buttons stay: with many lists open, "Stop everything" was below the end of
/// a small screen.
struct MenuColumn<Top: View, Lists: View, Buttons: View>: View {
    let limit: CGFloat
    @ViewBuilder let top: Top
    @ViewBuilder let lists: Lists
    @ViewBuilder let buttons: Buttons

    var body: some View {
        MenuColumnLayout(limit: limit) {
            VStack(alignment: .leading, spacing: 0) { top }
            ScrollView(.vertical) {
                VStack(alignment: .leading, spacing: 0) { lists }
            }
            .scrollBounceBehavior(.basedOnSize)
            VStack(alignment: .leading, spacing: 0) { buttons }
        }
    }
}

private struct MenuColumnLayout: Layout {
    let limit: CGFloat

    private func heights(_ width: CGFloat?, _ subviews: Subviews) -> [CGFloat] {
        // Without a proposed height a scroll view is as tall as its content.
        var h = subviews.map { $0.sizeThatFits(ProposedViewSize(width: width, height: nil)).height }
        h[1] = min(h[1], max(0, limit - h[0] - h[2]))
        return h
    }

    func sizeThatFits(proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) -> CGSize {
        let width = proposal.width ?? subviews.map { $0.sizeThatFits(.unspecified).width }.max() ?? 0
        return CGSize(width: width, height: heights(width, subviews).reduce(0, +))
    }

    func placeSubviews(in bounds: CGRect, proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) {
        var y = bounds.minY
        for (view, height) in zip(subviews, heights(bounds.width, subviews)) {
            view.place(at: CGPoint(x: bounds.minX, y: y), proposal: ProposedViewSize(width: bounds.width, height: height))
            y += height
        }
    }
}
