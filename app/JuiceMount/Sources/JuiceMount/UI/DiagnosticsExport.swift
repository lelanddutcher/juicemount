import AppKit
import UniformTypeIdentifiers

/// "Export Diagnostics", in the menu and in Preferences.
@MainActor
enum DiagnosticsExport {
    static func start(mountPoint: String, metricsAddr: String) {
        FilePanels.save(mountPoint: mountPoint) { panel in
            panel.nameFieldStringValue = DiagnosticsExporter.suggestedFilename()
            panel.title = "Export JuiceMount Diagnostics"
            panel.message = "Save a zipped bundle of logs, metrics, and system state for support."
            // Suggest the Desktop. Without one the panel has its own place.
            if let desktop = FileManager.default.urls(for: .desktopDirectory, in: .userDomainMask).first {
                panel.directoryURL = desktop
            }
            panel.allowedContentTypes = [.zip]
            panel.canCreateDirectories = true
        } silent: {
            // Just when a report is needed most. macOS asks no permission for the home folder itself.
            write(to: FileManager.default.homeDirectoryForCurrentUser
                .appendingPathComponent(DiagnosticsExporter.suggestedFilename(), isDirectory: false), metricsAddr: metricsAddr)
        } chosen: {
            write(to: $0, metricsAddr: metricsAddr)
        }
    }

    /// The tools and the requests take some seconds, so not on the main thread.
    private static func write(to destination: URL, metricsAddr: String) {
        Task.detached(priority: .userInitiated) {
            do {
                try await DiagnosticsExporter(metricsAddr: metricsAddr).export(to: destination)
                await MainActor.run {
                    let alert = NSAlert()
                    alert.messageText = "Diagnostics exported"
                    alert.informativeText = "Saved to \(destination.path)"
                    alert.alertStyle = .informational
                    alert.addButton(withTitle: "Reveal in Finder")
                    alert.addButton(withTitle: "OK")
                    if alert.runModal() == .alertFirstButtonReturn {
                        VolumePath.reveal([destination])
                    }
                }
            } catch {
                await MainActor.run {
                    let alert = NSAlert()
                    alert.messageText = "Export failed"
                    alert.informativeText = error.localizedDescription
                    alert.alertStyle = .warning
                    alert.runModal()
                }
            }
        }
    }
}
