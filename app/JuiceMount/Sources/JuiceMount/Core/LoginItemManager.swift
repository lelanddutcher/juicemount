import Foundation
import ServiceManagement

/// Manages the "Start at Login" preference using SMAppService (macOS 13+).
/// This registers the JuiceMount app to launch automatically when the user logs in.
enum LoginItemManager {
    // SMAppService can take minutes to answer. Never on the main thread, and
    // in the order of the clicks.
    private static let queue = DispatchQueue(label: "com.juicemount.login-item", qos: .userInitiated)

    static func setEnabled(_ enabled: Bool) {
        guard AppIsolation.active == nil else { return }
        queue.async { apply(enabled) }
    }

    private static func apply(_ enabled: Bool) {
        let service = SMAppService.mainApp
        do {
            if enabled {
                if service.status == .enabled { return }
                try service.register()
            } else {
                if service.status != .enabled { return }
                try service.unregister()
            }
        } catch {
            NSLog("LoginItemManager: failed to update login item status: \(error.localizedDescription)")
        }
    }
}
