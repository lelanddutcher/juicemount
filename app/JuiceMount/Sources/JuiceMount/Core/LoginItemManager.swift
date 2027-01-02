import Foundation
import ServiceManagement

/// Manages the "Start at Login" preference using SMAppService (macOS 13+).
/// This registers the JuiceMount app to launch automatically when the user logs in.
enum LoginItemManager {

    /// Registers or unregisters Start at Login. Returns false when refused
    /// (for example, E-25: running from Downloads or a disk image) or when
    /// SMAppService throws.
    @discardableResult
    static func setEnabled(_ enabled: Bool) -> Bool {
        guard AppIsolation.active == nil else { return false }
        if enabled, AppLocationGuard.issue(forBundlePath: Bundle.main.bundlePath, isolated: false) != nil {
            NSLog("LoginItemManager: refused to register Start at Login outside /Applications")
            return false
        }
        let service = SMAppService.mainApp
        do {
            if enabled {
                if service.status == .enabled { return true }
                try service.register()
            } else {
                if service.status != .enabled { return true }
                try service.unregister()
            }
            return true
        } catch {
            NSLog("LoginItemManager: failed to update login item status: \(error.localizedDescription)")
            return false
        }
    }

    static var isEnabled: Bool {
        if AppIsolation.active != nil { return false }
        return SMAppService.mainApp.status == .enabled
    }
}
