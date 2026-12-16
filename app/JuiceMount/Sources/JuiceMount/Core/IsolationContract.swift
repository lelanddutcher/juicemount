import Foundation

/// Startup contract for test/acceptance bundles. scripts/build-app.sh stamps
/// `JMRequireIsolation` into Info.plist when JM_REQUIRE_ISOLATION=1; such a
/// bundle must never run against the ordinary user's state. Pure, so
/// Tests/IsolationContractProbe.swift checks it without launching the app.
enum IsolationContract {
    static let plistKey = "JMRequireIsolation"
    /// sysexits EX_CONFIG.
    static let refusalExitCode: Int32 = 78

    enum Decision: Equatable {
        case proceed
        case refuse(String)
    }

    /// Only a real boolean `false` leaves isolation optional. A missing key is
    /// an ordinary build; every other value (true, a string, a number, an
    /// array) is a requirement, so a mistyped plist fails closed.
    static func isRequired(_ plistValue: Any?) -> Bool {
        guard let plistValue else { return false }
        if type(of: plistValue) == Bool.self { return (plistValue as? Bool) != false }
        if let number = plistValue as? NSNumber {
            return !(CFGetTypeID(number) == CFBooleanGetTypeID() && !number.boolValue)
        }
        return true
    }

    /// `inspection` is the result of validating JM_APP_ISOLATION*: `.success(nil)`
    /// means no isolation was requested by the environment.
    static func decide<Scope>(requireIsolationPlistValue: Any?,
                              inspection: Result<Scope?, Error>) -> Decision {
        switch inspection {
        case .failure(let error):
            // Invalid isolation always fails closed, required or not.
            return .refuse("JuiceMount refused to start: invalid isolation environment: \(error.localizedDescription)")
        case .success(let scope):
            if isRequired(requireIsolationPlistValue) && scope == nil {
                return .refuse("JuiceMount refused to start: this test/acceptance bundle requires an isolated namespace (\(plistKey)). Launch it through the isolated harness with JM_APP_ISOLATION=1 and JM_APP_ISOLATION_ROOT; it was started without isolation.")
            }
            return .proceed
        }
    }
}
