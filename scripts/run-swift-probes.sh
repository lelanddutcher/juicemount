#!/usr/bin/env bash
# Builds and runs the probes in app/JuiceMount/Tests that check the app's own
# sources: small programs without a window, a mount or a login keychain.
#
#   scripts/run-swift-probes.sh <empty folder, not below /tmp or ~/Library>
#
# JM_REDIS_OPTIONS_SERVER names a redis-server for the Go tests that write the
# status answers which ReplacementDispositionProbe reads.
#
# By hand only: `RedisCredentialMigrationProbe keychain`, which writes to the
# login keychain (see the head of that file).
set -euo pipefail
cd "$(dirname "$0")/.."
redis=${JM_REDIS_OPTIONS_SERVER:?}
mkdir -p "$1"
work=$(cd "$1" && pwd -P)
tests=app/JuiceMount/Tests
core=app/JuiceMount/Sources/JuiceMount/Core

# --- Build: a few at a time, each with its own log ---------------------------
builds=()
build() { # program, source or option...
  out=$1; shift
  swiftc -parse-as-library -module-cache-path "$work/modules" "$@" -o "$work/$out" >"$work/$out.log" 2>&1 &
  builds+=("$!:$out")
  if [ "${#builds[@]}" -ge 3 ]; then finish; fi
}
finish() {
  bad=0
  for b in ${builds[@]+"${builds[@]}"}; do
    wait "${b%%:*}" || { cat "$work/${b#*:}.log"; echo "FAIL: ${b#*:} does not build"; bad=1; }
  done
  builds=()
  [ "$bad" = 0 ]
}
only() { # probe, Core source...
  p=$1; shift
  build "$p" "$tests/$p.swift" "${@/#/$core/}"
}
# These need every Core source. They never call the engine: its symbols stay open.
module="$work/module"; mkdir -p "$module"
printf 'module JuiceMountCore {\n  header "%s"\n  export *\n}\n' \
  "$PWD/app/JuiceMount/Sources/JuiceMountCore/include/JuiceMountCore.h" >"$module/module.modulemap"
sources=()
for f in "$core"/*.swift; do
  if [ "${f##*/}" != ServerController.swift ]; then sources+=("$f"); fi
done
whole() { # program, source...
  p=$1; shift
  build "$p" -I "$module" -Xlinker -undefined -Xlinker dynamic_lookup "$@" "${sources[@]}"
}
# A type of the user interface that Core names; most probes bring their own.
cat >"$work/PreflightStub.swift" <<'SWIFT'
enum OnboardingPreflight {
    enum ParseResult { case success((String, UInt16)); case failure(String) }
    static func parseRedisHostPort(_ raw: String) -> ParseResult { .failure("probe stub") }
}
SWIFT

only PermissionCheckProbe PermissionChecks.swift
only ShutdownOutcomeProbe ShutdownOutcome.swift
only SpoolStatusDecisionProbe SpoolStatus.swift TwoVersions.swift
only ReplacementDispositionProbe SpoolStatus.swift TwoVersions.swift
only QuitEjectCountdownProbe QuitEjectCountdown.swift
only QuitCountdownTerminateLaterHarness QuitEjectCountdown.swift QuitCountdownDriver.swift
only QuitFromAClickHarness QuitStart.swift
only UnmountHelperDecisionProbe UnmountHelperService.swift
only UnmountHelperCommandProbe UnmountHelperService.swift UnmountHelperCommand.swift
only EjectNowReplyWalkProbe UnmountHelperService.swift
only EjectNowSequenceProbe QuitEjectCountdown.swift UnmountHelperService.swift
only EjectNowContractProbe UnmountHelperService.swift EjectNowRunner.swift
only VolumeHoldersLibprocProbe QuitEjectCountdown.swift MountTable.swift VolumeHolders.swift
whole PreviewConfigProbe "$tests/PreviewConfigProbe.swift" "$work/PreflightStub.swift"
whole LocalControlProbe test/local-control-probe.swift "$work/PreflightStub.swift"
whole AppIsolationStorageProbe "$tests/AppIsolationStorageProbe.swift"
whole EnrollmentCredentialProbe "$tests/EnrollmentCredentialProbe.swift"
whole RedisCredentialMigrationProbe "$tests/RedisCredentialMigrationProbe.swift"
whole ReplacementPreferencesPersistenceProbe "$tests/ReplacementPreferencesPersistenceProbe.swift"
finish

# --- Run ---------------------------------------------------------------------
status=0
says() { # name, command...: one line when it passes, everything when it fails
  name=$1; shift
  if "$@" >"$work/out" 2>&1; then echo "PASS $name"
  else cat "$work/out"; echo "FAIL $name"; status=1; fi
}
for p in PermissionCheckProbe ShutdownOutcomeProbe SpoolStatusDecisionProbe QuitEjectCountdownProbe \
         QuitCountdownTerminateLaterHarness QuitFromAClickHarness UnmountHelperDecisionProbe UnmountHelperCommandProbe \
         EjectNowReplyWalkProbe EjectNowSequenceProbe; do
  says "$p" "$work/$p"
done
mkdir "$work/holders"
says VolumeHoldersLibprocProbe "$work/VolumeHoldersLibprocProbe" "$work/holders"
says EjectNowContractProbe env JM_GUI_EJECT_PROBE="$work/EjectNowContractProbe" \
  go test -count=1 -run '^TestEjectNowGUIContract$' ./bridge

# The two command line programs and the app's client against the real controls.
go build -o "$work/jmctl" ./cmd/jmctl
go build -o "$work/juicemount" ./cmd/juicemount
says LocalControlProbe env JM_H7_JMCTL="$work/jmctl" JM_H7_CLI="$work/juicemount" \
  JM_H7_SWIFT_PROBE="$work/LocalControlProbe" python3 scripts/tagged-tests.py run --tags h7_acceptance ./bridge

# The app's own test mode: every file in a private folder, no keychain.
scope() { # folder name, command...
  root="$work/$1"; shift
  if [ ! -d "$root" ]; then
    mkdir -m 700 "$root" "$root/tmp"
    (umask 077; printf 'JuiceMount isolated state v1\n' >"$root/.juicemount-isolated-v1")
  fi
  env JM_APP_ISOLATION=1 JM_APP_ISOLATION_ROOT="$root" TMPDIR="$root/tmp" \
    JM_APP_ISOLATION_FUSE_METRICS_ADDR=127.0.0.1:1 \
    JM_ENDPOINT_VECTORS="$PWD/internal/credstore/testdata/endpoint_vectors.json" \
    JM_DEVICE_VECTORS="$PWD/internal/credstore/testdata/device_fingerprint_vectors.json" \
    JM_SCOPE_SENTINEL="$work/sentinel" "$@"
}
for p in PreviewConfigProbe EnrollmentCredentialProbe RedisCredentialMigrationProbe; do
  says "$p" scope "${p%%Probe}" "$work/$p"
done
(umask 077; echo 'not to be touched' >"$work/sentinel")
a="$work/AppIsolationStorageProbe"
says "AppIsolationStorageProbe normal" "$a" normal
says "AppIsolationStorageProbe reject" env JM_APP_ISOLATION=1 JM_APP_ISOLATION_ROOT="$work/none" "$a" reject
for mode in write read helper-marker files; do
  says "AppIsolationStorageProbe $mode" scope storage "$a" "$mode"
done
scope damaged true
(umask 077; echo 'not a property list' >"$work/damaged/preferences.plist")
says "AppIsolationStorageProbe refuse-preferences" scope damaged "$a" refuse-preferences

# The preferences of a bundle of its own, over several starts. The sandbox
# lets the program write in its own folder only.
own="$work/bundle"; mkdir -m 700 "$own"; mkdir -p "$own/Probe.app/Contents/MacOS"
domain="com.juicemount.probe.recovery.$(uuidgen | tr -d - | tr A-F a-f)"
cp "$work/ReplacementPreferencesPersistenceProbe" "$own/Probe.app/Contents/MacOS/Probe"
cat >"$own/Probe.app/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>CFBundleIdentifier</key><string>$domain</string>
<key>CFBundleExecutable</key><string>Probe</string>
<key>CFBundlePackageType</key><string>APPL</string>
</dict></plist>
PLIST
for phase in namespace-seed namespace-read default-enable reload-disable reload-off cleanup; do
  says "ReplacementPreferencesPersistenceProbe $phase" sandbox-exec \
    -p "(version 1)(allow default)(deny file-write*)(allow file-write* (subpath \"$own\") (literal \"/dev/null\"))" \
    "$own/Probe.app/Contents/MacOS/Probe" "$own" "$domain" "$phase" "$work/denied-$phase"
done

# The answers of the real spool status, not JSON written by hand.
mkdir -m 700 "$work/go"
if TMPDIR="$work/go" JM_REDIS_OPTIONS_SERVER_SHA256="$(shasum -a 256 "$redis" | cut -d' ' -f1)" \
    go test -count=1 -v -tags redisoptionsacceptance,latency_acceptance \
    -run '^(TestReplacementProcessAuthorityChanges|TestReplacementAvailabilityLocalStatesAndNoRemoteStatusRead)$' \
    ./nfs >"$work/status.log" 2>&1; then
  python3 - "$work" <<'PY'
import json, pathlib, re, sys
work = pathlib.Path(sys.argv[1])
found = {}
for text in re.findall(r"replacement_(?:spool|availability)_status=(\{.*\})", (work / "status.log").read_text()):
    for entry in json.loads(text)["entries"]:
        found.setdefault(entry.get("replacement_state"), text)
order = ["waiting_writer", "writer_changed"] + sorted(k for k in found if k and k not in ("waiting_writer", "writer_changed"))
for i, state in enumerate(order):
    (work / f"status-{i}.json").write_text(found[state])
PY
  says ReplacementDispositionProbe "$work/ReplacementDispositionProbe" "$work"/status-*.json
else
  tail -n 60 "$work/status.log"; echo "FAIL ReplacementDispositionProbe: no status answers"; status=1
fi
exit "$status"
