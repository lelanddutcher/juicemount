#!/bin/bash
# Tests with real NFS mounts on macOS, without an administrator:
#   - an eject while the servers are away and a WRITE waits, five times each way;
#   - the volume leaves in the middle of a save, by force, and right after one;
#   - a volume that macOS gave up comes back, five times;
#   - the menu's code on a volume that does not answer.
# usage: mac-volume-tests.sh PATH-TO-juicemount-mount-probe [ROUNDS]
# The parts run at the same time, each in its own process. About 3 minutes.
set -euo pipefail
cd "$(dirname "$0")/.."
probe=$1
rounds=${2:-5}
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/volume-tests.XXXXXX")
trap 'rm -rf "$work"' EXIT
cp "$probe" "$work/juicemount-mount-probe" # the tests look for it beside themselves
go test -c -o "$work/bridge.test" ./bridge
go test -c -o "$work/probe.test" ./cmd/juicemount-mount-probe
C=app/JuiceMount/Sources/JuiceMount/Core
swiftc -parse-as-library -o "$work/menu" app/JuiceMount/Tests/SilentVolumeProbe.swift \
  "$C"/{VolumePath,VolumeAccessProbe,PermissionChecks,MountTable,ResumeOnce,MainLoop}.swift \
  "$C"/../UI/FilePanels.swift
export JM_EJECT_ROUNDS=$rounds JM_GIVEN_UP_ROUNDS=$rounds JM_SILENT_VOLUME_PROBE="$work/menu"

parts=()
part() { # NAME PROGRAM TEST
  "$work/$2" -test.v -test.timeout 8m -test.run "$3" >"$work/$1.log" 2>&1 &
  parts+=("$1:$!")
}
part eject-diskutil bridge.test '^TestAnEjectOnTheRealKernel$/^diskutil'
part eject-shell bridge.test '^TestAnEjectOnTheRealKernel$/^command'
part eject-save bridge.test '^TestAForcedEjectOnTheRealKernel$'
part given-up probe.test '^TestAVolumeThatMacOSGaveUpComesBack$'
part menu probe.test '^TestTheMenuOnASilentVolume$'

failed=0
for p in "${parts[@]}"; do
  log="$work/${p%%:*}.log"
  if wait "${p##*:}" && grep -q '^--- PASS' "$log"; then
    echo "== ${p%%:*}: passed"
    grep -E '^ *(--- |[a-z_]+_test\.go:|ok  |FAIL)' "$log" || true
  else
    failed=1
    echo "== ${p%%:*}: FAILED"
    tail -200 "$log"
  fi
done
exit $failed
