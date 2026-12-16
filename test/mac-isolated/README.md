# Isolated Mac harness

`run.sh` builds (optionally), mounts and exercises JuiceMount on a Mac with no
password prompt and no contact with the user's real app state. It uses a private
scratch root, a scratch loopback Redis and a scratch JuiceFS volume, runs the
bundled service with `JM_APP_ISOLATION=1`, mounts at `$ISO/volume`, does file
I/O, then tears everything down and fails if any process or mount is left.

It never touches `/Applications/JuiceMount.app`, `/Volumes`, `launchctl`,
`SMAppService`, the Keychain or `sudo`. Needs macOS, `redis-server` and `python3`.

```
test/mac-isolated/run.sh --build                # ad-hoc build, then run
test/mac-isolated/run.sh                        # reuse the bundle in --build-dir
test/mac-isolated/run.sh --volume-name "My Pool"
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--build` | off | `JM_ADHOC=1 JM_QUICK=1 JM_REQUIRE_ISOLATION=1 scripts/build-app.sh --release` into `--build-dir`. Uses `SDKROOT` if set; otherwise `MacOSX26.5.sdk` when the default CLT SDK is newer. `JM_COMMIT` overrides the commit. |
| `--build-dir DIR` | `$HOME/jm-test-build` | Fresh or empty for `--build`; holds `JuiceMount.app`. |
| `--iso-root DIR` | `$HOME/jm-iso` | Private root. `DIR/s.sock` must be at most 103 bytes. Not under `/tmp`, `~/Library`, `/Volumes`. |
| `--volume-name NAME` | none | Sends `volume_name` in `start` and checks `NSURLVolumeNameKey`. Needs a build that has the Finder volume-name change; this tree's engine ignores the field. |
| `--no-isolation-negative-test` | test on | Skips the negative test. |

Ports (loopback only): `JM_ISO_REDIS_PORT` 21379, `JM_ISO_NFS_PORT` 21049,
`JM_ISO_METRICS_PORT` 21050, `JM_ISO_FUSE_METRICS_PORT` 21568.

## What it checks

1. **Negative test.** If the bundle carries `JMRequireIsolation=true`, the GUI
   binary started without `JM_APP_ISOLATION` must exit `78` within 10 s, the
   service `--serve` (if its bundle carries the key) must exit non-zero citing
   `JMRequireIsolation`, and no socket or mount may appear. Both are time-bounded.
2. Scratch Redis + `juicefs format`, service start, framed `ready` and `start`.
3. A mount on `$ISO/volume` within 15 s, `/health` on the metrics port.
4. A 4 MiB+ random file: write + fsync, SHA-256 read-back, rename, SHA-256, unlink.
5. Teardown: framed `shutdown`, then `SIGTERM` to the service, unmount everything
   under the root (`volume` and `fuse-internal`), stop Redis, and no process left
   that names the root in argv or in `JM_APP_ISOLATION_ROOT`. Exit `0` on pass, `3` if only teardown failed.

Logs stay in `$ISO/logs`. A new run refuses to start, without touching the
existing session, if a mount or process already names the root. Remove the root yourself when done.

`JM_REQUIRE_ISOLATION=1` is for test bundles only: `build-app.sh` refuses it with
`--distribution` and without `JM_ADHOC=1 JM_QUICK=1`.
