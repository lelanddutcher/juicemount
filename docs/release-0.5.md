# JuiceMount 0.5 release notes

JuiceMount 0.5.2 (build 42) is the current release for Apple Silicon Macs running macOS 26 or later. It is a reliability, security, and performance update to the 0.5 series (0.5.0 build 37, 0.5.1 build 38); the [changelog](../CHANGELOG.md) lists what changed. Get the app from [GitHub Releases](https://github.com/lelanddutcher/juicemount/releases/latest). The app checks for updates only when you choose **Check for Updates…**; it does not check in the background.

To have an AI coding agent do the install and verification for you, see [`agent-setup.md`](agent-setup.md).

## What 0.5 covers

JuiceMount presents a local NFS volume in Finder, backed by a SQLite metadata mirror, an SSD cache, a local write spool, and the pinned JuiceFS engine bundled with the app. JuiceFS reaches the Redis metadata service through an authenticated RESP proxy and stores file data in S3-compatible object storage. macFUSE is required on the Mac. Resident metadata and file ranges are designed to serve without a synchronous remote request; missing ranges and revalidation can still need the server.

Bounded packaged Finder checks passed for copy and directory workloads; focused checks also covered atomic offline publication, conflicting saves, cancellation, and interrupted upload retry. These results do not establish full Finder, slow-link, power-loss, or two-Mac acceptance. The limits below describe the workflows that still need qualification.

## Requirements and installation

- macOS 26 or later on Apple Silicon. Intel source builds have not been verified.
- [macFUSE](https://macfuse.github.io/). The app bundles its pinned JuiceFS engine; do not substitute an arbitrary Homebrew `juicefs` binary.
- A configured server. The one-command installer [`server/scripts/juicemount-setup.sh`](../server/scripts/juicemount-setup.sh) builds one from the release's digest-pinned compose and image digests (see [`server/INSTALL-TrueNAS.md`](../server/INSTALL-TrueNAS.md)). The Mac must be enrolled and approved in Manager. Keep Redis, MinIO, and Manager on a trusted LAN or private route.
- Approval for JuiceMount's bundled eject helper in **System Settings → General → Login Items & Extensions**. The helper must answer before the app starts a mount. **Start at login** is a separate app preference; it is not the eject-helper approval.

Download `JuiceMount.zip` and `SHA256SUMS` from the [0.5.2 release](https://github.com/lelanddutcher/juicemount/releases/tag/v0.5.2), verify the archive against the published checksum, unzip it, and move `JuiceMount.app` to `/Applications`. Start the app, finish Setup Assistant, approve the bundled helper if macOS asks, and confirm the volume appears in Finder. For source builds, see [signing and notarization](signing.md); an ad-hoc signed app cannot start a normal mount because the helper requires JuiceMount's Developer ID identity.

## Upgrading an existing install

Check **Pending uploads** in the menu bar before replacing the app. Let the queue drain to the server, or preserve the existing local spool and metadata so the same pending saves can be recovered. A completed Finder copy does not prove the background upload has finished. Use **Stop** and then **Quit** through the app; if it warns that work is active, resolve that state before replacing the bundle. Keep the previous app and a backup of the server's object data and Redis metadata. Do not delete the local spool, metadata database, or pending-upload records as part of an upgrade.

A plain re-run of `juicemount-setup.sh` never upgrades a started install. Starting in 0.5.2, upgrades of a 0.5.1+ setup-made install use `juicemount-setup.sh --upgrade` (with a 0.5.0 Redis ACL refusal guard, a downgrade guard, and automatic rollback of configuration and images on failure; data is never touched). See [Upgrading a setup-made install](../server/INSTALL-TrueNAS.md#upgrading-a-setup-made-install). Before updating a 0.5.0 server, read the upgrade sections of the [0.5.1 changelog](../CHANGELOG.md): the farm, the Redis proxy and Manager, and Link each have steps of their own.

The repository's `scripts/install.sh` installs a verified JuiceMount Developer ID signed bundle after the same queue and Stop/Quit checks. It refuses running GUI or serving processes and process-query failures; it never requests Quit, sends signals or unmounts. It stages and verifies the copy on the destination filesystem before retaining the previous bundle and promoting the new one. Failed staging artifacts remain for inspection; a failed promotion restores the previous bundle only when the destination is absent. The script prints retained paths. Its default source is `build/JuiceMount.app`; `--source /absolute/JuiceMount.app` selects an existing signed release and `--destination /absolute/Test.app` supports a disposable install. `--launchd` is canonical-destination only and refuses an existing agent. A rollback to 0.4 with 0.5 local state has not been qualified; checkpoint journals may use a newer schema, so an older app must not replay them without a separately verified recovery procedure.

## Current limits

- Full Finder acceptance, including final UI responsiveness, slow network behavior, and the complete release QA battery, remains open. Earlier latency and throughput figures describe specific workloads and machines.
- Fresh 0.5 server installation has not passed full acceptance. During the release check, anonymous access to the `minio/minio` image that 0.5.0 pinned returned 401 at Docker Hub and Quay. The 0.5.1 compose pins `pgsty/silo` (a maintained fork of MinIO with the same S3 API) by digest instead; a registry lookup of that digest succeeds, and `juicemount-setup.sh --dry-run` passes against the 0.5.1 release. Neither shows that a full stack runs on your hardware. Verify access to every image digest before a fresh setup or before replacing a working stack, and preserve the existing deployment and data until then.
- Fresh installation and upgrade on other Macs have not passed final acceptance. Keep the previous app and backups until your own volume and pending-upload state are verified after upgrading.
- Offline reads depend on metadata and ranges already present locally. The complete pin, disconnect, edit, reconnect, and power-loss workflows remain under test. Preserve every pending save until canonical publication is confirmed.
- Two-physical-Mac leases and simultaneous project editing remain under test.
- Link route, reconnect, and revoke behavior is not yet fully accepted. Use a trusted system private route for remote access.
- Automatic recovery of accepted replacement saves is on by default when the spool is enabled, unless you explicitly turn it off. Completing a replacement that needs a new stage also requires provider support for stage births. The default server proxy runs in passthrough mode with stage births off, so those saves remain pending until a capable provider is available. Preserve the local spool and metadata. Enabling stricter proxy modes requires a separately qualified rollout; the complete disconnected and multi-Mac workflows remain unqualified.
- Apple Quick Look previews use original file data. The bundled third-party thumbnail extension does not replace Apple's native preview handling for file types Apple already covers.
- GPU worker and deployed derivative queue recovery, plus the downstream consumer pin workflow, remain open. Consumer provenance and canonical publication across the complete workflow remain unqualified.
