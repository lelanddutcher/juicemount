# Standalone JuiceMount Manager container.
#
# This image is for users who run the manager WITHOUT juicemount-server
# on the same host (e.g. TrueNAS users whose NFS gateway lives on the
# Mac client). Users running juicemount-server already get the manager
# embedded at /manager/ on the existing metrics port — no separate
# container needed.
#
# Standalone mode talks to Redis + MinIO directly via jfs://<vol> URLs.
# Network reachability to MinIO is required from inside this container
# — typically by attaching it to the juicemount stack's docker network
# (see docs/INSTALL-TrueNAS.md for the YAML snippet).

# ----- Stage 1: builder -----
ARG JM_VERSION
ARG JM_COMMIT
FROM golang:1.26.12-alpine AS builder
ARG JM_VERSION
ARG JM_COMMIT

WORKDIR /src

RUN apk add --no-cache git build-base

RUN test -n "$JM_VERSION" \
    && echo "$JM_COMMIT" | grep -Eq '^[0-9a-f]{40}$'

COPY go.mod go.sum ./
# go.mod replaces juicefs with this vendored tree; module download needs it.
COPY third_party/juicefs ./third_party/juicefs
RUN go mod download

COPY . .

# CGO not required (no sqlite, no FUSE in this binary). Fully static.
# The JuiceFS metadata client (smart folders in standalone mode) speaks Redis
# only: the tags drop the other metadata engines, which sqlite would need CGO.
# No cache mounts — stale Go build cache served old binaries even with
# --no-cache (BuildKit cache mounts persist independently of layer cache).
# ts_omit_peerapiserver: Link's NAS node (in userspace networking) would
# otherwise open Tailscale's peer API on every host address, which the Link
# node container's host networking puts on the NAS's LAN. Link does not use
# it (no Taildrop, no exit-node DNS).
RUN CGO_ENABLED=0 GOOS=linux \
    go build -tags nosqlite,nomysql,nopg,notikv,nobadger,noetcd,ts_omit_peerapiserver -ldflags="-s -w -X github.com/lelanddutcher/juicemount/internal/version.Version=${JM_VERSION} -X github.com/lelanddutcher/juicemount/internal/version.Commit=${JM_COMMIT}" \
      -o /out/juicemount-manager ./cmd/juicemount-manager

# The juicefs the Manager runs (sync, warmup, gc, fsck, status): this
# repository's patched build of third_party/juicefs, not the base image's.
# Patch 0016 confines its file:// backend to the root folder of each sync.
# Built in the module's own directory so its go.mod/go.sum choose the
# dependencies; version pin and ldflags come from SOURCE.json. Object
# backends the destinations use (s3, b2, sftp, webdav, nfs) stay in. cgo is
# required (zstd, lz4); the musl build is linked statically so it runs on
# the Debian runtime below.
RUN cd third_party/juicefs \
    && ldflags="$(sed -n 's/^ *"ldflags": "\(.*\)",*$/\1/p' SOURCE.json)" \
    && sed -n 's/^ *"version_output": "\(.*\)",*$/\1/p' SOURCE.json > /out/juicefs.version \
    && test -n "$ldflags" && test -s /out/juicefs.version \
    && CGO_ENABLED=1 GOOS=linux \
       go build -trimpath -tags nocos,nobos,nohdfs,noibmcos,noobs,nooss,noqingstor,noswift,noazure,nogs,noufile,nodragonfly,nosqlite,nomysql,nopg,notikv,nobadger,noetcd \
         -ldflags="$ldflags -linkmode external -extldflags '-static'" -o /out/juicefs .

# ----- Stage 2: runtime -----
# juicedata/mount supplies the runtime (fuse, curl, CA bundle). Its
# /usr/local/bin/juicefs is replaced below by the patched build.
FROM juicedata/mount:ce-v1.3.1
ARG JM_VERSION
ARG JM_COMMIT
ARG TARGETARCH
LABEL org.opencontainers.image.version="${JM_VERSION}" \
      org.opencontainers.image.revision="${JM_COMMIT}"

# Headscale (Tier-2 Link): fetched at build time so the manager can
# supervise it as a child process — one container, one deploy. Pinned
# version; v0.29.x speaks the 2026-era tsnet client protocol (0.26 rejects
# noise handshakes from tailscale v1.102 clients — live-verified).
# The pinned mount base supplies curl and its CA bundle. Validate those
# capabilities before HTTPS; mutable apt pool upgrades are unnecessary here.
RUN command -v curl >/dev/null \
    && test -r /etc/ssl/certs/ca-certificates.crt \
    && test -s /etc/ssl/certs/ca-certificates.crt \
    && curl_caps="$(curl -q --version)" \
    && printf '%s\n' "$curl_caps" \
    && printf '%s\n' "$curl_caps" | grep -Eq '^Protocols:.*[[:space:]]https([[:space:]]|$)' \
    && printf '%s\n' "$curl_caps" | grep -Eq '^Features:.*[[:space:]]SSL([[:space:]]|$)'
RUN case "$TARGETARCH" in \
      amd64) sum=8dc183758024ed7095cf610fedea0790233613c71353bc8be2715d82ba29b92c ;; \
      arm64) sum=ecf0099f9aa1efb56e7c74718342a493f7d44a840626a2877ca526e675040f4e ;; \
      *) echo "unsupported Headscale architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac \
    && curl -q -fsSL --cacert /etc/ssl/certs/ca-certificates.crt \
      https://github.com/juanfont/headscale/releases/download/v0.29.3/headscale_0.29.3_linux_${TARGETARCH} \
      -o /usr/local/bin/headscale \
    && echo "$sum  /usr/local/bin/headscale" | sha256sum -c - \
    && chmod +x /usr/local/bin/headscale

COPY --from=builder /out/juicemount-manager /usr/local/bin/juicemount-manager
COPY --from=builder /out/juicefs /usr/local/bin/juicefs
COPY --from=builder /out/juicefs.version /usr/local/share/juicemount/juicefs.version

RUN test "$(/usr/local/bin/juicefs --version)" = "$(cat /usr/local/share/juicemount/juicefs.version)"

RUN test "$(/usr/local/bin/juicemount-manager --build-info)" = "juicemount-manager ${JM_VERSION} (${JM_COMMIT})"

RUN mkdir -p /sources /data/headscale

ENV JM_LISTEN=0.0.0.0:8080 \
    JM_DEST_MOUNT=/jfs \
    JM_SOURCE_ROOTS=/sources \
    JM_VOL_NAME=zpool

EXPOSE 8080

# Manager liveness alone is not release readiness when Link is enabled. The
# prior check stayed green after the supervised Headscale child missed its
# startup deadline, leaving paired Macs with listening loopback proxies that
# could not forward Redis or object-store traffic. Keep Link optional, but
# require its complete control/route/data plane in opted-in deployments.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD printf 'header = "X-JuiceMount-Admin-Key: %s"\n' "$JM_ADMIN_KEY" \
          | curl --config - -fsS http://localhost:8080/api/sources >/dev/null \
      && { [ "$JM_NET_HEADSCALE" != "on" ] \
        || printf 'header = "X-JuiceMount-Admin-Key: %s"\n' "$JM_ADMIN_KEY" \
          | curl --config - -fsS http://localhost:8080/api/net/link \
          | grep -Eq '"data_plane_ready"[[:space:]]*:[[:space:]]*true'; } \
      || exit 1

# Default invocation: standalone mode. JM_META is REQUIRED at runtime
# (e.g. JM_META=redis://<server-ip>:30179/1). To switch to embedded
# mode, override with `command: ["--fuse-mount=/jfs"]` in compose AND
# pre-mount the JuiceFS volume at /jfs (cap_add SYS_ADMIN, /dev/fuse).
#
# EMBEDDED MODE also needs JM_OVERVIEW_META=redis://redis:6379/1 — in
# embedded mode --meta must stay empty (mutually exclusive with
# --fuse-mount), so the Overview tab, Trash retention (juicefs config
# --trash-days), and the GC/FSCK/compact Maintenance levers all read the
# volume through --overview-meta. Without it the Overview cards read
# "metaURL not configured", the Trash retention shows "unknown", and the
# metadata-side Maintenance buttons 501. Standalone mode leaves it empty
# (--meta already serves both).
# H-8B: --meta and --overview-meta reach argv (/proc/<pid>/cmdline), so they
# must be user@host only; the Manager reads the password from
# JM_META_PASSWORD. Refuse to start with a password inline.
ENTRYPOINT ["/bin/sh", "-c", "for u in \"${JM_META:-}\" \"${JM_OVERVIEW_META:-}\"; do case \"$u\" in *://*:*@*) echo 'juicemount-manager: JM_META/JM_OVERVIEW_META must not carry a password; set JM_META_PASSWORD' >&2; exit 2 ;; esac; done; \
    exec /usr/local/bin/juicemount-manager \
    --listen=\"$JM_LISTEN\" \
    --dest-mount=\"$JM_DEST_MOUNT\" \
    --source-roots=\"$JM_SOURCE_ROOTS\" \
    --vol-name=\"$JM_VOL_NAME\" \
    --meta=\"${JM_META:-}\" \
    --overview-meta=\"${JM_OVERVIEW_META:-}\" \
    \"$@\"", "--"]
