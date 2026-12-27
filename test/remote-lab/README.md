# Remote lab

The remote lab measures how the JuiceMount server and the JuiceFS client
behave over a slow, distant network link. It runs on one Linux machine with
Docker, or in GitHub Actions. It needs no second site and no phone, and it
changes nothing outside its own containers.

**Its limit:** it tests JuiceFS and the server. It does not test the Mac app,
its NFS server, or its local mirror (the database that lets the Finder list a
folder without asking the server). A number here is what JuiceFS alone costs
on that link. The Mac app may hide some of that cost, but it cannot make it
smaller.

## The parts

The lab is a set of containers on two private Docker networks. Nothing
publishes a port. Nothing changes a host interface or the host firewall.

| Part | Network | What it is |
|---|---|---|
| `redis` | nas | The metadata store: Redis 7.4 with the server's own `redis.conf` and ACL. It holds the folder tree. |
| `respproxy` | nas | The RESP proxy (the server's only door to Redis), built from this checkout. Its counters show how many Redis commands and round trips each operation costs. |
| `silo` | nas | The object store (SILO, a maintained MinIO fork; the same image and digest as `server/docker-compose.yml`). It holds the file bytes. |
| `iperf` | nas | An iperf3 server, used to check the link before measuring. |
| `wan` | nas and remote | The emulated internet. It is the only route between the two networks. It adds delay, jitter and loss with `tc netem` and caps the rate with `tc htb`, separately in each direction. |
| `client` | remote | The "remote Mac": the vendored JuiceFS (`third_party/juicefs`, built as CI builds it) mounted at `/jfs`, with a block cache (local copies of file chunks) in `/var/jfscache`. It mounts with the flags the Mac app uses on a slow link. |

The `wan` and `client` containers get `NET_ADMIN` for their own network
namespace only. The client also gets `/dev/fuse` and `SYS_ADMIN` so it can
mount. The lab generates throwaway passwords into `.state/lab.env`
(git-ignored, mode 600) and deletes them at teardown.

The first use of `tc` loads the kernel's `sch_netem` and `sch_htb` modules,
if they are not loaded already. That is the only effect on the host kernel.

## Profiles

`profiles.tsv` defines the links. RTT (round-trip time) is the time for a
packet to reach the server and come back. The wan adds half of it in each
direction. Loss applies in each direction, so a 1% profile loses about 2% of
pings (a ping crosses the link twice).

| Profile | RTT | Loss | Rate toward client / toward NAS |
|---|---|---|---|
| `lan` | none | none | no cap |
| `same-city` | 20 ms | none | 200 / 200 Mbit/s |
| `fast-remote` | 12 ms ± 10 ms jitter | 0.1% | 300 / 200 Mbit/s (a same-region remote on fiber over a direct tunnel; the server must send with BBR, `JMLAB_BBR=1`, or the loss caps one stream near 30 Mbit/s) |
| `abroad` | 200 ms | 1% | 30 / 30 Mbit/s |
| `abroad-noloss` | 200 ms | none | 30 / 30 Mbit/s (diagnostic: separates the cost of distance from the cost of loss) |
| `hotel` | 300 ms | 2% | 10 / 10 Mbit/s |
| `cellular` | 120 ms ± 60 ms jitter | none | 20 / 20 Mbit/s |
| `thin-near` | 20 ms | none | 16 / 8 Mbit/s (under the 3 MiB/s metered threshold: checks the metered class holds) |
| `down` | none | 100% | no cap (a link outage: every packet lost; `engine-life-lab.sh` check E6) |

Before it measures a profile, `measure.py` checks it. 60 pings must average
within about 10% of the RTT. A UDP iperf3 probe in each direction must arrive
at 80–105% of the rate cap. If either fails, the run stops and says why.

## Real Macs through the door

Two or more real Macs can use the lab's server at the same time. They need no
tunnel and no administrator rights. Set the lab up with the address of this host
that the Macs can reach:

```sh
JMLAB_DOOR=192.0.2.10 test/remote-lab/lab.sh up
test/remote-lab/lab.sh shape abroad          # the profile of the "far" way
test/remote-lab/lab.sh door near 192.0.2.21  # this Mac is beside the server
test/remote-lab/lab.sh door far  192.0.2.22  # this one is 200 ms away
test/remote-lab/lab.sh door cut  192.0.2.22  # and now it has no link
```

The Macs use `redis://admin@192.0.2.10:36379/1` and the object store address
`http://192.0.2.10:39000/jmlab` (in the app: the setting for another storage
address; `juicefs mount --bucket`). `near`, `far` and `cut` work while the Mac
works. A change between near and far ends its open connections, as a change of
the network does. A cut does not: the packets are lost, and after it the
connections go on.

Only a Mac that `lab.sh door` has named gets an answer. The ports are open on the
one address that you give, with the lab's throwaway passwords, until
`lab.sh down`. `JMLAB_DOOR_REDIS_PORT` and `JMLAB_DOOR_S3_PORT` change them.

Checked with a Mac on the same wired network: a new request to the object store
takes 2 ms near and 404 ms far with the `abroad` profile (one trip to connect, one
for the answer).

## Run it

You need Docker with Compose v2, Python 3, and a Linux kernel with FUSE.

```sh
cd test/remote-lab
./measure.py --profiles lan,abroad --fixture small   # about 10 minutes
./measure.py                                         # every profile, full fixture (about an hour)
```

`measure.py` starts the lab, writes the fixture on the `lan` profile, runs
each profile, prints the scoreboard and tears the lab down. Add `--keep` to
leave the lab running and `--no-up` to reuse a running lab.

To explore by hand:

```sh
./lab.sh up                 # build, start, format, mount (lan)
./lab.sh shape hotel        # switch the link
./lab.sh mount --cold       # remount with an empty block cache
./lab.sh exec ls -l /jfs/fixture/bigdir | head
./lab.sh proxy-counter      # Redis commands and round trips so far
./lab.sh down               # remove every container, network and volume
```

The fixture is deterministic (seeded). `small`: 300 small files in 6
folders, one folder of 400 entries, and two 64 and 96 MiB "videos" of random
bytes. `full`: 3000 small files in 20 folders, one folder of 1000 entries,
and 1 GiB, 512 MiB and 256 MiB videos.

## What it measures

Each profile runs twice. **Cold:** the client remounts with an empty block
cache. **Warm:** the client remounts and keeps the block cache from the cold
pass. A remount empties the metadata caches both times, as after an app
restart.

| Column | Operation |
|---|---|
| Mount | `juicefs mount` until the mount answers. |
| List 1 folder | Read the 400- or 1000-entry folder, with every file's attributes (what a Finder list view needs). |
| Walk tree | Visit every folder and stat every small file. |
| Stat, Open | First `stat()`, then first `open()`, of sample files across the tree (median). |
| TTFB | Time to first byte: open a large file and read its first 64 KiB. |
| Seq read | Read that file from the start for a time budget (default 60 s) and report the rate. If the budget ends first, the cell shows how much it read. |
| Scrub read | Up to 50 reads of 1–4 MiB at random offsets in another large file, like dragging a playhead. It stops at its time budget. It shows the median and the 90th percentile per read. |
| Write files | Write and close N new 64 KiB files. Without `--writeback`, `close()` returns only after the data and its metadata reached the server. |
| Round trips | From the RESP proxy: reply batches it sent back to the client during the mount and the list probe, per file during the stat/open/read probe, and per file written. Pipelined commands share one batch, so a batch is close to one round trip. |

One time budget can be exceeded by a single read that is already in flight.
JuiceFS fetches whole 4 MiB blocks, and the run waits for that block.

Each run writes `results/<run id>/`:

- `<profile>.json`: everything, including the link check (up to three tries; the
  refused ones are in `refused_before`) and, for every
  probe, the change in the JuiceFS client's own counters (`/jfs/.stats`:
  metadata operations, FUSE operations, block cache hits and misses).
- `run.json`: the commit, the JuiceFS version, the fixture, and an error if
  the lab broke.
- `scoreboard.md`: the tables.

## How to read the scoreboard

- Divide a time by the profile's RTT. The result is the number of round
  trips the operation waits for one after the other. A number that grows
  with the folder size or the file count means an operation pays one round
  trip per item. That is the cost a remote user feels.
- Compare `abroad` with `abroad-noloss`. Random loss slows one TCP stream far
  more than distance does. A loss-based TCP stream at 200 ms and 1% loss
  carries about 1 Mbit/s, whatever the link rate. Real links often lose
  packets in bursts and less often, so `abroad` is a pessimistic case for
  bulk reads. It is still a fair case for round-trip counts.
- Compare cold with warm. Warm reads come from the local block cache. Warm
  listing and opening still cross the link, because the metadata caches are
  empty after a remount.
- The CI job (`.github/workflows/remote-lab.yml`) runs `lan` and `abroad` on
  the small fixture with short budgets. It fails only when the lab breaks.
  It never fails on a number. The scoreboard is in the job summary and the
  JSON is the `remote-lab-results` artifact.

## Change the client flags

`lab.sh` mounts with the flags the Mac app passes to JuiceFS on a slow link
(`health/fuse.go`, `internal/netprofile`). They are copied, not shared: if
the app's flags change, update `MOUNT_FLAGS` in `lab.sh`. To try other flags
without editing, set `JMLAB_MOUNT_OPTS`, for example
`JMLAB_MOUNT_OPTS="--prefetch 3" ./measure.py --profiles abroad`.

To measure an encrypted volume (`aes256gcm-rsa`), set `JMLAB_ENCRYPT=1`
when the lab is set up (`./lab.sh up` or `./measure.py`). The lab then
formats the volume with a throwaway RSA key in `.state/encrypt.pem`, which
`./lab.sh down` deletes with the rest of `.state`.

To format the volume with another block size, set `JMLAB_BLOCK_SIZE` in KiB
(for example `JMLAB_BLOCK_SIZE=1024`). The default is JuiceFS's 4096.

## Link switch under a running mount

`experiments/link-switch-lab.sh` changes the link under a running mount and
measures first byte and a 20 × 1 MiB scrub on a cold clip: before the switch
(the mount-time settings), after the settings the app's link follower sends
(`lib/linkprobe.py`, the JMLinkPolicy message of bundled juicefs patch 0027),
and on a fresh mount on the new link. `down` mounts on `lan` and moves to
`abroad`; `up` does the reverse and also reads sequentially.

```sh
JMLAB_BBR=1 ./lab.sh up
experiments/link-switch-lab.sh fixture
experiments/link-switch-lab.sh down 1
experiments/link-switch-lab.sh up 1
./lab.sh down
```

## Link class (`experiments/link-class-lab.sh`)

`experiments/link-class-lab.sh` measures how the app classifies the lab
link. `linkclassprobe` runs the app's own code in the client: the backend
route lookup and its tunnel ceiling, the mount's link sample, the
reachability monitor with its RTT observer, and the NFS layer's read-ahead
with timed 1 MiB reads (two in flight) feeding the bandwidth estimate. It
prints the class, read class, high-latency flag, RTT and bandwidth
estimates and the juicefs live timeouts every second: 20 s idle, then a
sequential read of a cold 1 GiB clip for 25 s.

`tunnel up` routes the client to the NAS through a userspace WireGuard
interface named `tailscale0` (MTU 1280), so the app's tunnel rule fires as
it does for Tailscale on a Mac. Its UDP packets cross the wan and get the
profile. `tunnel down` restores the direct route.

```sh
JMLAB_BBR=1 ./lab.sh up
experiments/link-class-lab.sh build            # or: build before (another build)
experiments/link-class-lab.sh fixture
experiments/link-class-lab.sh tunnel up
experiments/link-class-lab.sh run fast-remote
LCP_BIN=before experiments/link-class-lab.sh run fast-remote fast-remote-before
```

## Network changes under a running session (`experiments/roam-lab.sh`)

`experiments/roam-lab.sh` changes the network under a running session and
times how long each part takes to work again. The session is jm5 (the NFS
server with the write spool, its drainer and the project-lease client) over
the client's JuiceFS mount, as `drain-lab.sh` runs it. `drainprobe roam`
drives it over loopback NFS while the network changes:

- a sequential read of a cold 1 GiB file (an error reopens the file and
  resumes at the same offset; `NFS3ERR_JUKEBOX`, the server's "try later",
  is retried as a Mac does);
- one new file per second (every tenth is 8 MiB), retried until it succeeds,
  each one recorded with its SHA-256;
- a folder lookup and listing over NFS, and a stat of an absent name straight
  on the JuiceFS mount (it asks Redis);
- the app's reachability monitor (`health.Reachability`) on the metadata
  address, with the app's failure threshold.

The script also polls the proxy's lease records (`JM.LEASE STATUS`) from
the server side, so a missed lease renewal or a new lease epoch shows.

| Case | What changes |
|---|---|
| `ipchange` | The client gets a new address (Docker network disconnect and connect): every open TCP connection is left with an address that no longer exists. |
| `drop5`, `drop30`, `drop180` | The link goes down (the interface is removed) for 5 s, 30 s or 3 minutes, then returns with the same address. |
| `blackhole30` | The link stays up but carries nothing for 30 s (the wan drops every packet). |
| `path` | The route moves to a second router (`alt`, `compose.roam.yml`) for 60 s, then back. The server sees the client from a new address, as when a Mac moves from the LAN to a relay. |

After the event the probe runs 120 s more (240 s after `drop180`). The script
then waits for the spool to drain and checks every acknowledged file on the
JuiceFS mount: the same bytes, once each, nothing extra.

`held-<case>` (for example `held-drop60`) runs a case without the session:
`lib/heldread.py` keeps ONE descriptor of a cold file open on the JuiceFS
mount and reads it at 2 MiB/s, retrying the same offset every 0.5 s after an
error and never reopening. That is what the Mac app sees through macFUSE,
which gives every open of a file one shared FUSE handle. It shows whether
JuiceFS keeps a read error on the open file after the network returns
(bundled JuiceFS patch 0030); `lib/heldsum.py` prints the seconds from the
network's return to the first good read. In the session cases the app's
offline gate refuses reads within about 1 s of the cut, before they reach
JuiceFS, which is why they do not show it. Every run also keeps the
`read file N:` errors and patch 0030's retries from the JuiceFS log
(`<run>.jfs-read-errors.log`).

```sh
JMLAB_ROAM=1 JMLAB_BBR=1 ./lab.sh up
./drain-lab.sh build
experiments/roam-lab.sh fixture          # 16 x 1 GiB cold files, about 8 minutes
experiments/roam-lab.sh all              # every case, about 30 minutes
experiments/roam-lab.sh summary results/roam-<time>
./lab.sh down
```

`lib/roamsum.py` prints one row per run: for each worker, the seconds from
the network's return until it worked steadily again (no 10 s without a
success afterwards), the longest stall and the error count; when the
reachability monitor went down and up; the longest lease-renewal gap the
proxy saw and the lease epochs; what was left in the spool; and the file
check.

**Its limits:** jm5 is the Linux CLI server, not the Mac app. The app's
reachability monitor runs inside the probe, not in the server, so the lab
shows when the app would go offline and back, but not the offline gates
themselves (ENXIO, the offline banner). The macOS NFS client, the macOS TCP
stack, the FUSE watchdog of the volume owner, Link and sleep/wake need a Mac.

## Server BBR

`./measure.py --bbr` (or `JMLAB_BBR=1 ./lab.sh up`) sets the lab up with
`compose.bbr.yml`, the lab copy of the server's opt-in overlay
`server/docker-compose.tcp-bbr.yml`: the object store and the RESP proxy
send with BBR, set by Docker in their own network namespaces. The client
keeps the host's default. `./lab.sh cc` prints what each one uses, and
`run.json` records it. The host kernel needs BBR (`modinfo tcp_bbr`).

## macOS VM

`mac-lab.sh` puts a macOS virtual machine (VM) behind the same emulated WAN,
so the real Mac app can be measured on every profile. The Mac that hosts the
VM keeps its own network as it is.

```
macOS VM --WireGuard over UDP--> gateway --> wan (tc) --> nas network
                                 (remote network, next to the Linux client)
```

- `gateway` (`compose.mac.yml`, `lib/gateway.sh`) is a WireGuard endpoint
  on the remote network. WireGuard runs in userspace (`wireguard-go` on
  `/dev/net/tun`), so the host kernel loads no WireGuard module.
- The VM routes only the nas subnet into the tunnel. Every packet between
  the VM and the server stack crosses the wan container, in both
  directions, on every port: the RESP proxy, the object store and any
  service added to the nas network later.
- The gateway masquerades the tunnel as its own remote address, so the wan
  treats it like the Linux client.
- The one change visible on the host is a published UDP port (default
  51820). `mac-lab.sh profile NAME` switches the profile with no restart.
- It uses its own Docker project (`jmmac`), its own state directory
  (`.state-mac`) and its own subnets (`10.231.110.0/24`, `.120`, `.130`), so it
  can run next to a `measure.py` lab.

The VM host must give SSH access with one key. Its SSH command accepts
`start` (start the VM and print its IP address on the last line), `stop`
and `status`. It also allows a jump (`ssh -W`) to the VM's SSH port. The VM
user needs sudo without a password and Homebrew; `up` installs
`wireguard-tools` and `iperf3` with it. Set these variables. There are no
defaults:

```sh
export JMLAB_MAC_HOST=user@vm-host          # the VM host's SSH destination
export JMLAB_MAC_KEY=~/.ssh/lab_key         # key for the VM host and the VM
export JMLAB_MAC_USER=admin                 # user in the VM
export JMLAB_MAC_ENDPOINT=192.0.2.10        # this Docker host, as the VM reaches it

./mac-lab.sh up               # VM on, lab up (add JMLAB_BBR=1 for server BBR), tunnel in
./mac-lab.sh profile abroad   # switch the link
./mac-lab.sh smoke lan abroad # link smoke test, results in results/mac-<time>/
./mac-lab.sh guest ping -c 3 10.231.110.30
./mac-lab.sh down             # tunnel out, lab removed, VM stopped (JMLAB_MAC_KEEP_VM=1 keeps it)
```

### A Mac on the network instead of a VM

With `JMLAB_MAC_DIRECT=1`, `mac-lab.sh` drives a physical Mac that it can
reach directly over SSH. Nothing is started or stopped, and nothing is
installed: `wireguard-tools` must already be on the Mac. `JMLAB_MAC_HOST` is
then the Mac's address only, and the user is `JMLAB_MAC_USER`. The tunnel
config lives in `~/.jmlab-wireguard` of that user, not in Homebrew's `etc`,
and `down` removes it. As with the VM, only the nas subnet goes into the
tunnel; the Mac's default route and DNS stay as they are.

```sh
export JMLAB_MAC_DIRECT=1
export JMLAB_MAC_HOST=192.0.2.20             # the Mac itself
export JMLAB_MAC_KEY=~/.ssh/lab_key
export JMLAB_MAC_USER=labuser                # needs sudo without a password
export JMLAB_MAC_ENDPOINT=192.0.2.10         # this Docker host, as the Mac reaches it
./mac-lab.sh up
```

The smoke test runs in the VM. For each profile it measures:

- the RTT, with 20 pings;
- a TCP connection to the RESP proxy and one `PING`; the reply is an auth
  error because no password is sent;
- `GET /minio/health/live` on the object store;
- the link rate in each direction with iperf3: UDP at the profile's cap, or
  TCP on `lan`;
- one 100 MB download and one 20 MB upload with curl, each on one TCP
  stream (`JMLAB_MAC_SMOKE_MB`, `JMLAB_MAC_SMOKE_MAX`).

The iperf3 column checks the path. The curl columns show what one stream
gets. On `abroad`, the 1% random loss holds one stream far below the cap
(see "How to read the scoreboard").

**Its limits:**

- The tunnel adds about 0.7 ms RTT on `lan`.
- The macOS TCP stack sends the VM's uploads, as on a real Mac. macOS has no
  BBR.
- There is no Manager in the lab yet. The tunnel already routes the whole
  nas subnet, so a Manager container added there is reachable.
- Before the app can mount in the VM, someone at the VM's screen must allow
  the macFUSE system extension.

## A real server behind the WAN

`JMLAB_REALNAS=1` adds `compose.realnas.yml`: a container `realnas` on the
nas network at `JMLAB_REALNAS_IP` (default `10.231.10.50`; `10.231.110.50`
under `mac-lab.sh`). It forwards a fixed list of TCP ports
(`JMLAB_REALNAS_PORTS`, default `30179 30279 30151 30190`) to the same ports
on `JMLAB_REALNAS_HOST`, a real JuiceMount server on your network
(`lib/realnas.sh`). It drops anything else.

```text
client or Mac --> wan (tc) --> realnas (DNAT + masquerade) --> host --> real server
```

- A client pointed at the alias reaches the real server only through the
  wan, so it gets the current profile in both directions. TCP stays end to
  end: the server's own senders (BBR or not) see the emulated path.
- A Mac on the WireGuard gateway already routes the nas subnet, so it
  reaches the alias with no new route. Its own route to the real server is
  not changed.
- `realnas` turns segmentation offloads off, so the wan shapes and drops
  1500-byte packets, not the large segments the host merged on receive.
- The server address has no default and is kept in the git-ignored state
  directory. Do not commit it.

```sh
export JMLAB_REALNAS=1 JMLAB_REALNAS_HOST=192.0.2.30   # the real server
./lab.sh up                                             # the lab volume, as before
export JMLAB_REALNAS_BUCKET=<bucket> JMLAB_REALNAS_META_PASSWORD=<proxy password>
./lab.sh realnas-mount --cold --ro    # the real volume at /jfs, through the wan
./lab.sh shape abroad
```

`realnas-mount` logs in as `JMLAB_REALNAS_META_URL` (default
`redis://admin@<alias>:30279/1`) with the password from the environment
(never argv), and reads objects from `http://<alias>:30151/<bucket>`, with
the object key stored in the volume's settings. Use a test volume and a
test principal, never the production volume's admin password: `--ro` keeps
the mount read-only, but the principal is not.

## The write path (`drain-lab.sh`)

`measure.py` measures JuiceFS alone. `drain-lab.sh` adds the JuiceMount NFS
layer: it runs `cmd/jm5` with the write spool inside the client container,
over its `/jfs` mount, and drives it over loopback NFSv3 with `drainprobe`.
It times folder creation (MKDIR), and the time until 200 small files and one
large file reach the server.

```sh
./drain-lab.sh build                 # jm5 and drainprobe into $STATE/bin
./drain-lab.sh run abroad            # one run; results/drain-<time>/
DRAIN_SMALL=0 DRAIN_BIG_MB=500 DRAIN_CAP=300 ./drain-lab.sh run abroad big
DRAIN_READ_S=300 ./drain-lab.sh run abroad-noloss after-reads
```

The script header lists every variable. Limits:

- jm5 runs with `--no-fuse --no-mount` and forces the link class (`slow`,
  or `fast` on `lan`). The lab's JuiceFS mount has no `--fast-statfs`, so
  each `statfs` costs two round trips. The app's mount answers it locally.
  The drainer's mount check uses `statfs`, so in the lab it sometimes
  parks the drainer for a few seconds.
- The Redis MONITOR trace slows Redis a little. Compare runs that both have
  it, or both do not.

## Pinning (`experiments/pin-lab.sh`)

`experiments/pin-lab.sh before|after|cap` measures "pin before travel" with
the bundled JuiceFS's pin message (patch 0026). `lib/pinprobe.py` runs in the
client and speaks that message as the app's pin workers do. It also reads
files the old way (four workers, 128 KiB direct reads), plays and scrubs
files, and prints the client's object-store GETs.

Set the lab up with a 3 GiB block cache, so that other reads evict:

```sh
export JMLAB_MOUNT_OPTS="--cache-size 3072"
./lab.sh up
docker cp lib/pinprobe.py <project>-client-1:/usr/local/bin/pinprobe.py
./lab.sh exec sh -c 'mkdir -p /jfs/pack/proj /jfs/media
  for i in 1 2 3 4; do head -c 536870912 /dev/urandom > /jfs/pack/clip$i.mov; done
  for i in $(seq -w 1 40); do head -c 16384 /dev/urandom > /jfs/pack/proj/p$i.drp; done
  for i in 1 2; do head -c 1610612736 /dev/urandom > /jfs/media/fill-$i.mov; done; sync'
experiments/pin-lab.sh after > after.jsonl
```

- `before`: the old pin, then 1.5 GiB of unpinned reads, then the project
  abroad (scrub 20 random 1 MiB reads per clip, play one clip).
- `after`: the new pin, the same pressure and abroad reads, then a remount
  (the app's relaunch: the guard pins again), and 1.5 GiB more reads.
- `cap`: with the project pinned, a 3 GiB pin must fail with ENOSPC.
- `offline`: the travel case. Pin, cut the link (iptables in the client),
  kill JuiceFS, fill the cache disk (a 4 GiB tmpfs) below its free-space
  floor, start JuiceFS again, cut the link again, and check the pins with no
  server while more disk pressure evicts. It checks the pin list (CHECK), not
  reads: JuiceFS needs the server to mount and to open a file, and the app
  does not mount JuiceFS when the server is unreachable at launch. So this
  proves the pins survive a restart. Opening pinned files with no connection
  at all goes through the app's offline reader; that needs the macOS laptop
  lab (it passed there).

On Linux the old pin did not lose blocks (patch 0021's spans assemble whole
blocks for a sequential reader); the failure it fixes was seen on macOS.
Eviction of the old pin and the abroad cost do show here.

## Opening a clip (`experiments/first-open-lab.sh`)

`experiments/first-open-lab.sh` measures and traces the cold open of a clip
through the NFS layer: `drainprobe firstbyte` (in the client) sends LOOKUP,
then READs the first 128 KiB (first byte) and the rest of the first MiB, for
each clip in turn. jm5 serves NFS over the client's `/jfs` with the direct
SSD cache reader on (`JM_CACHE_DIR` and `--external-juicefs-is-bundled`), so
the path proof and the mapping lookup that the app makes before a cold read
happen here too. Each session starts cold: an empty block cache, a fresh
juicefs mount and a fresh jm5. The first clip pays the cold folder lookups;
the later clips show the cost per file.

```sh
JMLAB_BBR=1 ./lab.sh up
experiments/first-open-lab.sh build            # jm5, drainprobe and juicefs into .state/bin
experiments/first-open-lab.sh fixture 8 32     # 8 clips of 32 MiB
experiments/first-open-lab.sh run abroad s1
```

`build` makes the client's juicefs from this checkout (the lab image's
build stage), and `run` mounts `/jfs` with it, so `DRAIN_BIN=<folder>` gives
a before/after pair from two checkouts on one lab. A run keeps, in
`results/first-open-<time>/`, the probe output, the jm5 log (its "slow cached
read" lines split each read into proof, mapping, FUSE open and FUSE read), a
Redis MONITOR trace, the object store's request trace (`mc admin trace`) and
the JuiceFS access log. All containers share the host clock, so the traces
line up. `FO_TRACE=0` skips them.

The lab cannot show what macOS adds: macFUSE (one read at a time per file,
its own lookups before an open) and the macOS NFS client.

## A teammate's edit (`experiments/peer-edit-lab.sh`)

`experiments/peer-edit-lab.sh` times how long a peer's edit takes to become
visible through the NFS layer. The peer is a second, separate juicefs client
of the same volume, mounted at `/jfs-peer` in the client container (its own
session, open-file cache and block cache). `peerprobe` (in the client) reads
through jm5's NFS server, as the Mac does, and writes as the peer through
`/jfs-peer`. Every delay is measured from the peer's `close()`.

| Case | What it checks |
|---|---|
| `held` | jm5 has read the file (its FUSE descriptor is pooled); the peer writes 16 B at 0 and 32 MiB. READ until both show the peer's bytes; GETATTR until the mtime moves. |
| `fresh` | the same edit on a file jm5 never read: only its mtime can be stale. |
| `append`, `append-held` | the peer appends 1 MiB to an 8 MiB file (not read / held open). GETATTR until the size grows, READ until the new bytes arrive. |
| `steady` | 200 reads of a held file with no edit: the cost per read. |

```sh
JMLAB_BBR=1 ./lab.sh up
DRAIN_BIN=bin-after experiments/peer-edit-lab.sh build
PE_TRIALS=3 DRAIN_BIN=bin-after experiments/peer-edit-lab.sh run abroad after
```

Around each case the script saves the reader juicefs's own counters
(`/jfs/.stats`: metadata operations and object GETs; the peer has its own),
and `lib/peersum.py` prints the delays and those counts per case.
`PE_TIMEOUT` ends a poll (default 30 s); `PE_JM5_ENV` adds environment to jm5,
for example `JM_METADATA_ATTR_PUSH=0` for the rollback; `PE_CASES` picks the
cases. The probe retries `NFS3ERR_JUKEBOX` as a Mac does.

jm5 logs in to the proxy as a kind-mac principal (`jmlab-mac`, added to the
running proxy with a throwaway password kept in the git-ignored state folder),
as an enrolled Mac does, so its subscriptions and attr reads pass the proxy's
guard. The lab client's own mount and the peer stay admin.
`PE_NOTIFY_FLAGS=Kghx` runs a session with the server's notify flags without
string events: jm5's `CONFIG SET` to add `$` is refused for a Mac
(`ADMIN_ONLY` in the proxy's `/stats`), jm5 logs `metadata attr push: off`,
and the flags are set back to `KEA` afterwards. Each session writes
`<label>.attrpush.txt` with jm5's attr-push lines.

The lab shows the server side. A Mac adds its NFS client's attribute cache:
it re-reads a file's attributes at each open, but for a file it keeps open it
trusts them for up to `acregmax` (3 s by default since the 2026-11-14 peer-edit fix; `JM_NFS_ACREG` sets it).

## The Mac's own saves (`experiments/own-save-lab.sh`)

`experiments/own-save-lab.sh run PROFILE LABEL` checks that the app's own
saves keep the volume working on a far link (laptop bug B1, 2026-11-14). It
starts jm5 with the write spool on, logged in as a kind-mac principal, and
`peerprobe ownsave` saves through jm5's NFS server as the Mac does: a
temp-file save renamed over the file (Premiere, Resolve), two in-place
64 KiB saves, a chmod and a rename, three times, while a 256 KiB file is
saved every second in another folder. After every operation it sends a
GETATTR of the volume root. The last line of `LABEL.jsonl` sums it up:
`volume_eio` (the root ever failed), `root_ok_at_end`, `op_eio` (operations
that failed with an I/O error) and `jukebox` (retries).

```sh
experiments/own-save-lab.sh build
experiments/own-save-lab.sh run abroad ab1
```

## The engine helper's life (`experiments/engine-life-lab.sh`)

The engine helper is the bundled juicefs started as `juicefs jm-engine`: the
engine with no mount, which the app reaches over a private Unix socket
(juicefs patch 0037; switch `JM_ENGINE=shadow`). This lab checks its life
cycle beside the client's unchanged FUSE mount, with the app's own
supervisor (`internal/enginehost`) and the design's timings:

| Check | What | Pass |
|---|---|---|
| E1 | start to ready (first good hello) | ≤ 2 s lan, ≤ 5 s abroad |
| E2 | `kill -9` of the helper to ready again; `/jfs` and jm5's NFS server stay up | ≤ 3 s lan, ≤ 6 s abroad |
| E3 | the app quits, or is killed with `kill -9`: the helper is gone | ≤ 5 s |
| E4 | `ping` round trip, p99 (10 000 pings) | ≤ 2 ms |
| E5 | wrong token, no token, other protocol major, another process of the same user, another user, wrong juicefs version | refused every time |
| E6 | helper frozen with `SIGSTOP`: replaced; link down 60 s then up: no restart | ≤ 10 s; 0 restarts |

`enginelife` (in `enginelife/`) drives E1–E6 as the app would; `app` runs the
same checks through jm5 and also checks that jm5 without `JM_ENGINE` starts
no helper. The `down` profile drops every packet.

```sh
experiments/engine-life-lab.sh build
experiments/engine-life-lab.sh all        # or: probe lan L, probe abroad L, link L, app lan L
```

## Addresses

The lab uses `10.231.10.0/24` (nas) and `10.231.20.0/24` (remote). If those
collide with a network you already have, set `JMLAB_NAS_SUBNET`,
`JMLAB_REMOTE_SUBNET` and the fixed addresses in `compose.yml` (the
`JMLAB_*_IP` variables). To run two labs at once, also give each a different
`JMLAB_PROJECT`.
