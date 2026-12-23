# The local control port

The background service answers HTTP on `127.0.0.1:11050` (Preferences →
Connection → advanced changes the address). The app, the Finder thumbnail
extension, the command-line tools and the test scripts use it. It is never
reachable from another computer.

**The control port asks for the user's token.** The token shows that the
caller runs as the user who runs JuiceMount.

## Where the token is

The service makes a new random token at each start and writes it to a file that
only the user can read:

| System | File |
|---|---|
| macOS | `~/Library/Application Support/JuiceMount/service/control-11050.token` |
| Linux (`jm5`) | `~/.config/JuiceMount/service/control-11050.token` |

The number is the port. A clean stop removes the file. The file is one HTTP
header line, so `curl` can read it and the token is on no command line:

```sh
curl -s -H "@$HOME/Library/Application Support/JuiceMount/service/control-11050.token" \
  http://127.0.0.1:11050/spool
```

Commands (POST) also need the header `X-JM-Control: 1`, as before. That header
alone no longer opens anything.

## Which routes need it

All of them, except these three:

| Route | Why it is open |
|---|---|
| `/health` | Monitoring asks whether the service is alive. Status, fields and `ok` are the same without the token; a reason such as `ping failed: <address>` then says only `ping failed`. |
| `/metrics` | Counters, timings and the link class. No names, paths, addresses or settings. |
| `/` | A fixed text. An unknown path answers 404. |

The full list with the reasons is the table in
`internal/controlport/routes.go`. A new route needs a row there: a test fails
without one, and until then the route needs the token.

`jm5`'s built-in Manager pages (`/manager/`) use the Manager's own sign-in key.
Without `--manager-admin-key` they need the token like every other route, so a
browser cannot open them.

## When a call is refused

The answer is 403 with the header `X-JM-Control-Refused: 1`, and nothing ran.
The service writes a line to its log, at most six in a minute, never with a
token. Common reasons:

- The call has no token. Older scripts must add it (below).
- The service restarted, and the program kept the old token. Read the file for
  each call. After a refusal, read it again and repeat the call once if the
  token changed.
- Another user of this Mac has the port. Two users who run JuiceMount at the
  same time need different addresses in Preferences.
- The service could not write the file. Its log says `control token not
  written`. The volume works; the controls stay closed.

## Helpers

Use these instead of reading the file yourself. All of them also work with an
older service, which writes no file and needs no token.

| Language | Helper |
|---|---|
| Shell | `scripts/control-curl`, with curl's arguments |
| Python | `test/perf/lib/control_port.py`, `urlopen(url, timeout)` |
| Go | `internal/controlport`, `Client(timeout)`; `juicemount`, `jmctl`, `jmstress` and `juicemount-watch` use it |
| Swift | `app/JuiceMount/Sources/ControlPortClient`, `URLSession.controlTask` |

Rules for a client of your own:

- Send the token only to `127.0.0.1` or `::1`, never to the name `localhost`,
  and only to the port in the file's name.
- Accept only a plain file that belongs to you and that others cannot read.
- Keep the token out of logs, URLs, command lines and caches on disk. (In Swift,
  `URLSession.shared` may write a request with its headers to disk; use an
  ephemeral session.)

## What it does not do

A program that runs as you and is not in a sandbox can read the file, as it can
read your other files. The token keeps out other users, sandboxed apps and web
pages.
