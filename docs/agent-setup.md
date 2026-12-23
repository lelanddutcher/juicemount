# Let an AI agent set up JuiceMount

You can hand JuiceMount's setup to a coding agent. This page tells you how, what the agent will and will not
do, and what stays in your hands.

The instructions the agent follows are in
[`skills/juicemount-setup/SKILL.md`](../skills/juicemount-setup/SKILL.md). It is a standard Agent Skill: one
Markdown file with a short YAML header. Any agent that can read a file and run shell commands can follow it.

Two terms used below:

- **Server**: the Docker Compose stack on your NAS or Linux host. It holds your files (object store), the
  metadata (Redis), and the Manager web UI.
- **Enrollment**: the step where a Mac asks the server for access and you approve it in the Manager.

## What the agent does

1. Asks you the setup questions once: NAS type and address, where data lives, LAN-only or remote access,
   existing media to import, Mac model and macOS version, whether macFUSE is installed.
2. Runs a dry run of the server installer, then the install, and checks the stack is healthy.
3. Installs macFUSE and the signed JuiceMount app on the Mac, after verifying the download's checksum and
   Apple notarization.
4. Walks the Mac through the eject helper check and enrollment.
5. Runs the verification checklist and reports what passed and what is still open.

## What stays with you

The skill tells the agent to stop and ask for these. Expect to do them yourself:

- **Approve each Mac** in the Manager, after checking the fingerprint matches the one on the Mac. The agent
  never approves a request and never uses your Manager key to do it.
- **Click the macOS prompts**: approve the macFUSE system extension, switch on JuiceMount in
  **System Settings → General → Login Items & Extensions**, and enter your admin password if macOS asks.
  If the first Start then fails with "Another JuiceMount copy or a stale Login Item registration", switch
  JuiceMount off and on again there and click Start. If that does not help, restart the Mac.
- **Say yes to `sudo`** and to anything that touches an existing JuiceMount install.
- **Keep the secrets.** The server writes every secret to `<data>/compose/.env`. The agent is told not to
  print or read it. Copy that file off the NAS with your backups.

## Honest limits you should know first

- **macFUSE is still required on the Mac.** The bundled JuiceFS engine mounts through macFUSE today. A direct
  engine that does not need macFUSE is in progress and is off by default.
- **macOS 26 or later, Apple Silicon.** Intel is untested.
- **Beta.** Full Finder, offline, two-Mac and remote acceptance is still open. See
  [Current limits](release-0.5.md#current-limits).
- **Server upgrades are on `main`, not in a release yet.** `juicemount-setup.sh --upgrade` refuses a Redis
  that still has the 0.5.0 ACL, refuses a downgrade, and rolls back config and images if the upgrade fails
  (not data). It must run from a checkout, and the newest published release is still 0.5.1, so there is
  nothing newer to upgrade to until the next release ships. A plain install or re-run never upgrades.
- **The installer uses the latest release's compose file.** A few hardening changes are on `main` and arrive
  with the next release. The skill lists which is which, so the agent does not promise a feature your server
  does not have.

## Give the skill to your agent

The skill is a folder named `juicemount-setup` containing `SKILL.md`. Clone this repository first:

```sh
git clone https://github.com/lelanddutcher/juicemount
```

### Claude Code

For every project on this computer:

```sh
mkdir -p ~/.claude/skills
cp -R juicemount/skills/juicemount-setup ~/.claude/skills/
```

For one project only, copy it to `<project>/.claude/skills/` instead. Start Claude Code and ask:

> Set up JuiceMount for me. Use the juicemount-setup skill.

### Codex

Put the folder in your Codex skills directory (the location can differ by version, so check Codex's skills
documentation):

```sh
mkdir -p ~/.codex/skills
cp -R juicemount/skills/juicemount-setup ~/.codex/skills/
```

If your Codex version has no skills directory, use the generic method below.

### Cursor, Antigravity and other agents

Not every tool loads `SKILL.md` folders by name. Use whichever your tool supports:

- If it has a skills or rules folder, copy `skills/juicemount-setup/SKILL.md` there.
- If not, open the repository in the tool and tell the agent to read the file. The prompt below works.

### Generic prompt (works anywhere)

Paste this into any coding agent that can run shell commands:

```text
Read skills/juicemount-setup/SKILL.md in this repository
(https://github.com/lelanddutcher/juicemount) and follow it to set up JuiceMount for me.
Ask me the preflight questions first, in one message. Follow its safety rules exactly:
do not print secrets, do not delete data, and ask before any sudo command.
```

If the agent has no access to your NAS, it will give you each server command to run and ask you to paste back
the output. That is the intended fallback.

## Check the result yourself

After the agent reports done, these take two minutes:

1. Open `http://<nas-address>:30190` and sign in. The Overview page loads.
2. In JuiceMount's menu bar popover, the Redis, MinIO, FUSE and NFS mount rows are green.
3. `/Volumes/<volume name>` (default `/Volumes/zpool`) is in Finder.
4. `/Applications/JuiceMount.app/Contents/MacOS/JuiceMount --eject-helper-status` prints one JSON line with
   `"state":"ready"` and exits 0.
5. You have a copy of `<data>/compose/.env` somewhere other than the NAS.

## Where the facts live

The skill is a map, not the source of truth. When a detail matters, the repository file wins:

| Topic | File |
|---|---|
| Server installer, every option, what it creates | [`server/INSTALL-TrueNAS.md`](../server/INSTALL-TrueNAS.md), [`server/scripts/juicemount-setup.sh`](../server/scripts/juicemount-setup.sh) |
| Metadata backups and restore | [`server/RESTORE.md`](../server/RESTORE.md) |
| Mac install, upgrade, current limits | [`release-0.5.md`](release-0.5.md) |
| Signing, notarization, eject helper commands | [`signing.md`](signing.md) |
| Developer setup, hooks, isolated Mac test harness | [`dev-setup.md`](dev-setup.md) |
| Letting an agent find files on the volume (`juicemount-mcp`) | [`agent-mcp.md`](agent-mcp.md) |

## Different job: an agent that works with your files

Setting up JuiceMount and using it are separate. Once the volume is mounted, [`agent-mcp.md`](agent-mcp.md)
explains how to give an agent a scoped, revocable way to search it with `juicemount-mcp`.

## Improving the skill

If a step is wrong or unclear, open an issue or a PR. Keep the skill short, keep every command verified against
the repository, and keep secrets out of examples.
