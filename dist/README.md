# `dist/` — end-user installer

One-shot installer for Universal Drive on Linux. A thin bash wrapper around the fat
shadow JAR produced by `./gradlew :app:cli:shadowJar`.

## What it does

`install.sh` drops the built fat JAR and `launcher/jvm-flags.txt` into `~/.local/lib/unidrive/`, generates
a wrapper script at `~/.local/bin/unidrive`, copies the three systemd user units (see below),
and runs `systemctl --user daemon-reload`. It does **not** enable or start
the service — that step is yours. After the copy it runs one throwaway `sync --dry-run` of a localfs profile in a
temporary config folder to build the JVM's startup cache (never your config); a failure there only prints a warning.

An upgrade is safe over a running install: active `universal-drive*.service` and `unidrive*.service` units are
stopped before the jar is replaced and started again afterwards (a shipped unit found under its old name comes back
under its new one, see [Old unit names](#old-unit-names)), and the jar is unlinked and copied to a fresh file rather than
overwritten in place. A daemon or mount started by hand keeps running the previous jar; the installer lists
it so you can restart it. It also warns when no Java 25+ runtime is found.

The co-daemon (`unidrive-mount`) that `unidrive mount` and `universal-drive-mount@.service` start is looked up at
the first executable of `~/.local/lib/unidrive/unidrive-mount` (the co-daemon's own release tarball, a
manual `cargo build` copy; this installer does not fetch it, it belongs to gkrost/unidrive-mount-linux) and `/usr/lib/unidrive/unidrive-mount` (deb/rpm/AUR packages), or taken verbatim
from `UNIDRIVE_MOUNT_BIN` (no fallback; a missing file is refused with exit 78 naming the path).

## Prerequisites

- Java 25+ runtime (JRE is enough; JDK 25 only required to build)
  (Debian/Ubuntu: `sudo apt install openjdk-25-jre-headless`). The launcher uses `java` on
  `$PATH` when it is 25+, else the newest 25+ JDK under `/usr/lib/jvm`, else `java` on `$PATH`;
  `UNIDRIVE_JAVA=/path/to/bin/java` overrides the choice; Java below 25 is refused. Every command warns while a running daemon still uses a Java runtime that a package
  upgrade has since replaced (restart it with `unidrive -p <profile> daemon stop`).
- `~/.local/bin` on your `$PATH`.
- For Internxt profiles: `libsecret-tools` (`sudo apt install libsecret-tools` on Debian/Ubuntu) and an unlocked Secret Service collection available to the user's systemd session. Internxt authentication and sync fail closed when it is missing or locked; credentials are not written in plaintext.
- For the systemd unit: a systemd-user instance (standard on Ubuntu, Fedora,
  Arch, Debian; absent on minimal containers).

## Usage — local build

```bash
cd core && ./gradlew :app:cli:shadowJar -q && cd ..
bash dist/install.sh
systemctl --user enable --now universal-drive.service
journalctl --user -u universal-drive.service -f
```

The unit runs `unidrive autostart`, which starts `sync --watch` for a mirror profile or
`daemon run` for a mount profile. It resolves the default profile each time the service starts.
If a long-running `sync --watch` or daemon already serves that profile (for example the default profile is enabled
both as `universal-drive.service` and as `universal-drive@<profile>.service`), `autostart` prints one line naming the
holder and exits 0, so the second unit stays inactive instead of restart-looping. A one-shot command that holds the
profile for a while (`sync` without `--watch`, `get`, `auth`, ...) serves nothing once it ends: `autostart` then
fails as before and the unit retries. A stale lock or a dead holder is taken over as before.
These units are the Linux autostart. On Windows the tray client owns autostart
and the engine installs no logon entry.

## Per-profile units

Three user units are installed (none is enabled for you):

| Unit | Runs |
|---|---|
| `universal-drive.service` | `unidrive autostart` for the default profile |
| `universal-drive@<profile>.service` | `unidrive -p <profile> autostart` |
| `universal-drive-mount@<profile>.service` | `unidrive -p <profile> mount $UNIDRIVE_MOUNTPOINT` |

```bash
systemctl --user enable --now universal-drive@work.service
systemctl --user enable --now universal-drive-mount@work.service
```

The mount unit starts after `universal-drive@<profile>.service` and mounts at `~/unidrive/<profile>`. To mount
elsewhere, put the path in `~/.config/unidrive/mount-<profile>.env`:

```
UNIDRIVE_MOUNTPOINT=/home/me/Drive
```

Before each start it clears only a dead FUSE endpoint (one whose directory no longer answers, as a crashed
mount leaves behind), so a crashed mount does not block the next start while a live mount you started by
hand at the same directory survives. After each stop it unmounts the mount point without that check — the
endpoint is the unit's own then. Do not point two mounts at the same directory. The JVM exits 143 on a stop
and 78 for a permanent refusal (a wrong-mode or modeless profile, no `unidrive-mount` binary installed, or the
daemon the mount started refusing with 78 — then the co-daemon is not started);
the units count both as a clean stop instead of restarting. `fusermount3` is expected at
`/usr/bin/fusermount3` (FUSE 3); FUSE 2 systems that ship only `fusermount` are not supported and need the
unit edited.

For a systemd sync unit whose credential vault needs a passphrase, create the user credential store
and save an encrypted credential there:

```bash
mkdir -p ~/.config/credstore.encrypted
systemd-ask-password 'Vault passphrase:' | \
  systemd-creds --user encrypt --name=unidrive-vault-pass - ~/.config/credstore.encrypted/unidrive-vault-pass
```

`systemd-ask-password` prompts without echoing the passphrase. The unit exposes it only through its credential directory.
Interactive CLI use still prompts for the passphrase. `UNIDRIVE_VAULT_PASS` remains available for
other non-interactive launchers, as the weakest option: any process of the same user can read it from the
environment (ranked list in the root README, "Unattended vault unlock"). If no passphrase is available in headless mode, Universal Drive exits with
status 78 so the shipped units stop cleanly instead of retrying provider authentication.

The sync units run with `NoNewPrivileges`, a seccomp-based restriction set, and the address families the
daemon needs (Unix sockets, IPv4/IPv6, netlink). They deliberately leave the filesystem unrestricted: the
sync root, hydration cache and mount point can be anywhere under your home or elsewhere. The mount unit
carries no sandboxing at all, because mounting goes through the setuid `fusermount3`, which
`NoNewPrivileges` blocks.

## Old unit names

The units were called `unidrive.service`, `unidrive@.service` and `unidrive-mount@.service` before the product
rename. Those names stay aliases of the new ones until the **second engine release after the rename**, which removes
them; switch scripts and habits to the new names before then. `install.sh` sets them up as symlinks in
`~/.local/share/systemd/user/` that point at the units in `~/.config/systemd/user/`, so for systemd an old name is
the same unit as the new one, never a second unit:

- `systemctl --user start|stop|restart|status unidrive@work.service` act on `universal-drive@work.service`.
- `systemctl --user enable unidrive@work.service` enables `universal-drive@work.service` (the link gets the new
  name), and `disable` works by either name.
- Unit files that refer to an old name (`After=unidrive.service` in a unit of your own) keep working.
- A drop-in under an old name (`~/.config/systemd/user/unidrive@.service.d/`) still applies while the aliases
  exist. `install.sh` moves each such directory of a shipped unit (`unidrive.service.d/`, `unidrive@.service.d/`,
  `unidrive@work.service.d/`, `unidrive-mount@.service.d/` and so on) to the new name (`universal-drive@.service.d/`)
  when that directory does not exist yet, and prints what it moved. When both exist it moves nothing, prints a note
  and leaves the old one: merge the two by hand before the aliases go. A drop-in of a unit of your own is never moved.
- The journal records the new name: `journalctl --user -u universal-drive@work.service`. Entries written before
  the upgrade are under the old name.

An upgrade from an install with the old names needs nothing from you. `install.sh` installs the units under the
new names, deletes the old unit files from `~/.config/systemd/user/` (an old file left there would run as a second
unit beside the new one), links the old names to the new units, and moves every enablement link of a shipped unit
(`default.target.wants/unidrive@work.service`) to its new name, so what started at login before still does, once.
Units of your own are left alone, even when their names start with `unidrive`. Units that were running are stopped
before the copy and started again under their new names. `uninstall.sh` stops, disables and removes only the shipped
units, under the old and the new names (`unidrive.service`, `unidrive@*.service`, `unidrive-mount@*.service` and the
three `universal-drive` forms), never a unit that only starts with `unidrive`.

## Usage — released artefact

```bash
UNIDRIVE_RELEASE_KEY_FINGERPRINT=<fingerprint from SECURITY.md, no spaces> \
  bash dist/install.sh ~/Downloads/unidrive-<ver>.jar
```

Before anything is replaced, the installer runs `sha256sum -c` on `<jar>.sha256` and `gpg --verify` on `<jar>.asc`
when those files sit next to the JAR. A checksum mismatch fails the install. With `UNIDRIVE_RELEASE_KEY_FINGERPRINT`
set, a bad signature, a signature by another key, or no `gpg` on the machine fails it too; without the variable the
signature is not checked (a note says so). A missing `.sha256` (with a note) or `.asc` is skipped. The full
verification steps are on the
[install page](https://unidrive.krost.org/install/).

## Uninstall

```bash
bash dist/uninstall.sh
```

Removes the binary, wrapper, JAR, and systemd units under their new and old names, with the alias symlinks and the
enablement links (stopping and disabling any running instances). Keeps `~/.config/unidrive/`
(profiles + OAuth tokens) and `~/.local/share/unidrive/` (logs) — delete them
manually if you want a full wipe.

## Releases

On any `v*` tag push, `.github/workflows/release.yml` builds the CLI fat
JAR (`unidrive-<version>.jar`) and its CycloneDX SBOM (`unidrive-<version>.bom.json`) and publishes them as a GitHub
Release with SHA256 checksums of both (`unidrive-<version>.jar.sha256`) and detached GPG signatures of the JAR and of the
checksum file.

The signed JAR is what the [install page](https://unidrive.krost.org/install/) offers today. The `.deb`, `.rpm`,
AUR and tarball channels built from it are not published yet.

For the local-development install path used today (build + drop under
`~/.local/`), see `install.sh` and `core/app/cli/build.gradle.kts`'s
`deploy` task.

## Launcher flags and `--locale`

Every launcher (the Gradle `deploy` task's `unidrive.ps1` / `unidrive`, `install.sh`, the golden-run launcher,
`scripts/dev/unidrive-jfr.sh`) is rendered from `dist/launcher/*.tmpl` and reads its fixed JVM flags from
`dist/launcher/jvm-flags.txt`. Add or remove a flag there, nowhere else (the Windows client mirrors the list in
`EngineHost.JvmFlags`; change both together).

`unidrive --locale=xx_YY ...` (or `UNIDRIVE_LOCALE=xx_YY`) passes `-Duser.language=xx -Duser.country=YY` to the JVM and is
consumed by the launcher; `--locale=xx` sets only the language. The command line beats the environment; a malformed value
exits with 2.
