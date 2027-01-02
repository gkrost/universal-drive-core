# universal-drive-core

The Universal Drive engine: a multi-platform cloud-sync core. Pure JVM, zero telemetry. Modular SPI for Internxt Drive (zero-knowledge E2EE), Microsoft OneDrive (Graph API), Dropbox and S3-compatible storage, plus a local-directory provider for tests. Optional client-side content encryption (X-tra) works over any of them. Runs as a user-space Linux daemon via systemd; platform tiers consume the engine over IPC — [`unidrive-mount-linux`](https://github.com/gkrost/unidrive-mount-linux) (FUSE) and the Windows client (CfAPI; new, changed, renamed and deleted files sync from the mount).

## Technical Layout

```
.
├── core/
│   ├── app/
│   │   ├── cli/            # CLI entry point and subcommand mapping
│   │   ├── cli-spi/        # CLI extension SPI (`org.krost.unidrive.cli.ext`)
│   │   ├── core/           # Provider SPI (`CloudProvider`, `ProviderFactory`), auth and HTTP helpers
│   │   ├── daemon/         # Daemon infrastructure: IPC server, authentication, profile lock
│   │   ├── engine-core/    # Shared engine primitives: state.db, path and scope rules, remote gather
│   │   ├── hydration/      # De/hydration pipeline
│   │   ├── ipc-model/      # IPC wire types: replies, events, error tokens
│   │   ├── sync/           # Sync engine (ships the MVP)
│   │   ├── sync-tracking/  # Frozen tracking-set engine (`unidrive ts`)
│   │   └── xtra/           # X-tra client-side content encryption
│   └── providers/
│       ├── dropbox/        # Dropbox HTTP API v2 client
│       ├── internxt/       # Zero-knowledge encrypted client
│       ├── localfs/        # No-auth local-directory provider for offline development and tests
│       ├── onedrive/       # Microsoft Graph API client
│       └── s3/             # Amazon S3 and S3-compatible buckets
└── dist/                   # User-space install scripts and systemd units
```

## Releases

[Install and verify the signed CLI](https://unidrive.krost.org/install/) or read the [latest release, its upgrade notes, benchmark results and what comes next](https://unidrive.krost.org/releases/). The release key and its fingerprint are also in [`SECURITY.md`](SECURITY.md#verifying-a-release); only builds that verify against that key are Universal Drive releases, so do not sign in to cloud accounts with a build you cannot verify.

## Build

JDK 25+ and Linux with `systemd --user` for the packaged daemon. Internxt uses the host's native credential store: Linux requires an unlocked Secret Service and `secret-tool` (`libsecret-tools`), Windows uses user-scoped DPAPI, and macOS uses the user's login Keychain (macOS is not supported or tested in CI yet). Unsupported platforms and unavailable or locked stores fail closed without writing plaintext credentials; that is the Internxt rule (on Linux, `vault seal-credentials on` replaces a missing or locked Secret Service with a file sealed under the vault key). OneDrive's and Dropbox's tokens (Dropbox also its pending sign-in) and the provider secrets in `config.toml` use the same stores on Windows (DPAPI) and macOS (Keychain), and on Linux the Secret Service where one answers; a token file or secret written earlier is protected the next time it is read with a store. A Linux host where no Secret Service answers (a headless daemon) keeps working: there they stay in owner-only files, not encrypted, the log says so once, and `unidrive doctor` names the protection of each credential. A credential already kept in the Secret Service is never rewritten as plain text: while the store cannot be asked (a locked keyring), its use waits or fails, and a value kept there cannot be read by a process without the user's session bus (see [`SECURITY.md`](SECURITY.md)). With `vault seal-credentials on` these files and the provider secrets in `config.toml` are also sealed under a key kept in the vault (see `vault` below). The Gradle wrapper lives in `core/`.

```bash
cd core && ./gradlew :app:cli:shadowJar    # build fat JAR → core/app/cli/build/libs/unidrive-*.jar
```

`unidrive --version` and `unidrive doctor` print the channel and the commit of the build: `official` for a release built by the release workflow (`-Pchannel=official`), `unofficial build from source` for everything else. That text is information, not proof, because anyone can build with any channel; only the release signature proves a build (see [Releases](#releases)). `unidrive --version` also prints the IPC contract level on a line of its own (`IPC contract level <N>`), and `unidrive doctor --json` carries it as `build.contract_level`; both answer without a running daemon.

Local build time: `core/gradle.properties` turns the Kotlin build-statistics service off and the build cache on, so a fresh worktree at the same or a nearby commit takes most compile tasks FROM-CACHE (test tasks are never cached), and an unchanged tree's compile tasks stay up to date — also because a dirty tree stamps a fixed build instant instead of the clock. Workers are not capped locally; CI pins `-Dorg.gradle.workers.max=2` in its workflow environments for the four-core hosted runners. Two per-machine notes for command-line builds:

- Every other Kotlin build on the machine pays the same statistics cost: put `kotlin.internal.collectFUSMetrics=false` into `~/.gradle/gradle.properties` and delete `~/.gradle/kotlin-profile` if builds hang at the end (Gradle does not clean that folder; only an IDE that uploads the statistics does).
- `./gradlew <task> -PnoCoverage` skips the JaCoCo agent and the coverage reports for a local run. CI never passes the property.

## Packaged distribution (no user-installed JDK)

A platform package ships a `jlink` runtime image next to the fat JAR. The image
is jlinked from the bundled runtime JDK — the current JDK release train — while
the engine's bytecode stays at the compile toolchain level (`jlink` produces a
runtime of its own version, so the image JVM deliberately leads the bytecode
target):

```bash
cd core && ./gradlew :app:cli:shadowJar :app:cli:runtimeImage
# → core/app/cli/build/runtime-image/  (bin/java + legal/, ~50 MB)
#   core/app/cli/build/runtime-image/bin/java -jar core/app/cli/build/libs/unidrive-*.jar --version
```

The image's JDK module set is pinned — a new dependency that changes it fails
`check` (see `RuntimeModulesTest`, which compares the set with what `jdeps` reports),
and CI runs the whole gate a second time with the tests executing on the runtime
JDK's release (the `check-runtime-jdk` job, a full Zulu JDK on Linux; on every push
to `main`, and on a pull request that changes the build; a manual run brings it to any
branch). The
`runtime-image` CI job builds the image on Linux and Windows and boots the
packaged launcher once against it. Both jobs are skipped on every event while the
repository variable `SECONDARY_CHECKS` is `off`. Launchers honour
`UNIDRIVE_XMX` (bare size, e.g. `512m`, `2g`; default `2g`) and pin
`-Djdk.net.unixdomain.tmpdir` to the host's temp directory. The Linux launcher
picks the runtime itself (`UNIDRIVE_JAVA` overrides; Java 25+ required, below
25 refused). The Windows launcher honours `UNIDRIVE_JAVA`, prefers the bundled
runtime image a platform package ships (a `runtime-image` folder next to the
launcher, else next to the fat jar), falls back to
`java` on `PATH`, and refuses Java below 25. Launchers and the
CLI's auto-spawn write post-mortem diagnostics — fatal-crash `hs_err` logs, the
daemon's bounded GC log and, only with `UNIDRIVE_HEAP_DUMP=1`, an OOM heap dump — into `%LOCALAPPDATA%\unidrive\diagnostics`
(Windows) or `~/.local/share/unidrive/diagnostics` (Linux), overridable with
`UNIDRIVE_DIAG_DIR`; heap dumps older than seven days are deleted at the next start. The bundled runtime
follows the JDK release train: each feature release ships as a normal app
update, with the LTS marks as the long-haul targets.

## Install (user-space, no root)

```bash
cd dist/
./install.sh
```

The Linux distribution stores Internxt credentials in the Linux Secret Service. Install `libsecret-tools` (Debian/Ubuntu: `sudo apt install libsecret-tools`) and ensure the user keyring is unlocked and reachable from the systemd user session before authenticating or starting Internxt sync. Universal Drive fails closed when the Secret Service is missing or locked; it does not fall back to plaintext. The one way without a Secret Service (a headless host) is `vault seal-credentials on`, which keeps the credentials in an owner-only file sealed under a key in the vault. On Windows the supported backend is current-user DPAPI; on macOS it is the user's unlocked login Keychain. Both fail closed if their native protection service cannot be used. Other platforms are unsupported for Internxt credential storage.

Without an argument it installs the jar built in `core/app/cli/build/libs/`; `./install.sh <path/to/unidrive-<version>.jar>`
installs a released one and checks the `.sha256` and `.asc` files next to it (the signature only when
`UNIDRIVE_RELEASE_KEY_FINGERPRINT` names the release key; see [`dist/README.md`](dist/README.md)).

Installs to:
- `~/.local/bin/unidrive`
- `~/.local/lib/unidrive/unidrive-<version>.jar` and `jvm-flags.txt`
- `~/.config/systemd/user/universal-drive.service`, `universal-drive@.service` and `universal-drive-mount@.service` (none is enabled); the old names `unidrive.service`, `unidrive@.service` and `unidrive-mount@.service` no longer work ([`dist/README.md`](dist/README.md#old-unit-names))

The Linux FUSE co-daemon (`unidrive-mount`) is not part of this repository or installer; it comes from
[`unidrive-mount-linux`](https://github.com/gkrost/unidrive-mount-linux).

Start daemon:
```bash
systemctl --user daemon-reload
systemctl --user enable --now universal-drive.service
```

The installed unit runs `unidrive autostart`: mirror profiles use `sync --watch`, while mount profiles use `daemon run`. This keeps the background process aligned with the selected profile's fixed mode.

#### Unattended vault unlock

A daemon that starts without a person gets the vault passphrase from one of these, safest first. Where more than one is set, the engine takes the first in its own order (environment variable, systemd credential, unlock helper, console), so an environment variable set by mistake overrides the credential: leave it unset.

1. **A systemd credential** (`LoadCredentialEncrypted=unidrive-vault-pass`, which the shipped units use). The passphrase sits encrypted in `~/.config/credstore.encrypted/`, bound to this machine by systemd's host key or TPM. systemd decrypts it into the unit's own memory-backed credential folder when the service starts. It is never in an environment, so it is not in `/proc/<pid>/environ`, not in a command line and not inherited by child processes. It can be read by the service's own user (through that folder) and by root; processes of other users cannot read it.
2. **The unlock helper** (`[general] unlock_helper`, [protocol](docs/dev/specs/unlock-helper-protocol.md)). The engine starts the helper at its fixed absolute path and reads the passphrase from its standard output; nothing is stored in the engine's own files or environment. On POSIX the engine refuses a helper that group or others can write. Which other processes can obtain the passphrase is up to the helper (a helper that asks for the user's presence, such as Windows Hello, releases it only to a person); a helper that answers any caller releases it to any process of the same user that can run it.
3. **The environment variable `UNIDRIVE_VAULT_PASS`** (the weakest, still supported). The passphrase sits in the process environment, so any process of the same user, and root, can read it from `/proc/<pid>/environ`, and wherever the launcher keeps it (a unit's `Environment=` line is readable with `systemctl show`). The engine passes it on to no process it starts except a daemon of its own that a command starts (`mount`, `refresh`, `get`), which needs it. Use it only where nothing above is available.

A person can also unlock a started daemon later (`vault.unlock` over IPC) or type the passphrase at a console; neither is unattended.

On Windows the tray client owns autostart: it starts each account at sign-in. The engine writes no logon entry there: `./gradlew :app:cli:deploy` removes the Startup-folder `unidrive.vbs` and the `unidrive-watch.cmd` restart loop an earlier deploy wrote, each only when its content is the one deploy wrote. `unidrive autostart` stays for the Linux units.

Daemon log: `~/.local/share/unidrive/unidrive-<profile>.log` (a one-shot command writes the dated `unidrive.<yyyy-MM-dd>.log` there). Quick triage: `scripts/dev/log-watch.sh --summary`.

## Commands

`unidrive` uses a git-inspired subcommand design.

Every profile has a fixed `mode`, chosen with `profile add --mode mirror|mount` and never switched (create a second
profile for the other mode; a profile without a mode is refused, `migrate` converts one):

- `mirror` — a local folder (`sync_root`) kept in step with the cloud by `sync`; the service runs `sync --watch`.
- `mount` — the drive as a filesystem: `daemon run` serves it over IPC to a platform client (`mount` on Linux, the
  Windows client), which fetches a file's content when it is opened.

### Session & Identity
- `auth` — OAuth/token provisioning: the interactive sign-in, `begin` and `complete` (a sign-in in two steps, for front-ends), `login` (Internxt, without a console; the password, and with `--email-stdin` / `--totp-stdin` the e-mail and the two-factor code, on standard input; [spec](docs/dev/specs/ipc-authentication.md)) and `check` (`--json`: asks the provider with one call whether the profile's stored sign-in is still accepted, with no daemon, scan, sync or prompt; [spec](docs/dev/specs/cli-auth-check.md)). A sign-in as another user than the one the profile's sync state belongs to is refused (`account_changed`) before anything is stored ([spec](docs/dev/specs/cli-account-name.md))
- `profile` — multi-profile management (`add`, `list`, `remove`, `default`, `set`, `reset-state`)
  - `remove` deletes the profile's config section, profile folder, IPC tokens and socket, and its hydration and
    ignore-rule caches. It keeps the caches (and prints their path) when the hydration cache holds edits that never
    reached the cloud. If the removed profile was the default and exactly one profile is left, that one becomes the
    default; otherwise `default_profile` is cleared. Refused while a daemon holds the profile (`--stop` asks it to stop
    first) and while uploads are on their way (`--force-pending`). The sync root and mount root are never deleted.
  - `reset-state` shrinks a stopped profile's state after its account was emptied or changed: it drops the `DELETED`
    tombstones, rewrites `state.db`, and deletes `scan-staging.db` and `history.db`. Offline: no daemon, no cloud call.
  - `set <name> <key> <value>` (`--unset` removes the key) changes one documented key; a running daemon reads it at its
    next start. `set --all <key> <value>` (and `set --all --unset <key>`) changes every configured profile in one write:
    all of them or none, and the refusal names the profile. `--all` takes no profile name, `--force` or disclaimer
    acknowledgement; it refuses the `xtra_*` keys. Setting `authority_url` or `application_id` this way requires every
    profile to be a OneDrive one; removing them with `--unset` works with other profiles beside it.
  - `list --json` prints the configured keys and, beside them, what applies: `require_presence_effective`,
    `max_concurrent_transfers_effective`, `max_concurrent_transfers_cap` (the provider's audited cap),
    `max_download_kbps_effective` and `max_upload_kbps_effective` (KiB/s, 0 = no cap) and
    `verify_integrity_effective` (the profile's own, else `[general]`'s, else off). Read-only and offline.
- `backup` — backup profiles (`add`, `list`)
- `logout` — sign out: remove stored credentials and revoke the token where the provider has a revoke call (Dropbox; for the others only the local credentials go, and the output says so); the sync state is kept (`--delete-state` removes it), and a running daemon performs the sign-out over IPC (`--json` for front-ends)

### Sync
- `sync` — run the sync engine (`SyncEngine`, the engine the MVP ships); the frozen tracking-set engine is reachable only as `ts`
- `refresh` — update `state.db` with remote changes through the running daemon (`--reset` re-enumerates the whole cloud tree)
- `apply` — drain pending transfers left by a `refresh`, without fetching remote changes again
- `status` — show alignment, transfers, exceptions
- `pending` — `list` and `drop` the uploads waiting in a profile's queue
- `rm` — remove a remote path of a mount profile; a mirror profile is refused ([spec](docs/dev/specs/cli-rm-command.md))
- `dedupe` — list the duplicate remote items a profile keeps as `name (dup-xxxxxxxx).ext` and what a keep rule (`--keep newest|largest|id:<id>`) would do with each set; a dry run that changes nothing, and with `--apply` the twins the rule does not keep go to the provider's trash by their ids ([spec](docs/dev/specs/cli-dedupe-command.md))
- `autostart` — what the installed systemd unit runs: `sync --watch` for a mirror profile, `daemon run` for a mount profile
- `scope` — show or change the sync scope (`sync_path`) of a profile: `show`, `set <paths...>`, `clear`. `set` and `clear` edit config.toml, apply the scope transition to `state.db` (rows outside the new scope stop being tracked; files stay), replace the scoped history with the new scope, and print what the next run does; after `clear` the next bidirectional sync reconciles the whole drive without `--full-tree`. Refused while a daemon or sync holds the profile; `--json` for front-ends
- `conflicts` — show recent conflicts; restore or clear conflict backups (`list`, `restore`, `clear`)
- `verify` — report-only audit of the sync root, `state.db` and a live remote listing (exit 0 converged, 1 divergence, 2 could not audit)
- `doctor` — read-only diagnostics: drift, staleness, destructive activity, scope, hydration, credential protection (`--full` checks every row and file instead of a sample, `--offline` skips the S3 exposure checks, the only ones that use the network; exit 0 clean, 1 warning, 2 error); a `shared_account` INFO line, which never changes the exit code, names the profiles signed in to the checked profile's account, by the account id each sign-in keeps (profile names only, never the account; a pair elsewhere in the config stays silent; a signed-out profile keeps its id until its state is deleted). `profile add` and `auth` print the same note as one `Note:` line on stderr; `profile add --json`, `auth login` and `auth complete` carry it in the reply's `warnings` array. None of them refuses: a mirror and a mount of one account is legitimate
- `log` — show recent sync activity

### Daemon & Mount
- `daemon` — per-profile daemon: `run` (foreground until SIGTERM), `status`, `stop`, `log-level` (read, set or reset the
  running daemon's log level per logger group; a level finer than info ends by itself after `--minutes`) and `diag`
  (`jfr`, `nmt` or `trim` inside the running daemon). A headless start with a `vault.enc` and no
  source for its passphrase starts locked when the profile reads fields from the vault or credential sealing is on (or exits 78 with
  `[general] require_vault`). A locked daemon waits for `vault.unlock` over IPC, which releases the vault's secrets to
  it (the X-tra passphrase and a stored Internxt password among them). With a stored Internxt password the daemon signs an expired
  Internxt session in again by itself; an account with a two-factor code reports `totp_required` instead.
  `[general] require_presence` (`off` by default, `destructive`, `admin`; a profile's own `require_presence`, set with
  `profile set <name> require_presence <value>`, wins for that profile, `off` included) makes the daemon ask for a presence proof, a
  signature by the user's platform credential (Windows Hello), before guarded verbs run
  ([spec](docs/dev/specs/ipc-authentication.md), section 4a). The CLI has the unlock helper (`[general] unlock_helper`)
  sign a proof and attaches it to the guarded requests it sends; `profile remove`, `trash purge --remote`, `versions restore --remote`, the X-tra key
  exports, `relocate --delete-source` and `vault change-passphrase` ask for one under either setting. Without a proof the command is
  refused (`presence_unavailable`, `presence_declined` or `presence_invalid`) and nothing is sent; a profile with no presence
  anchor enrolled is refused `presence_not_enrolled` instead (set one up, or turn `require_presence` off).
- `mount` — start the Linux FUSE co-daemon for a profile ([`unidrive-mount-linux`](https://github.com/gkrost/unidrive-mount-linux)); starts the profile's daemon first if it is not running
- `migrate` — one-time conversion of a legacy profile to a fixed mirror or mount mode ([independent-profiles](docs/adr/independent-profiles.md)): `inventory` (read-only dry run), `convert --mode mount|mirror`, and `upload-quarantined` for the files a mount conversion set aside

### Storage
- `ls` — list a remote folder (no recursion; `--live` forces a provider query, which can lag behind recent writes: see [Which view does `ls` show?](#which-view-does-ls-show))
- `ignore check` — ask the upload ignore rules about one path of the profile's root: whether it is kept local (an ignore rule, the account rules, the built-in defaults or an `exclude_patterns` entry) and which rule file and line decided; `--json` prints the `ignore.explain` verdict as one JSON object. With the daemon running the answer is its own; without one the rules are read where the profile keeps them ([ignore rules](docs/user/ignore.md))
- `get` — download file content (hydrate). On a mount profile the daemon fetches it into its cache (started first if it is not running); `get <folder>` fetches each file below it once
- `pin / unpin` — add or remove an eager-download rule (glob pattern). On a mount profile the daemon keeps the matching files in its cache and downloads them at once (started first if it is not running); a pin past the cache budget warns. `unpin` with no daemon running removes the rule without starting one
- `free` — dehydrate to sparse markers. On a mount profile the daemon drops its cache copy; a file that is open or transferring exits 75 and keeps it
- `quota` — show storage quota
- `share` — generate a shareable link for a file or folder
- `trash` — trash emulation (`list`, `restore`, `purge`); with `--remote` the provider's own trash: `list`, `restore`
  by id or path, `purge --all` empties it (it lists the trash again after the confirmation and refuses when the number of items or the reported file bytes differ from before, or from `--expected-count`/`--expected-bytes`; a replacement that keeps both totals is not noticed) and `purge --id`/`--path` deletes chosen items for good (`--json` for
  front-ends). The CLI asks the provider directly; a front-end uses the daemon's `trash.list`, `trash.empty` and `trash.purge`
- `versions` — local version snapshots (`list`, `restore`, `purge`); with `--remote`, `list` and `restore` use the versions the provider keeps of a file (OneDrive, Internxt), and `prune` moves older ones to the provider's trash (Internxt; a dry run unless `--apply`)
- `relocate` — migrate data between cloud providers (`--from`, `--to`, `--delete-source`; the delete pass removes only what the migration transferred, by id, and is refused after any failed or size-only-skipped file). A declined delete confirmation is not a failure: nothing is deleted and the command exits 0 (#1377)
- `vault` — credential vault (`init`, `encrypt`, `decrypt`, `change-passphrase`, `forget`, `seal-credentials`,
  `xtra-set`, `xtra-clear`, `internxt-password-set`, `internxt-password-clear`). Every subcommand takes `--json`: it
  prints the result, or the refusal with its error token, as one JSON object and never prompts. Passphrases and
  passwords come from standard input (`--passphrase-stdin`, `--xtra-passphrase-stdin`, `--password-stdin`) or a masked
  prompt, never from an argument. A vault write that commits but cannot remove a stale `vault.enc.sealing` marker is
  still a success: the command warns (on stderr, or as a `warnings` entry with `--json`) and exits 0.
  - `xtra-set` keeps the X-tra passphrase in the vault, so `vault.unlock` releases it to a daemon that has no other
    source (the Windows tray starts daemons without a console or environment). `xtra-clear` drops it.
  - `internxt-password-set` keeps an Internxt profile's password in the vault (opt-in), for the daemon's own re-sign-in
    on an expired session. No command reads it back. `internxt-password-clear` turns the option off again.
  - `forget` drops the vault entry of a profile that is no longer configured.
  - `vault seal-credentials on` seals the Internxt mnemonic (`credentials.json`) and the OneDrive and Dropbox OAuth
    tokens (`token.json`, and a pending `auth begin` sign-in) under a key kept in the vault (the command rewrites every
    profile's files and `config.toml` secrets at once, and reports per profile `migrated`, `pending` (a running daemon
    holds it) or `failed`; `--json` carries the same; when `off` cannot remove the marker `vault.enc.sealing` beside
    the vault, the command still succeeds and warns, and a locked start treats sealing as on until the marker goes),
    inside the platform
    protection (DPAPI, Keychain, Secret Service; on a Linux host where no Secret Service answers the seal sits over the
    owner-only file). **Recovery:** if the vault is lost (deleted, or its
    passphrase forgotten), the sealed files cannot be read from disk any more. Sign in again with
    `unidrive auth login` (Internxt, e-mail + password) or `unidrive auth begin` / `auth complete` (OneDrive, Dropbox);
    the sign-in replaces the sealed file. `unidrive auth` without a subcommand reads the stored token first and refuses
    a sealed one while the vault is locked.
    `unidrive auth login` and `auth complete` (and `profile add` when it writes a secret field) open the vault before
    they write, so with sealing on the new credential is written sealed at once (`auth begin`'s short-lived pending
    sign-in is sealed at the next unlocked read). They take the passphrase from `UNIDRIVE_VAULT_PASS` or the
    systemd credential, and, once something is sealed already, also from the unlock helper or the console. When no
    source answers, or a running daemon whose vault is locked takes the sign-in, the credential is written with the
    platform protection only and sealed the next time a process that has unlocked the vault reads it; the `--json`
    answer then carries a `warnings` entry saying so.
  - The provider secret fields kept in `config.toml` (S3 `access_key_id` / `secret_access_key`, `password`,
    `client_id`, `client_secret`) are sealed the same way, field by field, when `profile add` writes them or at the
    daemon's next start or `vault.unlock` (on a Linux host where no Secret Service answers, over the plain field). While the vault is locked such a
    profile stays locked and its fields are refused as sealed. If the vault is lost, put those fields into
    `config.toml` again as plaintext (they are protected again on the next start). `vault encrypt` moves them out of
    `config.toml` into `vault.enc` altogether.
- `sweep` — detect and rehydrate zero-byte stub files (`--null-bytes` scan; `--dry-run` and `--rehydrate` modify it)

### Client-side encryption (X-tra)
- `xtra` — the key of profiles with `xtra_encryption = true`: `init`, `export-key`, `import-key`, `change-passphrase`
  (each with `--algorithm aes-gcm-sym|aes-gcm|aes-gcm-pq`), and the same for the other content algorithms (`init-age`,
  `export-age`, `import-age`, `change-passphrase-age`, `init-tink`, `change-passphrase-tink`, `init-pq`,
  `change-passphrase-pq`). File content is
  encrypted before it reaches the provider; names, sizes and the folder tree are not. `xtra name-disclaimer` shows what
  name encryption (`xtra_name_encryption`) would do; this build does not implement it, and turning it on is refused
  (`feature_unavailable`). `xtra_algorithm` picks:

  | Algorithm | File key wrapped with | Quantum-resistant |
  |---|---|---|
  | `aes-gcm-sym` (default for new keys; `xtra init`) | AES-256-GCM under a random master key the passphrase protects | yes (symmetric only) |
  | `tink-aes-gcm` (`xtra init-tink`) | Tink keyset (AES-GCM-HKDF streaming) | yes (symmetric only) |
  | `aes-gcm-pq` (`xtra init --algorithm aes-gcm-pq` or `xtra init-pq`) | Hybrid X-Wing (`ML-KEM-768` + `X25519`) | yes (hybrid post-quantum) |
  | `aes-gcm` (`xtra init --algorithm aes-gcm`) | RSA-2048-OAEP | no (Shor recovers the RSA key) |
  | `age-v1` (`xtra init-age`; an offline `age` tool decrypts the age file that follows the 266-byte X-tra header of a stored object) | X25519 | no (Shor recovers the X25519 key) |

  **`aes-gcm`, `age-v1` and `aes-gcm-pq` do not authenticate the writer.** A file is encrypted to the public key (the
  RSA public key, the age recipient, or the X-Wing public keys) alone, so anyone holding that value can write a file of
  their own that decrypts cleanly and syncs down as authentic. Treat the public key and the age recipient as a secret,
  not as something to share. No verb shows the recipient or public key. `aes-gcm-sym` and `tink-aes-gcm` are not
  affected: writing needs the symmetric key. `aes-gcm` and `aes-gcm-pq` also refuse an unwrapped file key that is not
  32 bytes.

  **`age-v1` does not authenticate its X-tra header** (accepted, #1046 item 9). The stored body is a standard age file,
  and age has no associated data, so the header in front of it cannot be bound to the seal without breaking `age -d`.
  The age file's own header MAC and ChaCha20-Poly1305 still authenticate every content byte. A changed header is refused
  (another algorithm byte, a length that shifts the age file) or changes only the unused key slot, so no consequence was
  found.

  Every profile names its algorithm: `profile set <p> xtra_encryption true` on a new profile and `xtra init` write
  `xtra_algorithm = "aes-gcm-sym"` into it; `xtra init` writes it into the profile `-p` names (a profile name, or a
  provider type that exactly one profile has; anything else is refused before a key is made), else the default
  profile. A profile that already runs encrypted without `xtra_algorithm`, or has sync state, keeps reading as
  `aes-gcm` and is never rewritten (`xtra init` then prints the guarded `profile set … --force` instead), and no
  key file created later switches a profile. Nothing is
  re-encrypted. With no sync state, `profile set <p> xtra_encryption true` lists the remote root using the stored
  sign-in. It refuses plain data with `remote_not_empty` and an unavailable listing with `remote_unlistable`.
  Editing config.toml directly bypasses the remote check. Plain remote files then refuse download as `content_refused`. Set `xtra_algorithm = "aes-gcm-sym"` to write a profile's new files with it. See
  [`config.example.toml`](docs/config-schema/config.example.toml).
  `profile list --json` prints the effective `xtra_algorithm` (`aes-gcm` when unnamed) and, beside it,
  `xtra_algorithm_stored`: `true` when the profile names an algorithm, `false` when it names none (a blank value
  counts as none). Additive; a client that does not know it ignores it.
  A profile that ran encrypted remembers it (`xtra-encryption-on` in its folder): when config.toml later says off,
  `daemon run`, `mount` and `sync` refuse until `xtra_encryption = true` is back or
  `profile set <p> xtra_encryption false` turns it off on purpose.

  **For a front-end without a console** (the Windows client), `xtra init --passphrase-stdin --json` creates the key
  reading the new passphrase only from the first line of standard input (never from an argument or the environment),
  and `xtra export-key --json --output <dir>` exports it. Front-ends should tell users to back up the key after
  initialization. Encrypted files cannot be recovered if the key is lost. Each command answers one JSON object on stdout. Success:
  `{"ok":true,"key_file":"xtra-sym.key","algorithm":"aes-gcm-sym","profile":"<name or null>"}` (plus a `note` where
  `init` leaves the profile's algorithm alone), and for the export `{"ok":true,"exported":"<path>","key_file":...,"algorithm":...}`.
  A refusal is `{"ok":false,"error":<token>,"message":...}` with exit 1: `invalid_request` (`--passphrase-stdin`
  missing, or an `--algorithm` other than `aes-gcm-sym`/`aes-gcm`/`aes-gcm-pq`), `key_exists` (nothing is overwritten),
  `profile_unknown` (`-p` names no profile), `empty_passphrase` (empty standard input, exit 78), `weak_passphrase`
  (shorter than `min_length`), and for the export `key_missing`, `exists_at_destination`, `inside_sync_root` and
  `presence_refused` (`reason` names the `presence_*` token). The passphrase never appears in the output; `export-key`
  takes no passphrase, the file is the key as stored (it still opens only under its passphrase).

### Front-ends and `--json`
A command run with `--json` never prompts and always answers with one JSON object, a refusal included, so a front-end
such as the Windows client can read it. While a daemon runs, `status --pending` and `quota` take their answer from it
over IPC (`daemon.status`).

### Tracking-set engine (experimental, frozen)
- `ts` — `sync`, `claim`, `unclaim`, `status` (see `core/app/sync-tracking/README.md`)

## Providers

| Provider | Status | Tests beyond the unit suite |
|---|---|---|
| OneDrive | MVP provider (#21) | Nightly `live-onedrive` job; it skips its tests while the repository secret is unset (#189) |
| Internxt | MVP provider (#21) | Nightly `live-internxt` job against a test account (#189) |
| S3-compatible | Supported, after the MVP | `S3MinioContainerTest` against MinIO (`./gradlew :providers:s3:minioTest`, needs Docker; its CI job is skipped while `SECONDARY_CHECKS` is `off`); no run against a real cloud (#189) |
| Dropbox | Supported, after the MVP | `DropboxLiveIntegrationTest` runs by hand only and is not validated (#189) |
| localfs | Development and tests | Unit suite only |

## Provider behaviour

- A broken OneDrive or Internxt download resumes from the bytes already staged (a `Range` request), and the result is
  checked whole against the provider's hash. A changed remote version starts over from zero.
- OneDrive folds some names onto others (case, Unicode NFKC, zero-width characters, emoji variants). A name that would
  land on an existing sibling is refused, with the sibling named and the row blocked, instead of being stored as a
  renamed `name 1` copy.
- S3 keys with a `.` or `..` path segment are left out of listings (with a warning) and are never signed. A folder that holds only such keys is not listed.
- On a mount the NFC spelling of a name wins: a client that writes the NFC spelling of a file it first used in NFD form
  replaces the earlier twin, and once the NFC upload lands the NFD object is deleted (to the trash where the provider
  has one). A twin holding bytes the cloud has not seen is not replaced; the write is refused with `unsynced_bytes`.

If OneDrive Personal refused large uploads with “Invalid request” before the engine was updated, an unchanged file
can still be deferred on restart for up to six hours. After updating, use the mount client's upload-queue retry to
resubmit the cached file without changing it. A new client `hydration.open_write` submission clears the old refusal
for that file. The transfer-history retry keeps the refusal in force until it expires.

### Which view does `ls` show?

- **Default:** what the mount serves. While a daemon runs for the profile, `ls` reads the daemon's own state, so it agrees with the mount at once. It prints one note on stderr (`ls: (daemon view; --live asks the cloud)`).
- **`ls --live`:** what the provider's folder listing answers at that moment. It prints one note on stderr (`ls: (live listing from the provider; …)`); stdout stays the listing alone, so scripts are not affected.

A cloud listing is not read-your-writes. OneDrive's `children` route and Internxt's folder-content route answer from a state that trails writes by seconds to minutes. Right after the mount wrote, renamed or deleted something in a folder, `ls --live` can still show the old names, miss a new file, or list the folder as empty. A script or an agent that takes `ls --live` for the truth right after a write can be misled; for the state the mount serves, use `ls` without `--live`. `ls --live` does not wait or retry: the lag is minutes long, and the command does not block on it.

Measured in a smoke drive of six mount profiles (four on two OneDrive accounts, two on two Internxt accounts) that uploaded a 1 MiB file into a sub-folder, renamed it out, removed the empty sub-folder and deleted a small file, then polled both views about every 5 s:

| Provider | Drives | `ls --live` showed the renamed file again |
|---|---|---|
| OneDrive | 2 | after about 120 s and about 130 s |
| OneDrive | 2 | not within 60 polls (about 283 s and 303 s) |
| Internxt | 2 | not within 60 polls (about 318 s and 285 s) |

The default `ls` showed the new name at once in all six drives. In a replay on a OneDrive test account, the rename alone was listed at once (checked up to 91 s), but after the sub-folder was removed and a second file deleted, the folder's live listing came back empty for at least 15 s, with the daemon running and again after it was stopped. These figures are orientation, not bounds.

## Pipeline log measurements

`python scripts/dev/file-events.py run.log` summarizes captured per-file DEBUG events by phase; add `--per-file` for paths.
It keeps download bytes, cache serves and eviction bytes separate, and reports summed operation durations and recovered
engine retries. See [the event format and measurement limits](docs/logging.md#summarizing-a-captured-run).

## Key source files

- `ProviderFactory.kt` — SPI provider registration framework
- `SyncEngine.kt` — the sync engine behind `sync` and a mirror profile's daemon
- `EngineCoreHost.kt` — the shared core (guard, gather, enumeration, cache layout): `SyncEngine` runs on it, and a mount profile's daemon runs on it without a `SyncEngine`
- `TrackingEngine.kt` — the frozen tracking-set engine, reachable only as `unidrive ts ...`
- `HydrationImpl.kt` — physical payload de/reconstruction lifecycle
- `MountEngine.kt` — mount operations (cache, hydration verbs, mirror hand-off) since the engine split

## Project state

What is open is in the [issue tracker](https://github.com/gkrost/universal-drive-core/issues): priority labels `P1`–`P3`, kind labels `bug`, `enhancement`, `security`, `documentation` and `epic`, and `ready for development` / `post-MVP` for the state. Releases are on the [releases page](https://github.com/gkrost/universal-drive-core/releases) (the latest is v0.0.11, a preview).

## Issue references

Comments and documents cite `archive#N`. That is issue or pull request N of the engine's issue tracker before this repository
was created from the release tree; that tracker is archived and private. Issues still open at the release were filed again here,
each starting with "Moved from archive#N". A plain `#N` in a comment or document written after the release is an issue or pull
request of this repository.

## Contact

Questions about the open-source engine, licensing of contributions and security reports that cannot go through
GitHub's private reporting form: **oss@unidrive.krost.org**. This address is for the open-source project only.
