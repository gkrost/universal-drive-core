# Presence-guarded destructive verbs — Design

**Status:** The decisions below are implemented where this note's sections name them: the presence mechanism and the
policy (PR #944), and, of section 6's answers, the held-delete sweep token of section 4a (PR: branch
`feat/798-held-delete-sweep-token`, the stored sweep of Q7 included). The CLI-side guards of (B) are implemented too
(#1013: `profile remove`, `trash purge --remote --all`, `xtra export-key` and `export-age`, the sync-root refusal of both exports, and the
live-mount refusal of `profile remove --stop`; the refusal tokens are `presence_declined`, `presence_unavailable`,
`presence_invalid`, `inside_sync_root` and `mount_live`; #1557 adds `presence_not_enrolled` for the no-anchor refusal —
one state one name with the daemon's `presence_required` + `"enrolled":false`, chosen over reusing `presence_required`
because that token already names two daemon states (a guarded verb with no usable proof; no anchor), told apart only by
the wire `enrolled` member the CLI's refusal does not carry), and so is the CLI's own proof for the guarded IPC verbs it
sends to a running daemon (#1013 item 1: `CliPresence.attachIfGuarded`, called once in `ipcRequest` and by `refresh`).
Section 3.2's `trash.empty` IPC verb is implemented as well
(owner decision 2026-12-07: a bench empties the Internxt test account's trash through the tray-unlocked daemon, where a
standalone CLI has no unlock source; contract level 34, `TrashEmptyRpcHandler.kt`); `auth_required` is not a separate
token there, a sign-in failure answers `provider_error` like the other trash verbs. The owner also chose (same day, against
question 4's recommendation) to build `trash.purge {ids}` now, and (same day, for parity with the CLI's by-id purge of
#1320) made it ADMIN class and presence-guarded like `trash.empty`, its proof bound to the `ids` array (section 3.2). On
Internxt it purges behind a fresh listing of the trash (#1320): what is no longer there is skipped, not deleted.
Client counterpart: in the Windows client's tracker.
**Verified against:** main `a5124792` (2026-12-01). Every `file:line` below is from that commit.
**Owner decisions it builds on:** 2026-11-27 (issue #798): this batch guards profile remove, trash empty/purge, send held
deletes and X-tra export-key; `relocate --delete-source` and vault re-key come later. 2026-12-01: design the IPC verbs first.

## 1. Where things stand

- The presence mechanism exists: `presence.enroll`, `presence.challenge`, the gate and the anchor
  (`core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/PresenceProofs.kt`, spec `docs/dev/specs/ipc-authentication.md`
  section 4a). The gate runs after the scope check (`IpcAuth.kt:131`), finds the proof in the request's `presence` member
  and checks the nonce entry against verb and `params_hash` (`PresenceProofs.kt:160-174`, `:245-255`). A nonce lives 60 s
  (`PresenceProofs.kt:302`) and is spent by every check (`:257`).
- `params_hash` covers the whole request except `verb` and `presence` (`PresenceProofs.kt:313`, `:346-349`), and since #1808
  `trash.empty`'s `expected_bytes`. Any member a
  verb adds is bound by the proof automatically; the design work is choosing members so that the bound request names
  exactly one target.
- The signed message carries the profile name (`PresenceProofs.kt:335-341`), so a proof never crosses profiles.
- `require_presence = "destructive"` guards `IpcAuth.PRESENCE_DESTRUCTIVE_VERBS = setOf("auth.logout", "deletes.sweep_begin")`
  (the sweep token of section 4a; the other destructive actions are CLI-only, #1013's to guard). `admin` guards every ADMIN-class verb
  (`PresenceProofs.kt:47-49`); an unlisted verb is ADMIN (`IpcAuth.kt:280`).
- None of the four actions is an IPC verb today:
  - `profile remove` is `ProfileRemover.remove` (`core/app/cli/.../cli/ProfileRemove.kt:218-323`). It refuses a profile a
    daemon holds unless `--stop` (`:110-121`), then asks the daemon to shut down and waits up to 15 s (`:166-185`), then
    takes the profile lock itself (`:249-254`). It never deletes the sync root or mount root (`:60-62`).
  - `trash purge --remote` builds its own provider without the profile lock (`TrashCommand.kt:26-36`, `:393-426`), and calls
    `emptyTrash()` for `--all` or `purgeTrash(items)` for `--id`/`--path` (`:330-343`). Only Internxt declares
    `Capability.RemoteTrash` (`InternxtProvider.kt:248`; OneDrive declares only `RemoteTrashRestore`,
    `OneDriveProvider.kt:85-86`), and Internxt refuses a selective purge fail-closed (`InternxtProvider.kt:2858-2869`).
    So **only "empty the whole trash" works on any provider today.** (Since #1320, Internxt purges selected items behind
    a fresh listing of the trash instead, and `trash.purge` serves them over IPC; see section 3.2.)
  - `xtra export-key` copies the key file as stored, which opens only under its passphrase, to `<dir>/<key file name>`,
    owner-only and create-new (`XtraCommand.kt:248-278`, comment at `:269-271`; `createOwnerOnlyExclusively`,
    `core/app/xtra/.../XtraKeyFiles.kt:48-68`). `export-age` is different: it writes the age identity in clear
    (`XtraCommand.kt:466-467`).
  - Held deletes: the Windows client writes the user's answer into its hold record (`.writes.decision` /
    `BulkDeleteHeldRecord`, client side), and the mount host drains its journal with ordinary `hydration.unlink` /
    `hydration.rmdir`, one per item, each marked `sweep_total` (`HydrationIpcHandler.kt:626-654`, `:847-853`).
    `DeleteSweepProgress` counts these marks for `daemon.status` `delete_sweep`: in memory, one sweep at a time, a new
    total starts a new sweep with a fresh UUID, and a sweep with no landing for 10 min is forgotten
    (`DeleteSweepProgress.kt:60-70`, `:76-83`, `:112`). The hold itself is the client's (`mount-delete-queue-design.md:55`).
- The Windows client reaches the three non-delete actions by spawning the CLI: `trash purge --remote --all --yes --json`
  (`AccountRowViewModel.EmptyTrash.cs:10`, `AccountProfileRowViewModel.EmptyTrash.cs:9` in the Windows client), and
  `profile remove` and `xtra export-key` likewise. No IPC call is involved.
- Contract level on main: 29 (`DaemonRuntime.kt:1217`). A request is at most 64 KiB (`IpcServer.kt:969`).

## 2. Two ways to put the guard on

**(A) New IPC verbs** (section 3): the daemon serves each action and its gate checks the proof.

**(B) CLI-side guard (#1013)**: the CLI gets a proof from the unlock helper's `sign` op
(`unlock-helper-protocol.md:97-149`, proposed, not implemented) and checks it against `presence.anchor` before it acts. With
no daemon there is no nonce issuer; the CLI picks a fresh random nonce itself and is also the verifier, so an old signature
is useless to it. A CLI proof cannot be replayed into a daemon either: its nonce is one the daemon never issued
(`presence_invalid`, `PresenceProofs.kt:251`). Held deletes stay an IPC matter in (B) too, see section 4.

| | (A) IPC verbs | (B) CLI guard (#1013) |
|---|---|---|
| Who is stopped | a holder of the IPC token alone. But today that holder **cannot do these three actions at all**: (A) adds them to what the token reaches, then guards them | a caller that can drive the CLI but not the profile's files; same-user processes are outside both (ipc-authentication.md, Limits) |
| Works without a running daemon | no. Removing a stopped profile, or exporting with no daemon up, still needs the CLI | yes |
| Covers CLI users | no (needs #1013 anyway) | yes |
| Engine work | four handlers, a self-removing daemon (3.1), a file-writing daemon (3.3) | one proof step in three commands, the `sign` op client in the CLI |
| Client work (Windows client) | replace the three shell-outs with challenge, sign and verb (the `auth.logout` flow it has), and keep the CLI path as a fallback for a stopped daemon | keep the shell-outs; make sure an unlock helper is configured; map the new refusal tokens (`presence_declined`, `presence_unavailable`, ...) from the CLI's JSON |
| Prompt | the client's own Hello prompt, worded by the client | the helper's prompt, worded from the message the CLI hands it |
| Internxt trash | the daemon's live provider, no second session | a second provider instance, as today |

**Recommendation: (B) for profile remove, trash empty and export-key; the engine-checked sweep (4a) for held deletes.**
The three actions already run through the CLI on the client, (B) is needed for CLI users anyway, and (A) would widen
what a stolen token reaches only to narrow it again. Held deletes already flow over IPC, so their guard belongs where the
deletes are executed. The IPC verbs of section 3 are specified in full so the owner can choose (A) for any of them; if
chosen, each lands as below.

## 3. The IPC verbs (option A)

All four are ADMIN class (full scope; covered by `require_presence = "admin"` without further change) and join
`PRESENCE_DESTRUCTIVE_VERBS`. Each adds a capability to `daemon.status` and takes the next free contract level when it
lands (one level if they land together). Under policy `off` they run without a proof, as `auth.logout` does. Refusals of
the gate are the existing `presence_required` / `presence_invalid` / `presence_expired` (ipc-authentication.md section 4a).

### 3.1 `profile.remove`

| | |
|---|---|
| Request | `{"verb":"profile.remove","profile":"<name>","keep_data":false,"force_pending":false,"force_mount":false,"presence":{…}}` |
| Reply | the object `profile remove --json` prints (`ProfileRemove.kt:353-390`), with `daemon_stopped:true` |
| Errors | `wrong_profile` (not this daemon's profile), `invalid_keep_data` / `invalid_force_pending` / `invalid_force_mount` (not a boolean), `mount_live` (see below), `uploads_pending` (with `pending`, `failed`, `paths`, as `ProfileRemove.kt:150-161`), `state_unreadable`, `config_invalid`, `config_write_failed` |
| Capability | `profile.remove` |
| `params_hash` binds | `profile`, `keep_data`, `force_pending`, `force_mount`. A proof for `keep_data:true` cannot remove the data; a proof without `force_pending` cannot pass pending uploads; a proof without `force_mount` cannot remove under a live mount. `profile` is required (also in the signed message) so the request reads unambiguously in logs. |

**Who removes the daemon's own profile.** The daemon holds the profile lock (`ProfileRemove.kt:192-197`), and the CLI
path removes only after the holder is gone. Three choices:

1. Refuse (`daemon_running`): useless to a client whose daemon is always up.
2. A daemon of another profile removes this one: cross-profile authority; rejected.
3. **The daemon removes itself (recommended).** After the gate: run the pending check while it still serves (refusing
   leaves everything as it was); stop accepting requests and stop its sync / mount work the way `daemon.shutdown` does;
   then, still holding the lock, run the removal body of `ProfileRemover.remove` (`:268-311`) with the lock passed in
   instead of taken; write the reply; then delete its socket and token files and exit. The removal needs a refactor that
   lets the body run under a caller-held lock.

**A live mount (Linux).** `daemon stop` refuses without `--force` while a FUSE mount served by the daemon is live,
because the mount would answer EIO/ENOENT once the daemon is gone (`DaemonCommand.kt:506-523`). `profile remove --stop`
has no such check today: `ProfileRemove.kt` never consults `StaleMountDetector` (its only caller outside the detector's own
scans is `DaemonCommand.kt:513`), so option 3 would inherit the hole and remove the daemon under a mounted profile. How the
daemon knows a mount is attached: the mount is a separate `unidrive-mount` co-daemon started with
`--mount <path> --ipc <socket> --cache <root>`, and the only link to its daemon is that `--ipc <socket>` argument.
`StaleMountDetector.hasLiveMountForSocket(socketPath)` (`StaleMountDetector.kt:71`) scans `/proc/*/cmdline` for a
`unidrive-mount` whose `--ipc` equals the profile's socket (probe `:133-144`, matcher `:151-157`); the daemon computes the
socket with `IpcServer.defaultSocketPath(profile)` as `daemon stop` does. Where `/proc` is unreadable the probe answers
"no mount" (`:134`); the Windows client is its own mount host and reports through its own removal flow, so it is not
covered by this check. Two options:

- **(i) Refuse with a token (recommended).** Before it stops anything, the daemon answers `mount_live` (nothing changed,
  daemon still serving) unless the request carries `force_mount:true`, which the proof binds like `force_pending`. The user
  unmounts, or the client asks for `force_mount` after saying what breaks. Same shape as the existing `uploads_pending`
  refusal and as `daemon stop --force`; the daemon never runs `fusermount` itself.
- **(ii) Unmount first.** The daemon would run the unmount for the user. Rejected: it needs the mountpoint (known only from
  the co-daemon's argv), can hang on a busy mount, and an engine that unmounts files an application has open is a
  surprise. The CLI path gets the same check as (i): `profile remove --stop` refuses without `--force-mount` (#1013's CLI
  work should add it at the same time).

Hazards: a crash between the reply and the socket deletion leaves a dead socket, which `holderOf` already reads as free
(`ProfileRemove.kt:202-211`). The vault entry is dropped with the daemon's unlocked vault if it has one; otherwise it is
kept with the existing warning (`:461-497`), never a prompt. The client must unregister its own sync root before or after;
the engine never touches it. A hydration cache with unsent edits is kept, as on the CLI (`:277-278`, `:430-436`).
Idempotence: a second request finds no daemon; the client reports the profile gone, or falls back to the CLI if the
config section is still there.

### 3.2 `trash.empty` (and `trash.purge`)

| | |
|---|---|
| Request | `{"verb":"trash.empty","expected_count":N,"expected_bytes":B,"presence":{…}}` (`expected_count` and, from contract level 41, `expected_bytes` optional) |
| Reply | `{"ok":true,"result":"emptied"\|"queued","count":N}`, as `trash purge --remote --all --json` (`TrashCommand.kt:512-538`) |
| Errors | `unsupported` (no `Capability.RemoteTrash`; checked first, as `TrashListRpcHandler.kt:48`), `trash_changed` (with `count`: the listing does not hold `expected_count` items, or not `expected_bytes` in its files, then with `file_bytes`; nothing was deleted), `invalid_expected_count`, `invalid_expected_bytes`, `auth_required`, `provider_error` (redacted) |
| Capability | `trash.empty`, listed only where the provider declares `Capability.RemoteTrash` |
| `params_hash` binds | `expected_count` when sent. Without it the proof binds "empty whatever is in the trash now". `expected_bytes` is not bound (#1808): it can only add a refusal |

`expected_count` ties the approval to what the user saw: the client shows N items from `trash.list`, the proof covers N,
and the daemon lists again before it empties. It narrows the race, it does not close it (an item trashed between the
listing and the provider call goes too; Internxt empties server-side, `InternxtProvider.kt:2855-2856`). Partial failure:
`emptyTrash` is one provider call; `queued` is reported as such (Internxt above 10,000 items, `CloudProvider.kt:294-299`).
Idempotent: an empty trash answers `emptied` with `count` 0. The daemon keeps no rows for trashed items
(`TrashCommand.kt:33-35`), so nothing in the state changes; a quota refresh afterwards is useful.

`trash.purge {"ids":[…]}` (selected items) binds the exact `ids` array as sent (a different order is a different hash and
simply needs its own proof). Built after all (owner decision 2026-12-07, contract level 34; unidrive-daemon-design.md
section 4.18): ADMIN class and in `PRESENCE_DESTRUCTIVE_VERBS`, its proof's target `trash.purge` and its `params_hash`
over `{"ids":[…]}`, the same message the CLI's `trash purge --remote --id` signs (#1320, in the order of its `--id`
options). The reply is `{"ok":true,"result":"purged","count":N,"skipped":M}`: on Internxt, which deletes by uuid with no
trashed-status condition, the provider lists the trash again right before each delete and skips what is gone (#1320).
The recommendation this paragraph made before (do not build it until a provider can) was answered by that.

### 3.3 `xtra.export_key`

| | |
|---|---|
| Request | `{"verb":"xtra.export_key","directory":"<absolute path>","algorithm":"aes-gcm-sym"\|"aes-gcm","presence":{…}}` (`algorithm` optional, default as `XtraAlgorithm.keyVerbDefault`) |
| Reply | `{"ok":true,"path":"<directory>/<key file name>","algorithm":"aes-gcm-sym"}` |
| Errors | `invalid_directory` (not absolute, missing, not a folder), `inside_sync_root`, `invalid_algorithm`, `no_key`, `exists` (create-new refused), `write_failed` |
| Capability | `xtra.export_key` |
| `params_hash` binds | `directory` and `algorithm`: a proof for `D:\Backup` cannot write to a share, and a proof for one key file cannot export the other |

**No key material in the reply.** The daemon writes the file with `createOwnerOnlyExclusively` (owner-only, never
overwrite) to the directory the client chose; the caller picks the directory only, never the file name. Why not bytes in
the reply: even the wrapped key file is everything an offline passphrase guess needs, and replies reach places files do
not (client logs, the MCP bridge that relays IPC). Why not a wrapped export under a new export passphrase: the file is
already wrapped by the X-tra passphrase (`XtraCommand.kt:269-271`), and a second wrapping would make `import-key` need a
second format. The new check is `inside_sync_root`: a directory under any profile's sync root or mount root is refused,
or the key would be uploaded next to the data it protects (the CLI does not check this today; #1013 should add it too).

**`inside_sync_root` compares real paths.** The check resolves `toRealPath()` of the directory and of every profile's sync
and mount root and compares those; otherwise a symlinked folder inside a root passes.

**`export-age` (verified).** `XtraExportAgeCommand` (`XtraCommand.kt:446-472`) loads the identity under the installation
passphrase and writes `XtraAgeKeyStore.exportIdentity` (`XtraAgeKeyStore.kt:60`, the clear `AGE-SECRET-KEY-1` string) to
`<dir>/xtra-age-identity.txt`, owner-only and create-new (`XtraCommand.kt:468`, `exportExclusively` `:616`). It has no
presence guard and no sync-root check (nothing in `XtraCommand.kt` mentions a sync root), and it is not in the batch. It is
**more** sensitive than `export-key`, not less: `export-key` copies the wrapped file, which still needs the X-tra passphrase
(`:269-271`), while the export-age file needs nothing, and `age -d -i` decrypts with it. A clear file that lands in a synced
folder is uploaded next to the data it decrypts.
- **Same guard, yes.** It falls under the same presence guard as `export-key`, in the same way (B: the CLI proves presence
  before it writes; A: an `xtra.export_age` verb with the same members and `inside_sync_root` / `exists` / `no_key`).
  `PRESENCE_DESTRUCTIVE_VERBS` lists it beside `xtra.export_key`. This widens the owner's
  2026-11-27 list by one verb; question 9.
- **Same refusal inside a sync root, yes**, in the CLI path as well (for both exports).
- **Should the clear export exist at all?** Keep it. It is the standard age identity: the only way to decrypt a stored
  object with the `age` tool when unidrive is gone, and `import-age` reads exactly this file (`XtraCommand.kt:476-503`). A
  wrapped replacement would break both uses. The guard, the sync-root refusal and the existing warning
  (`XtraCommand.kt:469-471`) are the mitigation.

The key is the installation's, not the profile's; any daemon of the installation can serve the verb.

### 3.4 Held deletes

See section 4. Verbs: `deletes.sweep_begin` (guarded), `deletes.sweep_add`, `deletes.sweep_cancel`, and a `sweep_id`
member on `hydration.unlink` / `hydration.rmdir`. Capability `deletes.sweep_guard`.

## 4. The held-delete drain

**Honest limit first.** Ordinary deletes stay unguarded (owner requirement). A token holder can therefore send unmarked
`hydration.unlink` requests for the same paths, and no drain guard stops that. What a drain guard buys is that the
approved release and the deletes actually sent are the same, checked by the component that deletes. It is not a defence
against a stolen token, and the engine has no mass-delete ceiling of its own (`mount-delete-queue-design.md:119`).

### 4a. Sweep token (recommended)

1. The client, right after the user approves the release, asks `presence.challenge` and the prompt, then sends
   `{"verb":"deletes.sweep_begin","count":N,"items_hash":"<h>","presence":{…}}`. Reply
   `{"ok":true,"sweep_id":"<id>"}`. `params_hash` binds `count` and `items_hash`.
2. The item list cannot fit one request (64 KiB, `IpcServer.kt:969`), so it follows in pages, unguarded:
   `{"verb":"deletes.sweep_add","sweep_id":"…","items":[{"op":"unlink"|"rmdir","path":"/a","recursive":…,"discard_local":…,"permanent":…}, …]}`.
   `items_hash` is SHA-256 over the canonical text of each item **as the client sent it** (section 4a of
   ipc-authentication.md), one line per item, each terminated by a newline, in order. When `count` items have arrived and their hash equals `items_hash`, the sweep is sealed
   (`{"ok":true,"sealed":true}`); a mismatch is `sweep_mismatch` and the sweep is dropped.
3. Each delete carries `sweep_id` and its own flags. The engine runs it only if the sweep is sealed and an unspent item
   matches `op`, `path` and every flag exactly; otherwise `sweep_item_unknown` (nothing deleted). The flags are part of the
   item, so a proof for trashing cannot authorise `permanent` or `discard_local`.
4. Ok: the item is spent and counted. Error (`busy`, `not_empty`, ...): the item stays owed and may be retried with the
   same `sweep_id`. A provider failure spends the item: whether it deleted is unknown (gkrost/unidrive-cli#1330). A spent item sent again answers `{"ok":true,"spent":true}` without running the delete (the ok reply
   was lost; a new file at that path must not be deleted) — only when its delete landed ok. A spent item whose delete
   did not land (a failure, a crash between the spend and the delete) is refused `sweep_item_not_landed`: nothing runs,
   and the client asks for a new approval instead of settling a delete that never ran (gkrost/unidrive-cli#1356). The
   new approval's delete of the same path answers `unknown_path` while the row is still absent — the first delete
   landed after all, the delete is done, and the client settles it (gkrost/unidrive-cli#1376).
5. `daemon.status` `delete_sweep`: the sealed sweep starts `DeleteSweepProgress` with `total = count` and reports the
   begin's `sweep_id` instead of a fresh UUID (`DeleteSweepProgress.kt:69`); remaining and the quiet expiry are unchanged.
   Its completions count by `sweep_id`, never by a mark's total: a bare `sweep_total` mark keeps a bar of its own, so an
   ordinary delete beside the sealed sweep cannot count off the approved one. A restart that resumes a sealed sweep
   restarts its bar with the same `sweep_id` over the items it can still run (`total` = `remaining` = its unspent items,
   `started_at_ms` = the resume) and the stored quiet stamp, so the bar ends when the sweep does (gkrost/unidrive-cli#1347).
   `sweep_total` stays accepted: with `sweep_id` it is redundant and ignored; without it, under `destructive`, a marked
   delete is refused `sweep_required` (so a client that forgot the guard fails closed); under `off` it works as today.
   **Compatibility:** today's client marks with `sweep_total` and knows no `sweep_id`, so under `destructive` its release of
   held deletes stops working after the engine update. A new client detects this through the `deletes.sweep_guard`
   capability, an old one cannot. This is a deliberate decision (fail closed) and goes into the release notes.
6. Lifetime (Q7, owner decision 2026-12-01 — the sweep outlives the process): one sweep at a time, in memory and on
   disk. A new `sweep_begin` drops the previous one. `deletes.sweep_cancel {sweep_id}` drops it (unguarded: it can
   only reduce deleting). A sweep with no landing for `SWEEP_QUIET_MS` (10 min, `DeleteSweepProgress.SWEEP_QUIET_MS`)
   expires, and the quiet window is part of the stored record, so a restart does not reset it. **Stored form**
   (implemented): `deletes.sweep` in the profile folder, beside the IPC tokens — one owner-only JSON record (the
   items as sent, the hash, the count, the sealed flag, the spent and landed marks, the quiet stamp), written only through the
   credential files' at-rest sealing (`CredentialProtectors.sealableAtRestDefault()`) and rewritten on every spend,
   so a lost ok reply cannot make the engine delete a re-created file after a restart. A daemon restart reloads it
   and resumes without a second prompt; a record the process cannot open (the vault locked) resumes nothing, fail
   closed. The client's journal remains the source of what is still owed; **Resume** after expiry or cancel = a new
   `sweep_begin` over it, with a new prompt.
7. Progress events: none new. `delete_sweep` already carries what a progress bar needs.

Errors added: `sweep_mismatch`, `sweep_unknown` (no live sweep with that id, including after expiry or restart),
`sweep_not_sealed`, `sweep_item_unknown`, `sweep_required`, `invalid_items`, `invalid_count`.

### 4b. `deletes.send` with the list (not recommended)

One guarded verb that carries the list and drains it in the engine. Rejected: the drain runs minutes to hours (a large
recursive rmdir measured about 1.3 entries/s, `DeleteSweepProgress.kt:107-110`), so it needs its own progress events,
cancel and per-item results, and refusals such as `not_empty` with `remote_unobserved` need the client to re-list and
reconcile (ipc-write-protocol.md section 3.7), which would move into the engine. It also moves the client's journal and
retry logic into the engine, against the split in `mount-delete-queue-design.md:55`.

### 4c. Client-side proof on the decision write

The UI signs the decision record, and the mount host verifies it against `presence.anchor` before it drains; the engine
changes nothing. Cheapest, but the verifier is the client checking itself, and the deletes sent are not bound to the
approval. Acceptable only if the owner rules engine changes for the drain out.

**Client changes (Windows client).** 4a: the UI does challenge, prompt and `sweep_begin` when the user releases
the hold and writes `sweep_id` into the decision record; the host sends `sweep_add` pages, then the journal's deletes with
`sweep_id`; on `sweep_unknown` it begins again over what is owed (one more prompt). 4c: the UI signs the record, the
host verifies.

## Recorded limit: the anchor has no attestation (#1046 item 2)

**Decision (owner, 2026-12-07, D3 of `security-workflow-plan.md`):** the limit is documented and accepted; `presence.enroll`
gets no attestation step.

The daemon takes as anchor any RSA public key of at least 2048 bits (`PresenceProofs.MIN_RSA_BITS`) whose possession the
request proves. Nothing in the request says where the private key lives or that using it needs a person, so the daemon
cannot tell a Windows Hello or TPM key from a software key a script generated.

What a local attacker who can enroll can do. Such an attacker is a process of the same user holding the full IPC token
and, for a first enrollment, the vault passphrase, under a `require_presence` other than `off`:

- **Enroll first.** Before any client enrolls, it can enroll a software key of its own and from then on sign every proof
  for that profile without a prompt: `require_presence` no longer stops it, neither at the daemon's gate nor in the CLI
  guards of #1013, which verify against the same `presence.anchor`.
- **Keep the anchor.** A rotation needs a signature under the current anchor, so the user's own client cannot replace the
  foreign key over IPC: its `presence.enroll` is refused with `presence_required` (`"enrolled":true`), and its
  helper-signed proofs fail with `presence_invalid`. That refusal is the visible sign. The way out is the one for a lost
  credential (`ipc-authentication.md` section 4a): stop the daemon, delete `presence.anchor`, enroll again with the
  passphrase.

What it cannot do:

- Replace an anchor that is already enrolled over IPC: the passphrase alone never replaces one, and a rotation needs a
  signature by the current anchor.
- Enroll a first anchor without the vault passphrase (wrong guesses are slowed by the shared `GuessBackoff`), or enroll at
  all under `require_presence = "off"` (`presence_disabled`).
- Enroll a key that is not RSA or has fewer than 2048 bits (`invalid_public_key`; such a file on disk counts as no anchor).
- Use a proof for another profile, verb or set of params, or a second time: the signed message carries the profile name,
  the verb and the params hash, and the nonce is single-use and expires after 60 s.

Why it is accepted: the control is built against a copied IPC token alone, and a token alone cannot enroll (it lacks the
passphrase for the first anchor and the anchor's key for a rotation). The attacker this limit needs is the same-user
process that the threat model already puts outside the control: it can rewrite `presence.anchor` or `require_presence`
in the profile's own files without enrolling at all (`ipc-authentication.md` section 4a, Limits; the daemon reads the
anchor file at start and applies changes on restart, while the CLI reads it at each guarded command). Attestation would not close that, and it would need one
attestation format per platform with none on Linux; the Windows Hello audit
(`docs/audits/windows-hello-credential-protection.md`) measured key attestation as `NotSupported` on its test machine.

## 5. Test plan

One named test per invariant (engine side; `PresenceProofsTest`, the handler tests, `IpcContractCorpusTest`,
`IpcContractLevelTest`):

| Invariant | Test |
|---|---|
| each new verb is in `PRESENCE_DESTRUCTIVE_VERBS` and ADMIN class | `destructive_table_lists_the_new_verbs_as_admin` |
| no handler runs before the gate refuses | `guarded_verb_handler_is_not_called_without_proof` |
| a proof for one target never authorises another | `profile_remove_proof_does_not_cover_other_flags`, `export_key_proof_does_not_cover_other_directory`, `trash_empty_proof_does_not_cover_other_expected_count`, `trash_purge_proof_binds_the_ids_array`, `sweep_proof_does_not_cover_other_items_hash` |
| a spent proof is refused | `replayed_proof_is_presence_invalid` (per verb, in the corpus) |
| removal leaves the sync root and keeps a cache with unsent edits | `profile_remove_over_ipc_keeps_sync_root_and_unsent_cache` |
| the reply of a self-removal is written before the socket goes | `profile_remove_replies_before_socket_and_tokens_are_deleted` |
| a refused removal leaves the daemon serving | `profile_remove_refusal_keeps_daemon_running` |
| no removal under a live mount without `force_mount` | `profile_remove_refuses_live_mount`, `profile_remove_proof_does_not_cover_force_mount` |
| `trash.empty` deletes nothing when the count moved | `trash_empty_refuses_changed_count_before_provider_call` |
| no key bytes in any reply | `export_key_reply_carries_no_key_material` |
| export never overwrites and never lands in a synced folder | `export_key_is_create_new`, `export_key_refuses_sync_root`, `export_key_refuses_symlink_into_sync_root`; with `export-age` adopted: `export_age_requires_presence`, `export_age_refuses_sync_root` |
| a sweep is unusable until sealed and hash-checked | implemented: `DeleteSweepAuthorizationsTest.a_delete_before_the_seal_is_refused_sweep_not_sealed`, `.a_page_that_fails_the_items_hash_is_sweep_mismatch_and_drops_the_sweep` |
| only listed items with identical flags run | implemented: `.a_delete_of_an_unlisted_path_is_refused_sweep_item_unknown`, `.a_delete_with_mismatched_flags_is_refused_sweep_item_unknown`, `.an_rmdir_approval_covers_its_recursive_and_discard_local_flags_exactly` |
| a spent item is not deleted twice | implemented: `.a_spent_item_answers_ok_without_running_the_delete_again`, `.a_spent_item_survives_a_restart_as_spent` |
| `spent:true` only for a delete that landed | implemented (gkrost/unidrive-cli#1356): a spent item whose delete did not answer ok is refused `sweep_item_not_landed` and nothing runs — `.a_provider_failure_leaves_the_item_spent`, `.a_crash_between_the_spend_and_the_delete_leaves_the_item_spent`, `.an_unspend_that_cannot_be_written_keeps_the_item_spent_and_says_so`, `.a_refused_retry_of_a_spent_item_runs_nothing_and_keeps_the_item_spent`; the landed mark is part of the stored record (`.a_spent_item_survives_a_restart_as_spent`), a mark that could not be written asks again after a restart (`.a_landed_mark_that_cannot_be_written_answers_spent_in_process_and_refuses_after_a_restart`), and an older engine's record reads as not landed (`.a_stored_record_without_landed_marks_reads_its_spent_items_as_not_landed`). Removing or loosening these lets a lost reply settle a delete that never ran, silently |
| a failed item stays owed and retries | implemented (gkrost/unidrive-cli#1330): the spend is written before the delete runs and a refusal whose delete did not complete gives it back on disk — the item did not complete, and a retry continues it (one `busy` path, the recursive rmdir of a rowless folder, has already unlinked earlier child rows; `.a_rowless_rmdir_that_deleted_a_child_then_hit_busy_unspends_and_the_retry_continues_the_tree` pins it): `.a_busy_refusal_unspends_the_item_and_the_retry_runs_the_delete`, `.a_not_empty_refusal_unspends_the_item_and_the_retry_runs_the_delete`, `.a_path_is_folder_refusal_unspends_the_item_and_the_retry_runs_the_delete`, `.a_path_is_file_refusal_unspends_the_item_and_the_retry_runs_the_delete`, `.a_name_clash_refusal_unspends_the_item_and_the_retry_runs_the_delete`, `.an_unspent_item_is_owed_again_after_a_restart`; a provider failure and a crash between spend and delete stay spent: `.a_provider_failure_leaves_the_item_spent`, `.a_crash_between_the_spend_and_the_delete_leaves_the_item_spent`; an un-spend that cannot be written stays spent and answers `sweep_unspend_failed` carrying the refusal line it replaced: `.an_unspend_that_cannot_be_written_keeps_the_item_spent_and_says_so` |
| `delete_sweep` reports the begin's id and counts | implemented: `.the_delete_sweep_status_reports_the_begin_s_sweep_id_and_count`; the bar counts what the sealed sweep can still run and goes with a dropped sweep (gkrost/unidrive-cli#1330): `.a_provider_failure_counts_its_item_off_the_released_hold_bar`, `.a_provider_failure_of_an_rmdir_counts_its_item_off_the_released_hold_bar`, `.an_unspend_that_cannot_be_written_counts_its_item_off_the_released_hold_bar`, `.a_refusal_that_gave_its_item_back_keeps_it_on_the_released_hold_bar`, `.a_cancelled_sweep_takes_its_released_hold_bar_with_it`, `.a_replacing_begin_takes_the_old_sweep_s_released_hold_bar_with_it`, `.a_page_after_the_seal_takes_the_released_hold_bar_with_it`, `.a_quiet_expired_sweep_takes_its_released_hold_bar_with_it`, `.a_dropped_sweep_never_clears_another_sweep_s_bar`, `DeleteSweepBarModelTest.every_event_sequence_of_a_two_item_sweep_keeps_the_bar_equal_to_what_the_sweep_can_still_run` (through a restart and the quiet window too); the bar matches by `sweep_id` and comes back after a restart (gkrost/unidrive-cli#1347): `.an_ordinary_marked_delete_with_the_sealed_sweep_s_total_counts_its_own_bar_not_the_sealed_one`, `.an_ordinary_marked_delete_beside_a_resumed_sweep_counts_its_own_bar_and_the_resumed_sweep_counts_by_its_id`, `.a_resumed_sweep_past_its_quiet_window_starts_no_released_hold_bar`, `.a_resumed_sweep_s_bar_ends_with_the_stored_quiet_window_not_a_fresh_one`; a landing of a replaced sweep's item counts nothing off the new sweep: `.a_replaced_sweep_s_late_landing_counts_nothing_off_the_new_sweep_s_bar`, `.a_replaced_sweep_s_late_landing_does_not_restart_the_new_sweep_s_quiet_window` |
| ordinary deletes stay unguarded under `destructive` | implemented: `.an_ordinary_delete_stays_unguarded_under_destructive`, `.a_marked_delete_under_the_off_policy_behaves_as_before` |
| a marked delete without `sweep_id` fails closed under `destructive` | implemented: `.a_marked_delete_without_a_sweep_id_is_refused_sweep_required_under_destructive` |
| the sweep outlives the process; the quiet expiry still applies (Q7) | implemented: `.the_sealed_sweep_survives_a_daemon_restart_and_quiet_expiry_does_not_reset`, `.a_quiet_expired_sweep_is_refused_sweep_unknown`, `.the_stored_sweep_record_is_owner_only_and_sealed_before_it_is_written` |
| the contract level was raised with the surface | `IpcContractLevelTest` (existing) |

Corpus sessions (`core/app/cli/src/test/resources/ipc-contract/sessions/`), fixed keys and signatures like
`presence-destructive.ndjson`, each with four exchanges: refused without proof, served with proof, replay refused, proof
for a different target refused: `presence-profile-remove.ndjson`, `presence-trash-empty.ndjson` (implemented),
`presence-trash-purge.ndjson` (implemented; also a proof over other ids refused), `presence-xtra-export-key.ndjson`,
`presence-delete-sweep.ndjson` (the last also: delete before seal, unlisted path, spent item). For (B), the CLI tests are #1013's: refused when `sign` answers `declined` / `unavailable`, refused on a signature
that does not verify under the anchor, served on a valid one, never served under a soft-unavailable helper.

## 6. Questions for the owner (decided)

All decided by the owner on 2026-12-01 (maintainer questionnaire, #798; recorded on #798 and #1013).

1. **(A) or (B) for profile remove, trash empty, export-key?** **Decided: (B)**, the CLI guard of #1013. Section 3 stays
   on file.
2. **Held deletes: sweep token (4a), `deletes.send` (4b) or client-side proof (4c)?** **Decided: 4a.**
3. **If (A): may the daemon remove its own profile and exit (3.1 option 3)?** **Decided: yes**, with `mount_live` unless
   the proof covers `force_mount`; the CLI path has the same check (`profile remove --stop` refuses without
   `--force-mount`).
4. **Build `trash.purge` (selected items) now?** **Decided: no**; `trash.empty` only. Reversed by the owner on
   2026-12-07: built, ADMIN class and presence-guarded, the proof bound to the `ids` array (section 3.2).
5. **Require `expected_count` on `trash.empty`?** **Decided: optional on the wire, always sent by the client.**
6. **Refuse an export directory inside a sync root, in both (A) and #1013?** **Decided: yes**, inside a sync root or a
   mount root, comparing real paths.
7. **Should a sweep survive a daemon restart?** **Decided: yes** (against the recommendation): a sealed sweep resumes
   without a second prompt; step 6 of section 4a carries the stored form.
8. **Does the unlock helper's `sign` key equal the enrolled anchor**, so (B) can verify against `presence.anchor`?
   **Closed: yes, one key per install**, not per profile (answer from the Windows client session, PR comment 7311160376:
   `HelloKeyring.CredentialName(installId)`, `PresenceEnroller` enrolls that key as each daemon's anchor, the helper's
   `sign` op opens the same keyring). A helper-signed proof verifies against any profile's anchor; the signed message
   carries the profile name (`PresenceProofs.kt:335-341`), so a proof for profile A still fails for B. The client file
   locations are reported by that session and not checked from this repository. #1013 builds on one key per install.
9. **Put `xtra export-age` under the same guard and sync-root refusal (section 3.3)?** **Decided: yes**; the clear export
   itself stays.
10. **A ceiling on unmarked recursive deletes?** **Decided: no ceiling**; unmarked recursive deletes stay open, as an
   explicit decision.
