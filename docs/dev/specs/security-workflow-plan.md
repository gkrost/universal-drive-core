# Workflow plan: the security issues that are not post-MVP

> **Status (2026-12-30): done except the tail of #1161.** #798 (closed 2026-12-02), #1195 (PR #1264, closed 2026-12-05), #1013 (closed 2026-12-07), #1221 (closed 2026-12-02), #1046 and #1119 (both closed 2026-12-09) are closed. #1161 (log paths) is open: the provider, hydration, engine-core and CLI call sites are converted (PRs #1420, #1428, #1433, #1434, #1435, #1437); the `app/sync` group and the widened guard followed, and INFO lines hash too by the owner's decision (last PRs #1688, #1691, #1692). The S3 lines that name a key (#1698), the OneDrive group (#1704) and the lines that carry an exception's message (#1707, #1728) are converted too. The guard still does not see a message that reaches a line through a local variable or an exception passed whole. The text below is the plan as written on 2026-12-01.
>
> **Plan of 2026-12-01, for review.** Measured at `origin/main` `e4eca89b` (2026-12-01 21:35). The state of the other plan was re-checked before this was pushed: its wave 1 (E1, I1) is dispatched, and the sweep token of #798 is already cut as a branch. Nothing was run for it and no code was changed; every line number below was read at that commit. The owner's decisions are those recorded on the issues on 2026-12-01 (the maintainer questionnaire over #798's design note).

Scope: the open issues that carry `security` and not `post-MVP` on 2026-12-01, **#798, #1046, #1119, #1161, #1195 and #1221**, plus **#1013**, which still carries `post-MVP` although the owner decided on 2026-12-01 that it is the path of #798's batch (its label is changed with this plan). Out of scope, by the label: #359 (`verify-signatures`), #44 (SFTP), #1005, #1007 and #1018 (X-tra), all after the MVP.

This plan is for coding agents. It gives the slices, what each touches, the tests that pin it, the order, and the places where two agents collide, including with the two lanes of the plan for #265 and #266 (`ipc-model-and-engine-split-dev-plan.md`, merged an hour before this one was measured). Section 9 lists what the owner decides before the start.

## 0. Summary

- **One lane, nine slices, one of them optional.** Lane S (security) runs beside lanes E and I of the #265/#266 plan, whose wave 1 (E1, I1) was dispatched while this was written (`.wt/p2-e1`, `.wt/p2-i1`). It takes a build slot only when fewer than two test runs are going (section 4).
- **Three slices can start today on files neither E nor I edits first:** S1 (the sealing marker, #1195), S2 (the `LogPath` helper and its guard, #1161) and S3 (the two hardening items that need no decision, #1046).
- **The CLI guard (S4, #1013) and the read-scope budget (S5, #1119) land before E5 moves their files.** E5 is wave 5 of the other plan; it moves `IpcAuth.kt` and `PresenceProofs.kt` into the new `:app:daemon`. A one-function change that merges before E5's branch is cut travels with the move and conflicts with nothing.
- **The held-delete sweep token (S6, #798) is already cut** by the ready-for-development run of 2026-12-01: branch `feat/798-held-delete-sweep-token`, worktree `.wt/p3-798-sweep`, no agent yet. This plan does not cut it again; it gives the slice its tests, its stored form and its order against the typed lane (decision D1: after I6b and E5 it is typed from its first commit; started earlier it is hand-built first and retyped by I5 and I6). It is the only slice that raises `contract_level`.
- **The Linux mount is not touched.** `unidrive-mount-linux` at `1cf5b06` sends neither `sweep_total` nor a `presence` member (grep over `src`: nothing), so S6's `sweep_required` refusal cannot reach it, and S5's new token only appears for a read-scope client.
- **#1221 is the owner's bucket policy.** The engine's part is one optional slice, a `doctor` probe (S9, decision D6).
- **Every slice is test-only against accounts.** None needs a cloud account; the unlock helper is the test stand-in that `UnlockHelperTest` already uses.

## 1. Constraints that do not move

1. **The decisions of 2026-12-01 on #798 stand:** profile remove, trash empty and both X-tra exports take the CLI guard (#1013); held deletes take the sweep token (design 4a); a sealed sweep survives a daemon restart; `export-age` is under the same guard and the same sync-root refusal; both exports refuse a directory inside a sync root or mount root, comparing real paths; `profile remove --stop` refuses under a live mount without `--force-mount`; no selective `trash.purge`; `expected_count` is optional on the wire; unmarked recursive deletes stay open.
2. **`require_presence = "off"` changes nothing.** The corpus proves it today and keeps proving it: every new refusal path answers exactly as before under `off`.
3. **The wire is append-only.** New verbs, members and tokens are additive; `contract_level` goes up by one with every additive change and `IpcContractLevelTest` fails a surface change without a `LEVEL_ADDS` entry (`IpcContractLevelTest.kt:19–49`). A level is claimed once and renumbered at a collision; today it is 30 (`DaemonRuntime.kt:1217`), and lane I's I1 claims the next one first.
4. **A guarded command never runs without its proof** (`docs/dev/specs/unlock-helper-protocol.md:144–146`: whatever the helper's code, a command that cannot get a proof is refused, and under `off` the CLI does not call `sign` at all).
5. **Tokens are the cross-repo contract.** A bare token stays bare; a parameterised token stays `<token>: <parameter>` in `error` (`ipc-write-protocol.md` §7). `rate_limited` with `retry_after_ms` is a new parameterised token and is additive.
6. **CI gates:** `check` (every module's tests, `checkModuleEdges`, `sizeRatchet`, Kotlin warnings as errors) and `windows-security` are the required checks. The size baseline only goes down; the four files at zero headroom are named in section 2.7.
7. **The live mount on the build machine serves a production account.** No slice runs anything through it.
8. **The order against lanes E and I is the other plan's.** Where a file of this plan is also in that plan's collision matrix, the later one is cut after the earlier one merges.
9. **The repository is public.** No account name, e-mail address or private repository name in a commit, a PR body or a fixture.

## 2. Ground truth at `e4eca89b`

### 2.1 The presence mechanism (#798, #1013)

- **The gate.** `IpcAuth.Session.gate(verb, line)` (`IpcAuth.kt:126`) runs `checkScope(granted, verb, line) ?: presence?.gate(verb, line)` (`:131`): the scope check first, then the proof. `enum class VerbClass { READ, WRITE, ADMIN }` (`:58`); `VERB_CLASSES` (`:226–255`) puts `hydration.locate`, `hydration.open_read` and `scope.get` (`:233`) in READ, `hydration.unlink`, `hydration.rmdir`, `hydration.cancel` (`:236–237`) in WRITE, `daemon.shutdown`, `auth.logout` and the rest in ADMIN (`:255`); `PRESENCE_DESTRUCTIVE_VERBS = setOf("auth.logout")` (`:278`); an unlisted verb is ADMIN (`classOf`, `:280`).
- **The proofs.** `PresenceProofs.kt` (372 lines, `:app:sync`): `challenge(jsonRequest)` (`:137`), `gate` (`:160`), `enroll` (`:177`); private `checkProof` (`:237`), `checkEntry` (`:245`), `take(nonce)` (`:257`, one use per nonce), `verifyOrInvalid` (`:259`), `loadAnchor` (`:278`), `writeAnchor` (`:285`), `rsaKey` (`:365–368`, `MIN_RSA_BITS = 2048` at `:306`). The companion has what a verifier needs: `message(profile, verb, paramsHash, nonce)` (`:336`), `paramsHash(params)` (`:344`), `canonical(element)` (`:355`), `ANCHOR_FILE = "presence.anchor"` (`:300`), `NONCE_TTL_MS = 60_000` (`:302`), `GUARDED_UNSIGNED = setOf("verb", "presence")` (`:313`).
- **The held deletes today.** `HydrationIpcHandler.kt` (1,073 lines): `dispatch`'s `when (verb)` at `:514`; `"hydration.unlink" ->` at `:650` and `"hydration.rmdir" ->` at `:664`, each marking `sweepMark(request)` before the delete (`:655`, `:670`); `sweepMark` (`:871–875`) reads `request.count("sweep_total", 0, 1..DeleteSweepProgress.SWEEP_TOTAL_MAX)` and calls `deleteSweep?.declared(total)`. `DeleteSweepProgress.kt`: `declared(total)` (`:61`) starts a sweep with a fresh `UUID` unless the same total is live, `completed(total)` (`:77`), `snapshot()` (`:90`), `SWEEP_QUIET_MS = 10 * 60_000` (`:112`). It is built in `DaemonRuntime.kt:480` and reported as `delete_sweep` at `:919–921`. The capability is `SWEEP_PROGRESS_CAPABILITY = "hydration.sweep_progress"` (`StatusHealthJson.kt:118`). `HydrationRequest` has `string` (`:22`), `bool` (`:37`), `count` (`:51`) and `has` (`:59`) and no member access for arrays.
- **The unlock helper client.** `UnlockHelper` (`:app:cli`, 200 lines): `requestLine(secretKind, keyring)` (`:41–45`) builds the `unlock` line; `run(helperPath, secretKind, keyring)` (`:52`) starts the process; `readReply` (`:96`) and `parse` (`:145`) read the answer; `checkConfigured` (`:195`) validates the path. The `sign` op is specified, not implemented: request `{"op":"sign","keyring":"<path>","message":"<base64>"}`, reply `{"signature":"<base64>"}`, the codes of `unlock` and no new one, `invalid_reply` for another shape, `timeout` after 60 s (`unlock-helper-protocol.md:97–149`).
- **The commands to guard.** `ProfileRemoveCommand` (`ProfileCommand.kt:550`; `--stop` `:564`, `--force-pending` `:570`); `TrashPurgeCommand` (`TrashCommand.kt:241`; `--all` `:248`, `--remote` `:258`); `XtraExportCommand` (`XtraCommand.kt:249`) and `XtraExportAgeCommand` (`:451`), both ending in `exportExclusively` (`:616`), which uses `createOwnerOnlyExclusively` (`XtraKeyFiles.kt:48`). The live-mount check exists once: `StaleMountDetector.hasLiveMountForSocket(socketPath)`, called by `daemon stop` (`DaemonCommand.kt:513`) and by nothing else outside the detector.

### 2.2 The read scope (#1119)

Three READ verbs make the daemon call the provider with the profile's credentials: `hydration.locate` (the ids of one request are each a provider call), `hydration.open_read` (a download into the cache) and `scope.get {list_excluded:true}` (a listing of the root, once per 10 s today). Nothing counts them. The precedent for a per-connection limit is `IpcClientSlots.kt` (`:app:sync`): `MAX_PENDING_HANDSHAKES = 4`, `FULL_SCOPE_RESERVE = 4`, `readScopeLimit(maxClients)`, `admission(...)`, with the refusal `too_many_clients` (`:26`); the spec's threat model names it (`ipc-authentication.md` §1a, the "Slots" bullet). `IpcAuth.Session` (`IpcAuth.kt`, about `:100`) holds `scope` and `client` per connection; the gate has the whole request line, so it can count the `ids` of a `locate` without a handler change. No `rate_limited` token exists in main code.

### 2.3 Log lines (#1161)

447 `log.warn` and `log.error` calls under `core/**/src/main`: `:app:sync` 126, `:providers:internxt` 73, `:app:engine-core` 55, `:app:cli` 54, `:app:hydration` 50, `:providers:onedrive` 41, `:app:sync-tracking` 15, `:app:core` 14, `:providers:s3` 7, `:providers:localfs` 7, `:providers:dropbox` 5. The issue counted 58 that mention a path on 2026-11-30; that number was not re-derived, because a template-only grep cannot see which argument is a path (a grep for `{path}`, `{remotePath}`, `{localPath}` and `{name}` inside the template finds none: the sites pass the path as a `{}` argument). What exists already: `RedactingMessageConverter` and `RedactingThrowableConverter` (`RedactingLogConverters.kt:13,17`), which redact at the appender, and `UrlRedaction.redact` (`core/http/UrlRedaction.kt:35`) for URLs. Neither hashes a path.

### 2.4 Sealing (#1195)

The switch and the seal key live in the vault: `CREDENTIAL_SEAL_SECTION = "unidrive:credential-seal"` (`CredentialSealVault.kt:18`), read into `CredentialSeal.current(): CredentialSealKey?` (`KeyedCredentialProtector.kt:63–66`, `:app:core`). `vault seal-credentials on|off` is `VaultSealCredentialsCommand` (`VaultCommand.kt:769`). A start that cannot open the vault goes through `DaemonVaultStart` (`VaultGate.kt:24`) and `Main.openVaultForSealedConfig()` (`Main.kt:327`); the writes that fall back to the platform protector are in `SealAtWrite.kt`. The marker pattern exists: `Vault.kt:38–70` keeps `vault.enc.xtra` beside the vault (`XTRA_MARKER_SUFFIX`, `xtraMarker`, `carriesXtra`, `syncXtraMarker`, written with `createOwnerOnlyFile`). The at-rest protection of #1174 (Linux) is what a locked start falls back to.

### 2.5 The five hardening items (#1046)

| Item | Where | State |
|---|---|---|
| 2, any RSA key of 2048 bits or more is an anchor, no attestation | `PresenceProofs.kt:306`, `:365–368` | owner decision (D3) |
| 5, the token folder's owner is not checked on Windows | `OwnerOnlyGrants.kt:16` ("The owner is not looked at"), against `IpcSocketDir.kt:138` (`OwnerOnly.ownerProblem(dir)`) | no decision needed |
| 9, the age-v1 X-tra header is not authenticated | `AgeV1Strategy.kt:19–34` (the slot is zero-filled, the header ignored) | owner decision (D3) |
| 11a, the import probe writes the key file to a temp file with default permissions | `XtraCommand.kt:345–353` (`Files.createTempFile("xtra-import-", ".key")`) | no decision needed |
| 13, an upload resume keeps key and IV on a head-and-tail fingerprint | `InternxtProvider.kt:1406–1473` (`contentDrifted` `:1457`, "content-fingerprint drift" `:1473`) | owner decision (D3) |

### 2.6 The bucket (#1221)

Infrastructure, by the issue's own words: a Scaleway bucket of the benchmark arena answered LIST and PUT with bogus credentials. The owner checks the bucket policy in every project and closes anonymous access; the agent's part is to re-run the probe afterwards and to see it fail. The engine has a place for a standing check: `DoctorCommand.kt` runs seven numbered checks (`:252, 286, 342, 386, 448, 470, 668`).

### 2.7 Gates and the build machine

- **Zero size headroom** at `e4eca89b`: `HydrationIpcHandler.kt` 1,073, `DaemonRuntime.kt` 1,234, `InternxtProvider.kt` 6,369, `SyncEngine.kt` 5,297. A slice that adds a line to one of them takes a line out first or puts the new code in a new file. **Six lines of headroom** before `Main.kt` (994) needs an entry. Every other file of this plan is under the 1,000-line threshold.
- **The build machine:** 8 cores, 30 GB, about 13 GB free while the mount runs; one test run takes about 5 GB. The other plan allows two runs at a time; Lane S is the third and yields.

## 3. The slices

Every slice is one agent in its own worktree, one branch, one draft PR, and ends with the gate of section 5.3 green. "Stop and report" means: do not widen the slice; leave the branch pushed and say what was found. Section 5 of the #265/#266 plan applies unchanged (set-up, rules, review, PR body); section 5 below lists only what differs.

### Lane S — security

#### S1 — the sealing marker (#1195)

- **Goal.** With sealing on and the vault locked at a start, no credential write falls back to the platform protector. A marker beside the vault says "sealing is on" without opening it.
- **Branch** `fix/1195-seal-marker`.
- **Files:** `Vault.kt` (a marker beside `vault.enc`, on the pattern of `xtraMarker`: present exactly while the vault's seal section says `enabled = true`, written with `createOwnerOnlyFile`); `VaultCommand.kt` (`VaultSealCredentialsCommand` writes it on `on`, removes it on `off`, in the same step as the vault write) and `SealMigration.kt` where it turns sealing on for every profile; `DaemonVaultStart.kt` and `Main.openVaultForSealedConfig()` (a start that finds the marker and holds no seal key takes the locked start, decision D5); `SealAtWrite.kt` (the write path refuses with a typed reason instead of falling back). `Main.kt` has six lines of headroom: the new decision goes into `DaemonVaultStart.kt` or a new file, not into `Main.kt`.
- **Invariants, each a named test:** `with_the_marker_and_a_locked_vault_a_token_refresh_writes_nothing` (a fake protector records every write; none happens); `seal_credentials_on_writes_the_marker_and_off_removes_it`; `the_marker_is_owner_only` (`OwnerOnly.restrictFile(marker) == Unchanged`); `an_install_without_the_marker_keeps_todays_fallback` (the #1174 path); `a_corrupt_marker_never_stops_a_start`.
- **Red checks:** drop the marker check in the start path (test 1 red); skip the `on` write (test 2 red).
- **Not in the slice:** naming the client in the stop line, or anything of #37.

#### S2 — `LogPath` and its guard (#1161, part 1)

- **Goal.** One helper that renders a path for a WARN or ERROR line as a short stable hash, the same for the same path within one install, and a guard test that refuses a new WARN or ERROR call with a path argument.
- **Branch** `feat/1161-log-path-helper`.
- **Files:** new `core/app/core/src/main/kotlin/org/krost/unidrive/io/LogPath.kt`: `of(path): String` and `message(text): String` (the second applies `of` to the roots the engine knows and `UrlRedaction.redact` to the rest). The hash is keyed per install (decision D4): HMAC-SHA256 over the path under a random key that lives owner-only in the config folder and is made on first use; 12 hex characters. The clear path stays available at DEBUG: a converted site logs it at that level beside the WARN.
- **The guard:** a test in `:app:cli` (`LogPathGuardTest`) that scans `core/**/src/main/**` for `log.warn(` and `log.error(` calls whose argument names contain `path`, `name`, `file` or `dir`, against a baseline list of the sites that exist today (the agent measures the list with that grep; the issue's 58 is the order of magnitude). A site not in the baseline and not using `LogPath.` fails the test; the baseline only shrinks (S7 empties it).
- **Invariants:** `the_same_path_hashes_the_same_within_one_install`, `two_installs_hash_differently`, `a_path_never_appears_in_its_hashed_form`, `a_message_loses_its_roots_and_keeps_its_words`, `a_new_warn_with_a_path_argument_fails_the_guard`.
- **Red checks:** a planted `log.warn("x {}", path)` in a main source file of a fixture module (the guard test red); a plain SHA-256 instead of the keyed form (test 2 red).
- **Stop and report if** the baseline has more than about 120 sites, or a module's logging goes through a wrapper the grep cannot see.

#### S3 — two hardening items that need no decision (#1046, items 11a and 5)

- **Goal.** The import probe's temp file is owner-only from its first byte; the token folder's owner is checked on Windows as the socket folder's is.
- **Branch** `fix/1046-probe-file-and-token-folder-owner`.
- **Files:** `XtraCommand.kt:345–353` (the probe file is created with `rw-------` the way `createOwnerOnlyExclusively` does it, deleted in `finally` as today); `OwnerOnlyGrants.kt` (`grantProblem` at `:22`; `windowsGrantProblem` at `:63` and `daclGrantProblem` at `:73` look at the owner, with the accepted owners of `OwnerOnly.windowsOwnerAccepted`: the current user, or Administrators while the process is elevated). Its callers inject the function and stay as they are (`IpcAuth.kt:301–354`, `PresenceProofs.kt:93` and `:289`).
- **Invariants:** `the_import_probe_file_is_owner_only_while_it_exists` (POSIX), `a_probe_failure_removes_the_file`; `a_token_folder_owned_by_another_user_is_refused` (Windows, `windows-security`), `an_elevated_process_makes_a_token_folder_it_can_use` (Windows).
- **Red checks:** create the probe with default permissions (test 1 red); leave `OwnerOnlyGrants.kt` as it is (the Windows tests red).
- **Order:** none; no file of lanes E or I is touched.

#### S4 — the CLI guard (#1013), in two halves

**S4a — the `sign` client and the verifier.**

- **Goal.** The CLI can obtain a presence proof: through the unlock helper's `sign` op, verified against the stored anchor.
- **Branch** `feat/1013-sign-op-client`.
- **Files:** `UnlockHelper.kt` (`sign(helperPath, keyring, message: ByteArray): SignResult`, built as `run` is: the request line of the spec, the same process start, `readReply`, a `parse` for `{"signature": …}`, `invalid_reply` for another shape, `timeout` after 60 s); `PresenceProofs.kt` (one `internal fun verifySignature(anchor, message, signature): Boolean` out of `verifyOrInvalid`, one `internal fun loadAnchor(file: Path): PublicKey?` out of `loadAnchor`; nothing else in the file moves); new `core/app/cli/src/main/kotlin/org/krost/unidrive/cli/CliPresence.kt`: `proofFor(verb, params): Proof`, which under `off` answers null without a call; else loads the anchor from the token folder (`PresenceProofs.ANCHOR_FILE`), makes a fresh nonce with `IpcAuth.randomBytes`, builds the message with `PresenceProofs.message(profile, verb, paramsHash, nonce)`, calls `sign`, verifies against the anchor, and answers the `presence` member; and `attachPresence(endpoint, verb, params)` for the CLI's own guarded IPC request (today `auth.logout`): a `presence.challenge` to the running daemon, then `sign`, then verify, then the member on the request.
- **Invariants:** `a_valid_signature_is_returned_as_a_proof`, `a_declined_helper_refuses_with_its_code`, `an_invalid_signature_is_refused`, `policy_off_never_calls_the_helper`, `the_message_is_the_daemon_s_format_for_the_verb_and_params`, `the_same_proof_is_refused_a_second_time_by_the_daemon` (a challenge nonce is one use). The helper is the stand-in script of `UnlockHelperTest`, extended to answer `sign`.
- **Red checks:** skip the verification (test 3 red); use a fixed nonce (test 5 red).
- **Order:** the `PresenceProofs.kt` edit merges before E5's branch is cut.

**S4b — the four commands, the two export rules, the live-mount check.**

- **Goal.** `profile remove`, `trash purge --remote --all`, `xtra export-key` and `xtra export-age` run only with a proof that binds their parameters; both exports refuse a directory inside a sync root or mount root; `profile remove --stop` refuses under a live mount without `--force-mount`.
- **Branch** `feat/1013-guarded-commands`, cut after S4a merges.
- **Files:** `ProfileCommand.kt` (`ProfileRemoveCommand`: the proof over `profile`, `keep_data`, `force_pending`, `force_mount`; a new `--force-mount` option; the refusal `mount_live` when `StaleMountDetector.hasLiveMountForSocket(IpcServer.defaultSocketPath(profile))` and the flag is absent); `TrashCommand.kt` (`TrashPurgeCommand` with `--remote --all`: lists first, the proof over `expected_count`); `XtraCommand.kt` (both exports: the proof over `directory` and `algorithm`; the refusal `inside_sync_root` when `directory.toRealPath()` lies under the real path of any profile's sync root or mount root).
- **Invariants:** `profile_remove_refuses_without_a_proof`, `profile_remove_runs_with_a_proof_for_its_own_flags`, `a_proof_for_other_flags_does_not_count` (`keep_data: true` against `false`), `profile_remove_stop_refuses_under_a_live_mount` and `force_mount_needs_its_own_proof`, `export_refuses_a_directory_inside_a_sync_root`, `export_refuses_a_symlinked_directory_inside_a_sync_root`, `trash_purge_sends_the_count_it_showed`, `policy_off_keeps_every_command_as_it_was`.
- **Red checks:** remove the guard call from `profile remove` (test 1 red); compare paths without `toRealPath()` (the symlink test red).
- **No IPC change, no level.** The refusals are CLI lines and exit codes: `presence_declined`, `presence_unavailable`, `inside_sync_root`, `mount_live`.
- **Stop and report if** a fifth command turns out to delete or export without the guard (`xtra forget`, `vault change-passphrase`, which the note leaves for later: report, do not guard).

#### S5 — the read-scope budget (#1119)

- **Goal.** A read-scope token cannot make the daemon call the provider without bound. Per connection and per token (decision D2): a number of `locate` ids per minute, a number of `open_read` per minute, and the 10 s that `scope.get {list_excluded: true}` has today. Past the budget the reply is `{"ok":false,"error":"rate_limited","retry_after_ms":N}`. A full-scope client is not affected.
- **Branch** `feat/1119-read-scope-budget`.
- **Files:** new `core/app/daemon/src/main/kotlin/org/krost/unidrive/sync/IpcReadBudget.kt` (the counters and the windows, on the pattern of `IpcClientSlots.kt`: pure functions over a clock, testable without a socket); `IpcAuth.kt` (`Session.gate` calls the budget after `checkScope` and before the presence gate, only when `scope == READ`; it counts the `ids` of a `locate` from the request line); the corpus (a refusal row), `ipc-authentication.md` §1a (a "Budget" bullet beside "Slots") and §4.
- **Invariants:** `a_read_scope_client_past_the_locate_budget_is_refused_with_rate_limited`, `a_read_scope_client_past_the_open_read_budget_is_refused`, `a_full_scope_client_is_not_affected`, `the_budget_is_per_connection`, `scope_get_keeps_its_ten_seconds`, `policy_off_and_the_budget_leave_every_other_verb_untouched`.
- **Red checks:** remove the budget call (tests 1 and 2 red); count per daemon instead of per connection (test 4 red).
- **Contract:** additive (a token); `LEVEL_ADDS` one entry, after I1's.
- **Order:** after I1 merges (the level), before E5's branch is cut (the file moves).

#### S6 — the held-delete sweep token (#798)

- **Goal.** The release of held deletes is bound to the user's approval at the component that deletes: one guarded `deletes.sweep_begin` over a count and a hash of the item list; each `hydration.unlink` and `hydration.rmdir` then carries `sweep_id` and must match an approved item exactly, flags included. Ordinary deletes stay unguarded.
- **Branch** `feat/798-held-delete-sweep-token`, already cut at `e4eca89b` (`.wt/p3-798-sweep`); do not cut it again.
- **The wire** (design note §4a, with the decisions of 2026-12-01): `deletes.sweep_begin {count, items_hash, presence}` → `{"ok":true,"sweep_id":"…"}` (ADMIN class, in `PRESENCE_DESTRUCTIVE_VERBS`; the proof binds `count` and `items_hash`); `deletes.sweep_add {sweep_id, items:[{op, path, recursive, discard_local, permanent}…]}` (WRITE class, unguarded; pages of the list; sealed when `count` items have arrived and their hash equals `items_hash`, the hash being SHA-256 over `PresenceProofs.canonical` of each item, one per line, in order); `deletes.sweep_cancel {sweep_id}` (unguarded, it can only reduce). Each delete with `sweep_id` runs only if the sweep is sealed and an unspent item matches `op`, `path` and every flag; otherwise `sweep_item_unknown`, nothing deleted. A spent item sent again answers `{"ok":true,"spent":true}` without running. A failed item stays owed. A marked delete without `sweep_id` answers `sweep_required` under `destructive`, and works as today under `off`. Errors: `sweep_mismatch`, `sweep_unknown`, `sweep_not_sealed`, `sweep_item_unknown`, `sweep_required`, `invalid_items`, `invalid_count`.
- **The sweep survives a restart** (decision of 2026-12-01 on Q7): the sealed sweep is written owner-only in the profile folder, in one `OwnerOnlyAtomicWrite.replace`, only once sealed, with its items, their spent flags and its quiet expiry (`DeleteSweepProgress.SWEEP_QUIET_MS`); it is loaded at the daemon's start; `sweep_cancel` and the expiry remove it. An unsealed sweep is never written. A stored sweep resumes without a second prompt.
- **Files:** new `core/app/hydration/src/main/kotlin/org/krost/unidrive/hydration/DeleteSweepAuthorizations.kt` (the state machine over a clock: begin, add, seal, take an item, mark spent, expire; persistence behind two functions); `HydrationIpcHandler.kt` (the three verbs, and `sweep_id` beside `sweepMark` at `:650–679` and `:871`; the file is at zero headroom, so the verb bodies live in the new file and the arms shrink or stay); `DeleteSweepProgress.kt` (`declared` takes the begin's id instead of a fresh `UUID`); `IpcAuth.kt` (the verb classes and the destructive table); `DaemonRuntime.kt:480–484` (where `DeleteSweepProgress` is built and handed to `HydrationIpcHandler`; the file is at zero headroom, so the construction of the sweep handler goes behind one call into the new file); `StatusHealthJson.kt` (the capability `deletes.sweep_guard`); the corpus (the session `presence-delete-sweep.ndjson` of the note's §5); `ipc-write-protocol.md` (sections 3, 4 and 5), `ipc-authentication.md` §4a, and the design note (section 6 marked decided; 4a step 6 reworded for the restart).
- **Invariants** (the note's §5 table, one test each): `destructive_table_lists_the_new_verbs_as_admin`, `a_sweep_is_usable_once_sealed_and_hash_checked`, `sweep_rejects_deletes_before_seal`, `sweep_mismatch_drops_sweep`, `sweep_refuses_unlisted_path`, `sweep_refuses_item_with_other_flags`, `a_spent_item_is_not_deleted_twice`, `a_failed_item_stays_owed_and_retries`, `delete_sweep_status_uses_the_begin_s_id_and_count`, `ordinary_deletes_need_no_proof_under_destructive`, `a_marked_delete_without_sweep_id_is_sweep_required_under_destructive`, `a_sealed_sweep_survives_a_daemon_restart`, `an_unsealed_sweep_is_never_written`, `an_expired_sweep_answers_sweep_unknown`.
- **Red checks:** match on `path` alone (the flags test red); write the file before sealing (that test red); skip the `off` branch (the corpus red).
- **Contract:** level +1 after S5; capability `deletes.sweep_guard`.
- **Order:** after I6b and E5 merge (decision D1), so the three verbs are typed from their first commit and live in `:app:daemon` from their first commit.

#### S7 — the log paths, call site by call site (#1161, part 2)

- **Goal.** Every WARN and ERROR line that names a path names it as `LogPath.of`, the clear path beside it at DEBUG, and S2's baseline is empty.
- **Branches:** one per module group, so that each is a small mechanical PR: `fix/1161-log-paths-cli`, `…-hydration`, `…-engine-core`, `…-providers`, `…-sync` (the last after E2 merges, because `SyncEngine.kt` is E1 and E2's file and has zero headroom).
- **Files:** the baseline of S2. `CliProgressReporter.onWarning` writes to stderr and is in the `cli` group.
- **Invariants:** per group, its part of the baseline is gone (`no_warn_or_error_logs_a_path_in_clear`, the baseline list of S2 now empty); the debug line beside each converted one (`the_clear_path_is_still_logged_at_debug`).
- **Red check:** revert one converted site (the guard red).

#### S8 — the three hardening decisions (#1046, items 2, 9 and 13)

Three one-file changes, each after its decision (D3), each its own branch: `fix/1046-anchor-attestation` (item 2: either the documented limit stays and the class comment says it in one more sentence, or an attestation step is added to `presence.enroll`), `fix/1046-age-header` (item 9: bind the header to the seal or record it as accepted), `fix/1043-resume-fingerprint` (item 13: a whole-file fingerprint at resume, or the head-and-tail kept with the reason recorded). One named test per outcome.

#### S9 — `doctor`: a bucket that answers without credentials (#1221, optional, decision D6)

- **Goal.** `unidrive doctor` of an S3 profile says when its bucket answers a listing or a location request with no credentials at all.
- **Branch** `feat/1221-doctor-anonymous-bucket`.
- **Files:** `DoctorCommand.kt` (an eighth check, `Check 8 — Bucket exposure`), the S3 provider's API (one request with empty credentials; a 200 is the finding, a 403 is the clean answer, anything else "not checked").
- **Invariants:** `an_anonymous_bucket_is_reported`, `a_closed_bucket_is_clean`, `a_bucket_that_cannot_be_reached_says_not_checked`, `doctor_never_writes`.
- **Not this slice:** the owner's bucket policy. The issue's own checklist stays the owner's; after the fix the agent re-runs the read-only probe of the issue and records that it fails.

## 4. Order and parallelism

Lanes E and I of the #265/#266 plan take two build slots. Lane S takes a slot only when fewer than two test runs are going; an S slice that cannot get a slot waits rather than slowing a run of E or I.

| Wave | Lane S | Needs first | Why this order |
|---|---|---|---|
| 1 | S1, S2, S3 | nothing | disjoint from each other and from E1 and I1: `Vault.kt`, `VaultCommand.kt`, `DaemonVaultStart.kt`, `SealAtWrite.kt`; new `LogPath.kt` and a test; `XtraCommand.kt` and `OwnerOnlyGrants.kt` |
| 2 | S4a, then S4b | S4a before S4b | `PresenceProofs.kt` gets two `internal` functions before E5's branch is cut; the commands are `:app:cli` only |
| 3 | S5 | I1 merged | the level after I1's; `IpcAuth.kt` before E5's branch is cut |
| 4 | S7 (`cli`, `hydration`, `engine-core`, `providers` groups) | S2 merged | mechanical; no file of E or I except `SyncEngine.kt`, which waits |
| 5 | S6 | I6b and E5 merged | typed from the first commit, in `:app:daemon` from the first commit |
| 6 | S7 (`sync` group), S8, S9 | E2 merged (S7 `sync`); D3 (S8); D6 (S9) | the rest |

**Collision matrix** (the files two slices edit; the later one is cut after the earlier one merges):

| File | Edited by | Order |
|---|---|---|
| `IpcAuth.kt` | S5 (the budget in the gate), E5 (the move), I4, S6 (in `:app:daemon` by then) | S5, E5, I4, S6 |
| `PresenceProofs.kt` | S4a (two `internal` functions), I3 (`statusJson`), E5 (the move), I4 | S4a, E5, I3, I4 |
| `HydrationIpcHandler.kt` | I1, I2, I5, I6b, S6 | I1, I2, I5, I6b, S6 |
| `DaemonRuntime.kt` | I1 (the constant), E4, I3, E7, the #37 slice of the ready-for-development run (`fix/37-log-leftovers`, the shutdown line), S6 (`:480–484`, the sweep handler) | I1, E4, I3, E7, #37, S6 |
| `XtraCommand.kt` | S3 (the probe file), S4b (the exports) | S3, S4b |
| `VaultCommand.kt`, `Vault.kt`, `DaemonVaultStart.kt`, `SealAtWrite.kt` | S1 only | — |
| `DeleteSweepProgress.kt` | S6 only | — |
| `core/config/size-ratchet/baseline.txt` | every slice of every lane | after each merge, the next slice merges `main` and keeps the merged tree's values |
| `IpcContractLevelTest.kt`, the corpus | I1 (the level), S5, S6, I2–I6 | I1, S5, then S6 |

**Merging:** one PR at a time, merge commit, `main` green after each. After a merge the next slice of each lane merges `main` before it continues.

## 5. How an agent works a slice

Section 5 of `ipc-model-and-engine-split-dev-plan.md` applies unchanged (worktree under `.wt/<slice-id>`, first push with the first green test, one named test per invariant, the gate, a second agent's review pinned to the head, the PR body). What differs here:

- **No account.** No slice signs in to a provider. The unlock helper in the tests is the stand-in script of `UnlockHelperTest`; the daemon in the tests is the one `IpcContractCorpusTest` drives.
- **A decision that is open (section 9) stops its slice before the first edit,** not in the middle: S5 needs D2, S8 needs D3, S9 needs D6, S1 needs D5.
- **The design note is the spec of S6:** `docs/dev/specs/presence-destructive-verbs-design.md`, sections 4a and 5, with the decisions of 2026-12-01 on #798 in place of its open questions.
- **Build slots are shared with the ready-for-development run.** That run keeps two test runs at a time and serialises a full `check` through `flock .wt/gradle-lane.lock`; an agent of this lane takes the same lock for a full `check` and starts no test run while two are going.
- **A refusal path proves `off` first:** every test class of S4, S5 and S6 starts with the test that shows the verb or command answering exactly as before under `require_presence = "off"`.

## 6. The clients

- **The Windows client** (its own repository and tracker): its helper implements `sign` already, as the design note records from that session (not checked from here). It moves `profile remove`, `trash purge --remote --all`, `export-key` and `export-age` to the guard once S4b is in, and implements the sweep flow of §4a once S6 is in: `sweep_begin` when the user releases the hold, `sweep_add` pages, then the journal's deletes with `sweep_id`; on `sweep_unknown` a new `sweep_begin` over what is owed.
- **The Linux mount** (`unidrive-mount-linux` at `1cf5b06`): sends no `sweep_total` and no `presence`; it reads a bare token and a `<token>: <parameter>` exactly. `rate_limited` can reach it only if it ever connects with the read token, which it does not (full scope). Nothing to change.
- **The Android app:** none of these slices changes a surface it uses.

## 7. Risk register

Each row names the test that enforces the invariant. If that test is removed or loosened, the invariant regresses silently.

| Risk | Invariant | Enforced by |
|---|---|---|
| A locked start with sealing on writes an unsealed token | no credential write without the seal key while the marker stands | `with_the_marker_and_a_locked_vault_a_token_refresh_writes_nothing` (S1) |
| A user without the helper cannot remove a profile at all | `off` keeps every command as it was | `policy_off_keeps_every_command_as_it_was` (S4b) |
| A guard runs on a signature nobody verified | the signature is verified against the stored anchor | `an_invalid_signature_is_refused` (S4a) |
| A proof for one command's flags authorises others | `params_hash` binds the flags | `a_proof_for_other_flags_does_not_count` (S4b) |
| A symlinked export directory passes | real paths are compared | `export_refuses_a_symlinked_directory_inside_a_sync_root` (S4b) |
| The read budget throttles the mount or a full-scope client | only `scope == READ` is counted | `a_full_scope_client_is_not_affected` (S5) |
| A held delete runs on a path alone | op, path and every flag match | `sweep_refuses_item_with_other_flags` (S6) |
| An unapproved list is deleted after a restart | only a sealed sweep is stored, and only what it holds runs | `an_unsealed_sweep_is_never_written`, `sweep_refuses_unlisted_path` (S6) |
| A lost ok reply deletes a file twice | a spent item is not run again | `a_spent_item_is_not_deleted_twice` (S6) |
| A new WARN names a path again | the guard baseline only shrinks | `a_new_warn_with_a_path_argument_fails_the_guard` (2, S7) |
| A path hash can be reversed from the log | keyed per install | `two_installs_hash_differently` (S2) |
| A surface change without a level | `LEVEL_ADDS` and the constant agree | `IpcContractLevelTest` (S5, S6) |
| A grower slips past the size baseline | baseline only down | `sizeRatchet` against the base (every PR) |
| Three lanes exhaust the machine | Lane S yields its slot | the wave table (section 4) |

## 8. Definition of done

- **#1195:** with the marker and a locked vault, no credential write happens (test); `on` and `off` keep the marker true to the vault (tests); the #1174 fallback is unchanged without the marker (test).
- **#1161:** the guard baseline is empty; no WARN or ERROR in main code passes a path argument unhashed (test); the clear path is DEBUG beside each converted line.
- **#1046:** the probe file is owner-only; the token folder's owner is checked on Windows; the three decisions are recorded on the issue and, where "change", done with a test each.
- **#1013:** the four commands refuse without a proof and run with one for their own parameters; both exports refuse a sync root by real path; `profile remove --stop` refuses under a live mount; `off` is unchanged. The issue closes; the Windows client's half stays in its repo.
- **#1119:** a read-scope client past the budget is refused with `rate_limited` and `retry_after_ms`; a full-scope client is untouched; the spec names the rule; the corpus has the refusal.
- **#798:** the sweep token is on the wire as designed, the sealed sweep survives a restart, `off` is unchanged, the design note's section 6 is marked decided; the issue closes with its client half in the Windows client's tracker.
- **#1221:** the owner's bucket policy is closed (the issue's checklist); with D6 yes, `doctor` reports an anonymous bucket.

## 9. Decisions for the owner before the start

- **D1. When the sweep token is built.** Its branch exists and waits for a lane. Recommended: after I6b and E5 of the #265/#266 plan, so that it is typed from its first commit and never moved. The other run's rule is to start it when a lane frees; if it starts before I6b, it is hand-built first and retyped by I5 and I6, which costs a second pass and changes nothing for the client.
- **D2. The read-scope budget.** Recommended: option 2 of the issue, per connection and per token, in the gate. The numbers are the owner's: the order of 600 `locate` ids a minute and 30 `open_read` a minute, beside the 10 s that `scope.get` has.
- **D3. The three hardening items of #1046.** Item 2: attestation for the anchor, or the documented limit. Item 9: bind the age header to the seal, or record it as accepted (no consequence was found). Item 13: a whole-file fingerprint at resume, or the head-and-tail kept. Recommendations: 2 documented, 9 accepted, 13 whole-file if its cost at resume is under a second on a 2 GB file (to measure in the slice).
- **D4. The path hash.** Recommended: keyed per install, 12 hex characters, the key owner-only in the config folder. The alternative, a plain SHA-256 prefix, lets anyone who knows a path confirm it from a log.
- **D5. A start with the marker and no seal key.** Recommended: the locked start of today (`DaemonVaultStart.Locked`), which waits for `vault.unlock` over IPC and never blocks on a prompt; credential writes are refused until then. The alternative is a start that refuses credential writes but serves reads.
- **D6. The `doctor` probe for an anonymous bucket.** Recommended: yes; it turns a one-time finding into a standing check for every S3 user. The owner's bucket policy is the issue's own checklist either way.
- **D7. A third lane on the build machine.** Recommended: yes, with the yield rule of section 4.

## Appendix A — commands

From `core/` (the wrapper is `core/gradlew`; the repository root has no build):

```
./gradlew :app:cli:test --tests 'org.krost.unidrive.cli.SomeTest' -PnoCoverage --offline
./gradlew :app:sync:test --tests '*IpcAuthServerTest*' --tests '*PresenceProofsTest*' -PnoCoverage --offline
./gradlew :app:cli:test --tests '*IpcContractCorpusTest*' --tests '*IpcContractLevelTest*' -PnoCoverage
./gradlew checkModuleEdges sizeRatchet -PsizeRatchetBase=origin/main
./gradlew sizeRatchetLower                                                # after a file shrank
./gradlew :app:cli:detekt                                                 # manual
./gradlew check -PnoCoverage                                              # once, alone
```

The guard grep of S2 (from the repository root, at the baseline commit):

```
git grep -n -E 'log\.(warn|error)\(' origin/main -- 'core/**/src/main/**' | grep -i -E '\b(path|remotePath|localPath|name|file|dir)\b' | wc -l
```

## Appendix B — how this was measured

Read-only, at `e4eca89b`: the gate, the verb classes and the proof class of `:app:sync`; the delete arms and the sweep mark of `HydrationIpcHandler.kt`; `DeleteSweepProgress.kt`; the unlock-helper client and the protocol note; the four commands and their options; `IpcClientSlots.kt` and the threat model of `ipc-authentication.md`; a count of the WARN and ERROR calls per module; the seal section, the seal command and the X-tra marker of `Vault.kt`; the five anchors of #1046; the checks of `DoctorCommand.kt`; the size baseline against every file of section 2.7; `git grep` over `unidrive-mount-linux` at `1cf5b06`. The issues were read on 2026-12-01 after the triage of that day; the decisions of the maintainer questionnaire are on #798 and #1013. Nothing was built or run.
