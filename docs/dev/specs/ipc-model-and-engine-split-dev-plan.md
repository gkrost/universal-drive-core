# Dev plan: typed IPC model (#266) and the engine split (#265)

> **Status (2026-12-30): lanes I and E are done.** Lane I (#266, closed 2026-12-10): I1 #1224, I2 #1267, I3 #1246, I4 #1316, I5 #1307, I6a #1266, I6b #1313, I7 #1318, all merged. Lane E (#265): E1 #1223, E2 #1397, E3 #1492 and E4 #1684 merged: a mount daemon builds no `SyncEngine`. E5 #1702 merged as well: the daemon infrastructure is in `:app:daemon`, which also depends on `:app:ipc-model`, and `:app:sync` depends on it (`SyncConfig`, `SyncEngine` and `IpcProgressReporter` use moved classes, which section 2.2 did not see). E5's invariant `the_android_substitutions_still_resolve` holds, read in the Android app's Gradle settings on 2026-12-29: the substitutions name the same modules as before, `includeBuild` resolves `:app:sync`'s dependency on `:app:daemon` inside the engine build, and no app source names a moved class. Since #1725 both ratchets take a moved entry for a move, so the later lanes' moves need no `baseline-raise` label. E6 #1729 merged: no hydration test drives the mirror engine. E7 #1736 merged: the hydration tests run on the core host only, without `:app:sync`, and `checkModuleEdges` refuses that test edge. For it `mountCoreHost` moved from `:app:sync` to `:app:engine-core` with what it needs (`ExcludePatterns` and its matcher `ExcludeGlob`, `LocalRootQuestions`, `XdgLocaleDirAliases`, `safeResolveLocal`, the settings line), which the text of E7 below did not see; the packages stay. E8: the size baseline is lowered, except for `HydrationImpl.kt`, `StateDatabase.kt`, `SyncEngine.kt`, `Reconciler.kt` and `LocalScanner.kt`, which open work changes, and the ADR and the daemon design are current; `SyncEngine`'s constructor is unchanged (D1). The text below is the plan as written on 2026-12-01.
>
> Plan of 2026-12-01, for review. Measured at `origin/main` `c8a20563` (2026-12-01); `main` has since taken #1215 and #1217 (the mount's mkdir retry and the provider's rename retry, both in `HydrationImpl.kt`, +73 lines; its size baseline 4245 → 4316), so line numbers in that one file may be a few off. Nothing in the code has been changed for this plan.

Two issues from the architecture review of 2026-10-31, both P2 and `ready for development`, both decided by the owner on 2026-11-21 (questionnaire index #870):

- **#266** — the daemon's wire contract is hand-concatenated JSON, and `error` mixes stable tokens with free exception text. Decided: typed DTOs in `:app:ipc-model` (option B), verb by verb.
- **#265** — every daemon builds the mirror engine as its `MountHost`, and the daemon infrastructure lives in `:app:sync`. Decided: the full engine split (option A), in several PRs.

This plan is for coding agents working in parallel. It gives the slices, what each touches, the tests that pin it, the order, and the places where two agents would collide. Section 9 lists what the owner decides before the start.

## 0. Summary

- **Two lanes, at most two heavy builds at a time.** Lane E (engine split, 8 slices) and Lane I (typed IPC, 7 slices) start together on disjoint files and meet at `DaemonRuntime.kt`, which both rewrite. Lane E goes first there; Lane I's `daemon.status` slice waits for it.
- **16 PRs in this repository, every one green on its own, plus one small PR in the Windows client.** No PR changes behaviour on the wire or on disk, except one: I1 moves free provider text from `error` to a new `message` member. That one is transparent to all three clients (section 2.4) and ships with a contract-level bump and a capability.
- **`SyncEngine`'s public constructor does not change** in this plan. The Android app builds it directly through a composite build, and so do 96 + 72 + 11 test files.
- **The mount test suite runs on both hosts before the switch.** A test factory (E3) lets the same 1,256 hydration tests run against the bare core host and against `SyncEngine`; the daemon switches in E4 only after both are green.
- **Packages stay where they are when classes move modules.** `IpcServer`, `IpcAuth`, `ProcessLock`, `ProfileMode` and the rest keep `org.krost.unidrive.sync` (the precedent is `StateDatabase`), so no import changes anywhere, and the Android substitutions keep working.
- **Two things outside this repo:** the Windows client refreshes its vendored corpus after I1, and the Android composite build points at a path that no longer exists (decision D5).

## 1. Constraints that do not move

1. **Module names are stable** (`docs/adr/core-app-contract.md`, Consequences): `:app:sync` and `:app:engine-core` are not renamed. A new module is additive. Classes that move keep their package.
2. **`SyncEngine`'s constructor is a published surface.** It has 50 parameters (`SyncEngine.kt:60–216`) and is built by `SyncCommand.kt:558`, by the Android app, by 96 `:app:sync` test files, 72 `:app:hydration` test files (92 sites) and 11 `:app:cli` test files, and subclassed by `RecordingEngine` (cli test helper, 7 users).
3. **The extraction changes no behaviour** (`docs/adr/independent-profiles.md`, Decision). A mount daemon keeps exactly what it has today: the same guard budgets, the same ignore rules, the same trash and backups namespace refresh, the same cache layout.
4. **The wire is append-only.** `protocol_version` stays 2; `contract_level` goes up by one with every additive change and `IpcContractLevelTest` fails any surface change without a new `LEVEL_ADDS` entry (`IpcContractLevelTest.kt:19–49`). A pure retype is level-neutral.
5. **Tokens are the cross-repo contract** (`docs/dev/specs/ipc-write-protocol.md` §7): a bare token stays bare, a parameterised token stays `<token>: <parameter>` in `error`. Section 2.4 says why.
6. **CI gates** (section 2.3): `check` (all module tests, `checkModuleEdges`, `sizeRatchet`, Kotlin warnings as errors) and `windows-security` (a fixed test-class list) are the required checks. The size baseline only goes down.
7. **The live mount on the build machine serves a production account.** No slice runs create, delete or burst tests through it; the smoke test of E4 uses a scratch `localfs` profile (section 3, E4).

## 2. Ground truth at `c8a20563`

### 2.1 The wire (#266)

**What exists.** `:app:ipc-model` (PR #1138, merged 2026-11-30; package `org.krost.unidrive.ipc`): `IpcWire` (`Json { encodeDefaults = false; explicitNulls = true; ignoreUnknownKeys = true }`, the line finished by the shared `ndjsonLine` escaper), `OkReply`, `ErrorReply(ok, error)`, `MkdirReply`, `StatReply` + `ListEntry`, `LocateReply`. Eleven tests, among them byte-for-byte round trips of the corpus lines. Its only dependent is `:app:hydration`; `:app:cli` and `:app:sync` do not see it yet.

**Encoding rules the DTOs must keep** (`IpcWire.kt:7–21`): fields in declaration order; a property without a default is always written (null as `null`); a property with a default is written only when it differs; `@EncodeDefault` for the constant `ok`. A nullable property with `= null` is *omitted*, which is the one way a DTO can differ from a hand-built line.

**Hand-built wire output left** (`"""{` templates in main code; client-to-daemon request lines and provider HTTP bodies are out of scope):

| Where | Count | What |
|---|---|---|
| `HydrationIpcHandler.kt` | 31 | small ok replies (last_synced, matches_local, open_read, open_write + served tail, cancel, handle_status, parent_gone resolve head, refuse_name head), refusals (`create_failed`, `not_empty`), and 14 event templates (`serialiseHydrationEvent`, `:993–1051`) |
| `:app:hydration`, other files | 7 | `ListEntryWire` (list and view.page envelopes), `AsyncOpenReads` 3, `NfcSpellingWins` 1, `HydrationEventStream` 2 |
| `:app:cli` handlers | 78 | Vault 14, Refresh 9 (5 of them `refresh.done` events), Pause 6, TrashRestore 4, Share 4, Metrics 4, Ignore / History / Enumerate / AuthLogout 3 each, AuthLogin / AuthCheck / TrashList 2 each, Scope, PreProviderIpc, QuotaSnapshotMonitor 1 each, DaemonRuntime 4 |
| `daemon.status` | — | one `JsonMembers` chain of about 40 members (`DaemonRuntime.kt:868–941`), each a pre-rendered fragment from about 15 builders (`StatusHealthJson`, `EnumerationStatusJson`, `AuthStatus`, `QuotaSnapshotMonitor`, `IpcLimitsJson`, `DownloadStallStatus`, `DeleteSweepProgress`, `DeadLiveGauge`, `PresenceProofs.statusJson`, `PauseState.toJson` …), plus `LockedDaemonStatus.kt` |
| `:app:sync` | 25 | `PresenceProofs` 13, `IpcAuth` 6, `IpcServer` 5, `IpcClientSlots` 1, `IpcSyncFanOut` 1 |
| `:app:engine-core` | 1 | `DeadLiveGauge.statusJson` |

**The error model.** `HydrationError` (`HydrationError.kt`) is sealed and not serialisable; its `message` *is* the wire text. Ten subtypes are bare tokens (`not_found`, `unknown_path`, `busy` is not among them), ten are `"<token>: <payload>"`, and `Generic(message)` is free text. Its companion holds 21 `*_TOKEN` constants: the de-facto registry, but not an enumerated one. `Generic(` has 44 construction sites in `:app:hydration` main: 37 in `HydrationImpl.kt` (about 15 pass `e.message`, about 20 pass fixed sentences such as `"upload failed"`, 11 pass a stable token: `busy` ×8, `path_is_file` ×2, `path_is_folder`), 2 in `MountEngine.kt` (`invalid_local_path`, `local_file_unreadable`), 2 in `Hydration.kt` (`not_supported`), 1 each in `DownloadFailures.kt`, `ConnectionHandles.kt` (`too_many_handles`) and `AsyncOpenReads.kt`. **16 of the 44 pass a stable token disguised as free text.**

**Token and message already split in three places**: `refresh.done` (`busy` / `provider_error` / `engine_guard` / `shutdown` + `message`), `handler_threw` (`message` only for full-scope connections, `IpcServer.kt:719–728`), and the trash and share handlers (`provider_error` + redacted `message`). I1 generalises that shape.

**The corpus.** `core/app/cli/src/test/resources/ipc-contract/`: 60 verb fixtures, `auth/` 4, `cli/` 3, `connection/` 1, `events/` 22, `sessions/` 24. `IpcContractCorpusTest` (2,583 lines) replays each request against a live system and compares parsed JSON (key sets, values, types; volatile fields by type only). Bytes are pinned only for the typed and the hand-built hydration verb lists (`IpcContractCorpusTest.kt:188–208`). There is no recorder: a fixture is edited or added by hand and the test then verifies it.

### 2.2 The engine (#265)

**`SyncEngine`** (`core/app/sync/src/main/kotlin/org/krost/unidrive/sync/SyncEngine.kt`, 5,297 lines) is `) : MountHost, EnumerationEntryPoint` (`:217`). Of its 50 constructor parameters a mount daemon needs about 15 (provider, db, syncPaths, verifyIntegrity, providerId, bandwidth, transfer override, audit log, bulk reap guard, cache root and key, mount ignore, invalidation sink, upload-in-flight, enumeration tracker, the trash / view / backups namespaces, case folding); about 33 are mirror-only. Its `init` (`:297–305`) does four things: two are mirror-only (`placeholder.fileInTheWayGuard`, `placeholder.onFileKeptAside`), two are shared (**`trashNamespace.refresh(db)` and `backupsNamespace.refresh(db)`**: a mount daemon loses its trash and backups roots without them).

**The seam is one property.** `interface MountHost { val mountWiring: MountWiring }` (`:app:engine-core`, `MountWiring.kt:73–75`), and `MountEngine.over(host) = host.mountWiring.frontEnd { MountEngine(it) }` (`MountEngine.kt:2383`). `:app:hydration` main code never touches `SyncEngine`; it reads `wiring.provider`, `db`, `guard`, `gather`, `enumeration` (×9), `cachePathOf` (×3), `options`, `auditLog`, `onTransferProgress`, `uploadInFlight`, `log`.

**An `EngineCoreHost` is about 250–400 lines of code `SyncEngine` already has**: `providerMetadata` and the effective budget (`:435–446`), the guard (`:443–474`), `uploadIgnore` (`:316–348`), `remoteGather` (`:560`), `enumeration` (`:596–607`), `caseFolds` (`:493`), `resolveCachePath` and the cache-layout statics (`:793`, `:5254–5298`), the `mountWiring` block (`:619–647`), and the two namespace refreshes.

**Hidden coupling that decides the order of the first slices:**
- `SyncEngine.hydrationCacheRoot` calls `IpcServer.canonicalDiskName(…, IpcServer.diskNameDirectory())` (`SyncEngine.kt:5263`, `:5269`): the cache layout and the socket naming share one rule, and it lives in the IPC server that moves out of `:app:sync`. It goes to `:app:engine-core` first (E1).
- `uploadIgnore` needs the `ignore/` package (2,337 lines in `:app:sync`) and the guard needs `SyncConfig.DEFAULT_EXCLUDE_PATTERNS` (`SyncConfig.kt:745`): neither is reachable from `:app:engine-core` today (E1).
- The guard takes `ignore = uploadIgnore` (`:461`) while `uploadIgnore` takes `transfers = { guard.ruleFileTransfers }` (`:334`): the property order must be kept or made explicit in the host.
- `DaemonRuntime` hands the *same* namespace instances to the engine and to the read-only trash provider (`DaemonRuntime.kt:339–351`): the host takes them injected, it never builds its own.
- `syncRoot` is passed as `MountWiring.Options.localRoot` (`:627`), so a profile converted from mirror keeps its bytes there: a mount daemon must pass the profile's sync root exactly as today.

**`DaemonRuntime`** (`:app:cli`, 1,234 lines) builds the engine at `:384–413` for every profile and hangs the mount off it at `:418`. After that it uses the instance for: `mountWiring` (`:765`, scope verbs), `uploadIgnore` (`:769`, `:900`, `:946`), a companion constant (`:527`), and `RefreshRpcHandler` (`:507–517`), whose `engine.syncOnce` (`RefreshRpcHandler.kt:152`) is the one mirror call a daemon makes, and a mount profile never reaches it. `mountClientConnected = { profileMode == ProfileMode.MOUNT }` (`:513`) is a mode test that has been misnamed since the U4 cutover.

**Module edges** (`core/build.gradle.kts:868–935`): providers and `:app:engine-core` and `:app:ipc-model` depend on `:app:core` only; `:app:hydration` and `:app:sync` do not depend on each other in main; there is exactly one test-scope rule, `:app:sync (test) ↛ :app:hydration` (`:907–908`). Nothing forbids `:app:hydration (test) → :app:sync` yet: that edge is `testImplementation(project(":app:sync"))` in `hydration/build.gradle.kts`, and it is what step 4 of the issue removes.

**The daemon infrastructure in `:app:sync`** imports only `:app:core` and `:app:engine-core`; it could compile anywhere: `IpcServer` (1,120 lines), `IpcAuth` (454), `IpcAuthClient` (170), `IpcSocketPaths` (167), `IpcSocketDir` (183), `IpcSocketWatcher`, `IpcSocketProbe`, `IpcStaleSocket`, `IpcLineClient`, `IpcClientSlots`, `IpcPeerWatch`, `IpcReadSelector`, `IpcWriteAll`, `IpcNonblockingWrite`, `IpcIdleRecheck`, `IpcRefusalDrain`, `IpcSyncFanOut`, `SubscriptionStore`, `SubscriptionRenewalScheduler`, `PresenceProofs` (372), `PerScanMdc`, `ProcessLock` (320), `ProfileMode` (71). Their main-code users are in `:app:cli` only. Two stay in `:app:sync`: `SyncConfig` (1,243 lines; `:app:cli-spi` needs it) and `IpcProgressReporter` (it uses the mirror's progress types).

**Tests that build a `SyncEngine` for mount behaviour**: in `:app:hydration`, 72 of 167 test files (92 sites; 53 go through `MountEngine.over` or the `SyncEngine.mount` adapter), with four shared fixtures (`ContainmentEnv`, `MemProvider`, `MountEngineTestAdapters`, `ScriptedHydration`); the arguments passed are provider and db (74 each), `syncRoot` (73), `cacheRoot` (73), `cacheKey` (23), `reporter` and `conflictPolicy` (21 each). `FakeCloudProvider` lives in `:app:sync`'s test fixtures. In `:app:cli`, 20 files build `DaemonRuntime` and 11 build a `SyncEngine`. In `:app:xtra` 3 files, in `:providers:onedrive` 4. No harness is parameterised by host today.

### 2.3 Gates

| Gate | What | Where |
|---|---|---|
| `./gradlew check` | every module's tests, `checkFlakyQuarantine`, `checkModuleEdges`, `sizeRatchet`; Kotlin warnings are errors | required check `check`, about 13 minutes in CI |
| `sizeRatchet -PsizeRatchetBase=<base>` | a baselined file or function may not grow; a new file of 1,000+ lines or function of 120+ lines needs a deliberate entry; the baseline only goes down | in `check`, twice against the base branch; the `baseline-raise` label skips both |
| `windows-security` | a fixed per-module `--tests` list; a filter that matches no test fails the job | required check; `.github/workflows/build.yml:551–568`; `:app:sync:test --tests 'org.krost.unidrive.sync.IpcAuthTest'` is in it |
| detekt | manual (`./gradlew detekt`): LongMethod 120, LongParameterList 8 / 10, ComplexMethod 30, LargeClass 1000 | not in `check` |
| flaky policy | a flaky test is quarantined with `@Category(FlakyTests::class)` + `@Flaky(issue, reason, firstFailure)`; never deleted or loosened | `docs/dev/testing-flaky-policy.md` |

Size baselines that matter here: `SyncEngine.kt` 5297, `DaemonRuntime.kt` 1234 (zero headroom) and `DaemonRuntime::lifecycle` 806, `HydrationIpcHandler.kt` 1073 (zero headroom) and `dispatch` 277, `IpcServer.kt` 1120 and `start` 135, `RefreshRpcHandler::handle` 121, `HydrationImpl.kt` 4316, `MountEngine.kt` 2433.

Test counts on the last recorded run (PR #1138): `:app:ipc-model` 11, `:app:hydration` 1,256, `:app:cli` 2,192 (36 skipped), `:app:xtra` 626, `:providers:onedrive` 170.

### 2.4 The clients of `error`

| Client | Reads `error` as | Relies on | Reads `message` | Gates on |
|---|---|---|---|---|
| Windows client | the whole string; token = text before the first `:`; unknown → `RetryBounded` | a table of about 50 tokens; a client test fails on any token in its vendored corpus that the table does not name | only on the CLI-launch path, for four tokens | `MinimumContractLevel = 11`, `MinimumProtocolVersion = 2`, required capabilities |
| Linux mount (`mount/src/ipc.rs`, Rust) | the whole string; **exact `==`** for `busy` (→ `EBUSY`) and, in `fuse_fs.rs:716–785`, `not_found`, `unknown_path`, `read_only`, `outside_scope`, `invalid_path`, `paused`, the namespace tokens; `unresolvable_row` by prefix and `": "` | bare tokens that must stay bare | never | protocol 2 only |
| Android | no wire: it embeds the engine | — | — | — |

**Why the split is transparent**: a stable token is already the whole `error` string, so it does not change. Free text and `provider_error` classify the same everywhere (Windows: both `RetryBounded`; the Linux mount: both `EIO`). `message` is new and ignored by every IPC consumer today. No client matches provider text by prefix. No protocol bump, no dual emission.

**One trap**: the 16 `Generic("busy")`-style sites. If `Generic` became `provider_error` first, `busy` would turn into `provider_error` on the wire, the Linux mount would answer `EIO` instead of `EBUSY`, and Windows would retry-bound it. I1 fixes those sites before it flips `Generic`.

## 3. The slices

Every slice is one agent in its own worktree, one branch, one draft PR. Each ends with the gate of section 5.3 green. "Stop and report" means: do not widen the slice; leave the branch pushed and say what was found.

### Lane E — the engine split (#265)

#### E1 — `ignore/` and the cache-layout rule to `:app:engine-core`

- **Goal.** Make what the shared core needs reachable from `:app:engine-core`, with no behaviour change and no import change.
- **Branch** `refactor/265-ignore-to-engine-core`.
- **Moves** (package kept, so every import stays): `core/app/sync/src/main/kotlin/org/krost/unidrive/sync/ignore/**` → `:app:engine-core`; `SyncConfig.DEFAULT_EXCLUDE_PATTERNS` → an engine-core object, with `SyncConfig` referring to it; the canonical-name rule (`IpcServer.canonicalDiskName`, `diskNameDirectory`, in `IpcSocketDir.kt`) → engine-core, with `IpcServer` delegating; the cache-layout statics of `SyncEngine` (`hydrationCacheRoot`, `defaultHydrationCacheRoot`, `migrateLegacyHydrationCacheRoot`, `ignoreRuleFilesRoot`) → a `HydrationCacheLayout` object in engine-core, with delegating statics left on `SyncEngine` so `DaemonCommand.kt:217,269` and `MountCommand.kt:59–60` do not change.
- **Checked for this plan**: the seven files of `ignore/` (2,337 lines; the largest, `IgnoreTree.kt`, 526) import from the engine only `RuleFileRow`, `PathNormalizer` and `StateDatabase`, and all three are in `:app:engine-core` already, package kept. The one thing `:app:engine-core` lacks is `kotlinx-coroutines-slf4j`: `CloudRuleFiles.kt:135` runs under `MDCContext()`. E1 adds that library to the module (a lockfile change, not a module edge) and keeps the MDC behaviour as it is.
- **Tests**: the `ignore` tests move with the code and stay green; `ExcludePatternAgreementTest` and the other `:app:cli` ignore tests green; the cache-path tests green. One new test: `the_cache_root_of_a_profile_does_not_change_with_the_module_move` (same `cacheKey`, same path as before, on a temp dir).
- **Ratchet**: moved files under 1,000 lines need no entry; if one is over, it is a moved file (record it, label `baseline-raise`).
- **Stop and report if** a class in `ignore/` cannot compile without `:app:sync`.

#### E2 — `EngineCoreHost`; `SyncEngine` delegates

- **Goal.** A host in `:app:engine-core` that owns the guard, gather, enumeration, cache layout and ignore rules and implements `MountHost`; `SyncEngine` *uses* it. Its public constructor does not change.
- **Branch** `refactor/265-engine-core-host`, cut after E1 merges.
- **Files**: new `core/app/engine-core/src/main/kotlin/org/krost/unidrive/engine/EngineCoreHost.kt`; `SyncEngine.kt` (the property blocks named in section 2.2 move out; `override val mountWiring` delegates; the two namespace refreshes move to the host's `init`, the two placeholder lines stay).
- **The host takes injected instances** of the namespaces, the enumeration tracker, the invalidation sink and the upload-in-flight predicate; it builds the guard with the `:443–474` logic unchanged, including the `uploadIgnore == null` branch and the order `uploadIgnore` before `guard`; its `RemoteGather` uses the engine-core defaults for the two mirror callbacks, and takes hooks so `SyncEngine` passes its own; `Options.localRoot` is what the caller gives it.
- **Invariants, each a named test** (in `:app:sync` tests, where both classes are visible):
  - `the_engine_and_a_bare_host_build_the_same_wiring` — same arguments, then guard budgets, exclude patterns, case folding, ignore presence and `cachePathOf` agree.
  - `a_host_refreshes_the_trash_and_backups_namespaces` — roots known from state rows with no pass run.
  - `a_mirror_engine_still_sets_its_placeholder_guard` — the two mirror-only `init` lines still run for `SyncEngine`.
  - `mount_operations_run_on_a_bare_host` — `MountEngine.over(coreHost)` lists, hydrates and renames on `FakeCloudProvider`.
- **Red checks**: drop the namespace refresh from the host (test 2 red); delegate `mountWiring` to a fresh default wiring (test 1 red).
- **Ratchet**: `SyncEngine.kt` shrinks; `./gradlew sizeRatchetLower`. The host stays under 1,000 lines.
- **Stop and report if** a mount code path turns out to read a `SyncEngine` member that is not in `MountWiring`.

#### E3 — a host factory in the hydration tests (mechanical)

- **Goal.** One place that decides which host a hydration test runs on, so the whole suite can run against either host.
- **Branch** `test/265-hydration-test-host-factory`. Test sources only.
- **Files**: `MountEngineTestAdapters.kt` (the `SyncEngine.mount` adapter gets the receiver `MountHost`) and a new fixture `TestHosts.kt` with `testHost(provider, db, syncRoot, cacheRoot, cacheKey, …)`, which builds a `SyncEngine` today and ignores nothing yet; the 72 test files replace `SyncEngine(` with `testHost(`; the about 15 files that hold an `engine: SyncEngine` member switch to `host: MountHost` where only the mount is exercised, and keep `SyncEngine` where a test deliberately drives mirror behaviour through the mount (list them in the PR).
- **Why before E4**: E4's gate is the issue's own test — "the same mount test suite runs green on both hosts" — and it needs this seam.
- **Gate**: `:app:hydration:test` 1,256 green with no test logic changed. Splittable in two agents at file 36 if one session does not finish; the fixture is written first and not touched again.
- **Stop and report if** more than about 20 tests need more than a type change.

#### E4 — a mount daemon builds the host only

- **Goal.** `DaemonRuntime` builds `EngineCoreHost` for a mount profile and `SyncEngine` for a mirror profile. The daemon.status handler (`:786–942`) is not touched; I3 comes after this.
- **Branch** `refactor/265-mount-daemon-host-only`, cut after E2 and E3 merge.
- **Files**: `DaemonRuntime.kt` (the construction leaves `lifecycle()` for a small `buildMountHost(…)` — the file is at its baseline and the function at 806 lines, so both must shrink); `RefreshRpcHandler.kt` (it takes an `EnumerationEntryPoint` and, for a mirror profile, the `syncOnce` runner; `mountClientConnected` keeps its name until E7); `DaemonScopeVerbs.kt`, `DaemonStatusReads.kt`, `StatusHealthJson.kt` where they read `engine.uploadIgnore` or `engine.mountWiring`; the cli tests' `RecordingEngine` becomes a fake `EnumerationEntryPoint`.
- **Invariants, each a named test**:
  - `a_mount_profile_builds_the_core_host_and_no_sync_engine`.
  - `a_mirror_profile_still_builds_the_sync_engine` and its `refresh.run` still reconciles.
  - `refresh_run_on_a_mount_profile_enumerates_and_never_reconciles` (the `RefreshRoutingTest` cases, kept green).
  - `a_converted_profile_keeps_its_local_root_in_the_wiring`.
  - `the_mount_suite_passes_on_both_hosts`: `./gradlew :app:hydration:test -PunidriveTestHost=core` green next to the default run; the second run is registered as a Test task in `:app:hydration` and hooked into `check` until E7 removes it.
- **Red check**: build the host without the profile's `syncRoot` (test 4 red).
- **Ratchet**: `DaemonRuntime.kt` and `lifecycle` shrink; lower.
- **Smoke test on the real target** (the build machine, no real account): a scratch profile with the `localfs` provider; start the daemon from the built jar; through the CLI: `daemon status` (mode, capabilities, `trash` and `backups` roots present), `ls`, one folder create and remove. Not through the live mount.
- **Stop and report if** `:app:hydration:test -PunidriveTestHost=core` shows a test that depends on mirror behaviour through the mount; list them, do not patch them here (that is E6).

#### E5 — `:app:daemon`: the daemon infrastructure leaves `:app:sync`

- **Goal.** A small module for the cross-mode daemon infrastructure, packages kept.
- **Branch** `refactor/265-daemon-module`, cut after E4 and I2 merge (I2 edits `IpcServer.kt` and `IpcSyncFanOut.kt` last).
- **Moves**: the 23 files of section 2.2 and their tests, from `:app:sync` to `:app:daemon`, package `org.krost.unidrive.sync` unchanged. `SyncConfig` and `IpcProgressReporter` stay.
- **Build**: `settings.gradle.kts` includes the module; `:app:daemon` depends on `:app:core` and `:app:engine-core`; `:app:cli` depends on it; `:app:sync` no longer provides these classes; `checkModuleEdges` gets the rule "`:app:daemon` → `:app:core` and `:app:engine-core` only"; the dependency lock and the verification metadata are updated the way `:app:ipc-model` did it.
- **The required check**: `.github/workflows/build.yml:561` runs `:app:sync:test --tests 'org.krost.unidrive.sync.IpcAuthTest'`; the class now lives in `:app:daemon`, and a filter that matches no test fails the job. The list is updated in this PR.
- **Ratchet**: `IpcServer.kt` (1,120) and `IpcServer::start` (135) are moved, not shrunk, so they are new entries at a new path: `sizeRatchetRecord`, the old entries dropped, the PR labelled `baseline-raise` (through the REST API; `gh pr edit --add-label` fails on this repo).
- **Invariants, each a named test**: `the_moved_tests_pass_in_their_new_module` (`:app:daemon:test`: `IpcAuthTest`, `IpcAuthServerTest`, the `IpcServer*` set, `ProcessLockTest`); `no_cli_import_changes` (the build is the proof: `:app:cli` compiles with no edit to its 130 files that import these classes); `the_android_substitutions_still_resolve` (the substitutions name `:app:core`, `:app:sync`, `:app:engine-core` and the providers, none of them moved — recorded in the PR body, checked by reading the Android app's Gradle settings).
- **Stop and report if** a moved test needs a `:app:sync` fixture (then that fixture moves too, or the test stays in `:app:sync` and is named in the PR).

#### E6 — the hydration tests run on the core host

- **Goal.** The factory of E3 builds `EngineCoreHost` by default; what breaks is fixed test by test; then the `SyncEngine` path is deleted.
- **Branch** `test/265-hydration-tests-on-the-core-host`, cut after E4 merges.
- **Do**: flip the factory default; run `:app:hydration:test`; classify every failure: (a) a test that used a mirror-only argument it never needed — drop the argument; (b) a test that drives mirror behaviour through the mount — move it to `:app:sync` or rewrite it against the wiring, and say which in the PR; (c) a real difference between the hosts — **stop and report**, that is a defect of E2, not of the test.
- **Parallel**: once the failures are listed, (a) and (b) can be fixed by two or three agents on disjoint files; one agent keeps the factory.
- **Gate**: `:app:hydration:test` green on the core host with no `SyncEngine` constructed; `-PunidriveTestHost=engine` still green until E7 deletes it.
- **Stop and report on the first (c)**.

#### E7 — the test edge closes; `mountClientConnected` is renamed

- **Branch** `refactor/265-forbid-hydration-test-edge`, cut after E6 merges.
- **Do**: `FakeCloudProvider` moves from `:app:sync`'s test fixtures to `:app:engine-core`'s (package kept; the other consumers add that fixture dependency); `hydration/build.gradle.kts` drops `testImplementation(project(":app:sync"))`; `checkModuleEdges` refuses `:app:hydration (test) → :app:sync` next to the existing rule at `:907`; the second Test task of E4 is removed; `mountClientConnected` is renamed to what it is (`mountProfile`) in `RefreshRpcHandler.kt:52,95`, `DaemonRuntime.kt:513` and the three cli tests that use it (22 occurrences); the comment at `core/build.gradle.kts:872–875` ("the only `MountHost` in production") is replaced.
- **Invariants, each a named test or gate**: `checkModuleEdges` fails on a re-added test edge (proved once by re-adding it locally — the red check, recorded in the PR); `the_hydration_suite_runs_without_the_mirror_engine_on_the_classpath` — after the dependency is gone this is simply the green suite, and it is the test the issue asks for ("a `MountEngine` suite runs on the shared-core host without `:app:sync` on the classpath"); `grep -rn mountClientConnected core/` is empty.
- **Ratchet**: nothing grows.

#### E8 — cleanup, documentation, close

- **Branch** `chore/265-size-ratchet-lower-and-docs`.
- **Do**: `./gradlew sizeRatchetLower` for every entry the lane shrank; `docs/adr/independent-profiles.md` status line and the module paragraph; `docs/dev/specs/unidrive-daemon-design.md` (module layout: `:app:daemon`); `#1207`'s decomposition section, which waits for this split; then #265 is closed with the evidence.
- **Not in this plan**: dropping `SyncEngine`'s mount-shaped constructor parameters (decision D1).

### Lane I — the typed IPC model (#266)

#### I1 — the token registry and the `error` / `message` split

- **Goal.** One engine-side registry of error tokens; `Generic` stops being free text on the wire. Every later DTO models `{ok, error: <token>, message?}` once.
- **Branch** `feat/266-error-token-registry`.
- **Two commits, in this order.**
  1. **The disguised tokens become real ones.** `HydrationError` gains the bare-token objects it lacks (`Busy`, `PathIsFile`, `PathIsFolder`, `InvalidLocalPath`, `LocalFileUnreadable`, `NotSupported`, `TooManyHandles`); the 16 sites that pass a stable token as `Generic` use them (`HydrationImpl.kt` ×11: `busy` ×8, `path_is_file` ×2, `path_is_folder`; `MountEngine.kt` ×2: `invalid_local_path`, `local_file_unreadable`; `Hydration.kt` ×2: `not_supported`; `ConnectionHandles.kt`: `too_many_handles`). The wire does not change in this commit.
  2. **The split.** `:app:ipc-model` gains `IpcErrorTokens.kt` — an enum of every token of `ipc-write-protocol.md` §7, `ipc-authentication.md` §6 and `cli-auth-check.md`, each with `token` and `parameterised` — and `ErrorReply` gains `message: String? = null`. `HydrationError` gains `toWire()` at the render boundary: a bare token stays, a parameterised one keeps `"<token>: <payload>"` in `error`, and `Generic` becomes `provider_error` with its redacted text in `message`; the other 28 `Generic(` sites do not change. `HydrationIpcHandler.reply()` and the `failed` event use it; the `provider_error` + `message` templates of `RefreshRpcHandler`, `TrashListRpcHandler`, `TrashRestoreRpcHandler` and `ShareRpcHandler` become `ErrorReply(…, message = …)`.
- **`refused earlier: <reason>`** (`HydrationImpl.kt:1895`) is a de-facto parameterised token that the Windows table names; it keeps its text and joins the registry as it is.
- **Wire change**: `IPC_CONTRACT_LEVEL` 30 → 31 (`DaemonRuntime.kt:1217`), a `LEVEL_ADDS` entry, the capability (decision D3 for the name), the capability listed in `daemonCapabilitiesJson` (`StatusHealthJson.kt:455–484`), the corpus lines that carry free text, a row in `ipc-write-protocol.md` §7 and the level paragraph in `unidrive-daemon-design.md`. If another branch has taken 31 by merge time, renumber (the `LEVEL_ADDS` entry, the constant, the corpus lines) as PR #1147 did.
- **Invariants, each a named test**:
  - `every_corpus_error_is_a_registry_token` (the text before `": "` of every `error` in every fixture).
  - `every_error_literal_in_the_daemon_code_is_a_registry_token` (a scan of main sources for `error = "…"` literals; the guard against the next unregistered token).
  - `busy_answers_busy_on_the_wire` — the `EBUSY` case of the Linux mount, pinned here because that client matches exactly.
  - `a_generic_failure_answers_provider_error_and_a_redacted_message` (a URL query in the text does not reach the wire).
  - `the_bare_tokens_the_linux_mount_matches_exactly_stay_bare` — `busy`, `not_found`, `unknown_path`, `read_only`, `outside_scope`, `invalid_path`, `paused`, `parent_not_found`, `path_is_folder`, `path_is_file`, `not_empty`, `path_exists`, `old_path_not_found`, `new_parent_not_found`, `new_path_exists`; and `unresolvable_row` keeps its `": "`.
  - `an_error_reply_with_a_message_round_trips_byte_for_byte` (`CorpusRoundTripTest`).
- **Red checks**: map `Generic` to `provider_error` *before* commit 1 (the `busy` test red); add a literal the registry does not know (the scan red).
- **Clients in the same cycle** (section 6): the Windows client refreshes its vendored corpus and its token table; the Linux mount needs nothing.
- **Stop and report if** `IpcContractLevelTest` asks for more surface than this slice adds — that is a wire change nobody planned.

#### I2 — events

- **Goal.** The most-changed wire code becomes DTOs: 14 hydration events, `lost`, `history.lost`, the five `refresh.done` lines, the server's event line.
- **Branch** `feat/266-typed-events`, cut after I1 merges. **Must merge before E5 starts** (it edits `IpcServer.kt` and `IpcSyncFanOut.kt`).
- **Files**: `:app:ipc-model` (`HydrationEvents.kt`, `DaemonEvents.kt`); `HydrationIpcHandler.kt:993–1051`, `HydrationEventStream.kt`, `IpcSyncFanOut.kt`, `IpcServer.kt` (event line, `:704`), `HistoryRpcHandler.kt:456`, `RefreshRpcHandler.kt:122–171`.
- **Invariants**: one byte-for-byte round trip per event line in `events/*.ndjson` (22 fixtures; `CorpusRoundTripTest` gains a `roundTripEventLine`); the 24 `sessions/*` replays stay green. Level-neutral.
- **Ratchet**: `HydrationIpcHandler.kt` shrinks; lower.

#### I3 — `daemon.status`

- **Goal.** The largest reply as one `@Serializable` class with about 40 typed members.
- **Branch** `feat/266-typed-daemon-status`, cut after E4 and E5 merge (it rewrites `DaemonRuntime.kt:786–942`, which E4 has just left, and the presence fragment, which E5 has moved).
- **Two commits**: the fragments (`StatusHealthJson`, `EnumerationStatusJson.toJson`, `AuthStatus.toJson`, the quota, IPC-limits, download-stall, delete-sweep, state-rows, presence and pause members; the `requests` in-flight entries; `stateRecoveryJson`) as classes in `:app:ipc-model`; then the chain itself and `LockedDaemonStatus.kt`. Nullable members without a default stay without one (they must be written as `null` where the fixture has `null`); members that the fixture omits keep their default.
- **Invariants**: `daemon_status_round_trips_byte_for_byte` (a new `StatusCorpusRoundTripTest`, so this slice does not edit `CorpusRoundTripTest.kt`, which I5 edits at the same time); the locked shape likewise; the field set unchanged — `IpcContractLevelTest` is the proof that this is level-neutral.
- **Ratchet**: the handler leaves `DaemonRuntime.kt`; lower.

#### I4 — the auth and transport shell

- **Branch** `feat/266-typed-auth-shell`, cut after E5 and I2 merge. `:app:daemon` gains the dependency on `:app:ipc-model` (the edge rule of E5 is extended to allow it).
- **Files**: `IpcAuth.kt` (6 templates), `IpcServer.kt` (`:392`, `handlerThrewReply` `:719–728`, `:766`, `:770`), `IpcClientSlots.kt`, `PresenceProofs.kt` (12 verb replies).
- **Invariants**: `auth/*.ndjson` (4), `connection/too_many_clients.ndjson`, the `presence.*` fixtures and `sessions/presence-destructive.ndjson` stay byte-identical; `IpcAuthTest` green.

#### I5 — the rest of the hydration replies

- **Branch** `feat/266-typed-hydration-replies`, cut after I2 merges. Runs while I3 runs: the files are disjoint, and its round trips go into `CorpusRoundTripTest.kt`, I3's into a new file.
- **Files**: the leftovers of `HydrationIpcHandler.kt`, `ListEntryWire.kt` (the list and view.page envelopes), `AsyncOpenReads.kt`, `NfcSpellingWins.kt`.
- **Invariants**: each converted verb moves from the `handBuiltHydrationVerbs` list to `typedHydrationVerbs` (`IpcContractCorpusTest.kt:188–193`) and gains its `roundTripVerb`; the 22 `hydration.*.ndjson` fixtures stay byte-identical.
- **Ratchet**: `HydrationIpcHandler.kt` falls well under its baseline; lower.

#### I6 — the CLI handlers (two agents, disjoint files)

- **Branches** `feat/266-typed-cli-handlers-a` and `-b`. `:app:cli` gains the dependency on `:app:ipc-model`. I6a is cut after I1 merges; I6b after I1, I2 and E4 merge (it edits `RefreshRpcHandler.kt`, which I2 and E4 change first).
- **I6a**: `VaultRpcHandler` (14), `PauseRpcHandler` (6), `MetricsRpcHandler` (4), `EnumerateRpcHandler` (3), `IgnoreRpcHandler` (3), `AuthLogoutRpcHandler` (3).
- **I6b**: `ShareRpcHandler` (4), `TrashRestoreRpcHandler` (4; it has three detekt findings from #1130 — add none), `TrashListRpcHandler` (2), `HistoryRpcHandler` (3 and `HistoryReportVerb`), `AuthLoginRpcHandler` (2), `AuthCheck` (2), `ScopeRpcHandler` (1 and its bodies), `PreProviderIpc` (1), the `refresh.run` accepted reply (`RefreshRpcHandler.kt:195`).
- **Invariants**: one round trip per verb's fixture line; the reply bodies built with `buildJsonObject` today are typed too where the corpus pins them; `IpcContractLevelTest` level-neutral.

#### I7 — the guard, the documentation, close

- **Branch** `chore/266-guard-and-docs`.
- **Do**: `no_hand_built_wire_json_outside_the_allowlist` — a test in `:app:cli` that scans main sources for `"""{` against an allowlist of the client-to-daemon request lines and the provider HTTP bodies, so the next hand-built reply fails the build; the token table of `ipc-write-protocol.md` §7 is generated from the registry and compared by a test ("generate the token list for clients from the registry"); `sizeRatchetLower`; #266 is closed with the evidence.

## 4. Order and parallelism

Two coding lanes at a time, two Gradle test runs at a time (the build machine has 8 cores and about 13 GB free; one test run takes about 5 GB). A lane that waits for the other uses the time on a slice that does not collide.

| Wave | Lane E | Lane I | Why this order |
|---|---|---|---|
| 1 | E1 | I1 | disjoint: `:app:sync` → `:app:engine-core` versus `:app:ipc-model`, `:app:hydration`, the four handlers' `provider_error` lines |
| 2 | E2 | I2 | disjoint; I2 must be done before E5 moves `IpcServer.kt` |
| 3 | E3 | I6a, and the Windows client (section 6) | both mechanical; test sources versus handler files |
| 4 | E4 | I5 | E4 takes `DaemonRuntime.kt`'s construction; I5 stays in `:app:hydration` |
| 5 | E5 | I6b | E5 moves files, I6b edits handlers that stay |
| 6 | E6 (flip, list the failures) | I3 | I3 needs E4's and E5's result in `DaemonRuntime.kt` and `PresenceProofs.kt` |
| 7 | E6 fixes (two agents on disjoint files) | I4 | I4 needs E5's module |
| 8 | E7 | — | E7 closes the test edge once the suite is green on the core host |
| 9 | E8 | I7 | documentation, ratchet, the two issues closed |

**Collision matrix** (the files two slices edit; the later one is cut after the earlier one merges):

| File | Edited by | Order |
|---|---|---|
| `DaemonRuntime.kt` | I1 (the constant at `:1217`), E4 (the construction), I3 (the status handler), E7 (`:513`) | I1, E4, I3, E7 |
| `IpcServer.kt` | E1 (the canonical-name rule), I2 (the event line), E5 (the move), I4 | E1, I2, E5, I4 |
| `RefreshRpcHandler.kt` | I1, I2, E4, I6b | I1, I2, E4, I6b |
| `PresenceProofs.kt` | I3 (`statusJson`), E5, I4 | E5, I3, I4 |
| `HydrationIpcHandler.kt` | I1, I2, I5 | I1, I2, I5 |
| `SyncEngine.kt` | E1, E2 | E1, E2 |
| `settings.gradle.kts` | E5 only (I3 and I6 add `:app:ipc-model` to modules' build files, not to the settings) | — |
| `core/config/size-ratchet/baseline.txt` | every slice | after each merge, the next slice merges `main` and keeps the merged tree's values |
| `IpcContractLevelTest.kt`, the corpus | I1 (the level and the message lines), I2–I6 (byte pins only) | I1 first |

**Merging**: one PR at a time, merge commit, `main` green after each. After a merge the next slice of each lane merges `main` before it continues (the size baseline conflicts otherwise, and the rule is: keep the merged tree's actual line counts).

## 5. How an agent works a slice

### 5.1 Set-up

- Worktree: `git worktree add .wt/<slice-id> -b <branch> origin/main`. One agent per worktree; never two. A session shell never `cd`s into a worktree that will be removed.
- `git fetch origin` and a look at `git log --oneline -5 origin/main` before the first edit: the line numbers in this plan are from `c8a20563`.
- The first push happens with the first green module test, and the draft PR is opened then ("Part of #265" or "Part of #266", the slice id). An agent that dies on a usage limit leaves a branch that exists.

### 5.2 Rules

- Read before edit; the smallest change that satisfies the slice; no clean-up that was not asked for.
- One named test per invariant (the names of section 3); a test is never deleted or loosened to go green — a flaky one is quarantined (`docs/dev/testing-flaky-policy.md`).
- The commit identity is the project's noreply address; the old repository is cited as `archive#N`; no private repository is named in a commit or a PR body.
- The size baseline is never raised by hand for a grown file: split the code. Only E5 records moved entries, with the `baseline-raise` label added through the REST API.
- A contract-level number is claimed once (I1) and renumbered at merge time on a collision.

### 5.3 Gate

From `core/`, with `-PnoCoverage --offline` locally:

1. While working: `./gradlew :app:<module>:test --tests '<test class>'`.
2. End of the slice: the touched modules' `test` tasks; for every I slice also `:app:cli:test --tests '*IpcContractCorpusTest*' --tests '*IpcContractLevelTest*'` and `:app:ipc-model:test`; then `./gradlew checkModuleEdges sizeRatchet -PsizeRatchetBase=origin/main`; then `./gradlew :app:<module>:detekt` (manual on this repository, but part of this plan).
3. Before "ready for review": `./gradlew check -PnoCoverage` once, alone on the machine.
4. If a test wedges (`EOFException`, an empty result file): stop the Gradle daemon first (`docs/dev/lessons/gradle-daemon-poison.md`).

### 5.4 Review

A second agent reviews each PR, read-only, pinned to the head SHA (`docs/dev/lessons/validator-pin-to-sha-not-branch.md`): it re-derives the invariants, runs the red checks, and posts one review (P1 to P3, with the evidence of what it ran). The slice agent applies the findings; the owner merges.

### 5.5 PR body

As PRs #1138, #1147 and #928: `Part of #<issue>` and the slice; `## What`; `## Design note` where a choice was made; `## Tests`, one line per invariant with the full test name; `Red check:` with the mutation and its result; `Runs (from core/, --offline):` with the tasks and their counts, the size-ratchet delta, and an honest line on anything not run.

## 6. The clients

| Client | After | Work |
|---|---|---|
| Windows client | I1 merged | refresh the vendored corpus; a row in the client's token table for any token it lacks (`provider_error` is there); the client's token test green. Optional: keep `message` on `IpcException` for the log. A small PR in that repository, by an agent of its own, after the sessions working there have been asked |
| Linux mount (`gkrost/unidrive-mount-linux`) | nothing | its exact-match tokens are pinned by I1's test; a note in its README that a `message` member may appear on a refusal |
| Android app | nothing, if D1 and D2 are answered as recommended | its composite build still says `includeBuild("../unidrive/core")`; that path is the retired repository's (D5) |

## 7. Risk register

Each row names the test that enforces the invariant. If that test is removed or loosened, the invariant regresses silently.

| Risk | Invariant | Enforced by |
|---|---|---|
| A mount daemon loses its trash and backups roots when the `init` side effects move | a host refreshes both namespaces | `a_host_refreshes_the_trash_and_backups_namespaces` (E2) |
| The host builds its own namespaces and diverges from the read-only provider's | the instances `DaemonRuntime` hands out are the ones the host uses | `the_engine_and_a_bare_host_build_the_same_wiring` (E2), `a_mount_profile_builds_the_core_host_and_no_sync_engine` (E4) |
| The guard budgets or exclude rules change in the extraction | same arguments, same wiring | `the_engine_and_a_bare_host_build_the_same_wiring` (E2) |
| A converted-from-mirror profile loses `localRoot` | the wiring keeps the profile's sync root | `a_converted_profile_keeps_its_local_root_in_the_wiring` (E4) |
| A hydration test passes only on the mirror engine | the whole suite is green on the core host | `the_mount_suite_passes_on_both_hosts` (E4), then the suite without `:app:sync` (E7) |
| The test edge comes back | `:app:hydration (test) ↛ :app:sync` | `checkModuleEdges` (E7), red check recorded |
| The move breaks a consumer | no import changes; the Android substitutions resolve | `:app:cli` compiles unedited, `no_cli_import_changes` (E5) |
| The required `windows-security` job loses its test | the class list names the class where it lives now | the job itself (E5) |
| `busy` becomes `provider_error` on the wire | the Linux mount's `EBUSY` | `busy_answers_busy_on_the_wire` (I1) |
| An exact-match token of the Linux mount gains a suffix | the fifteen bare tokens stay bare | `the_bare_tokens_the_linux_mount_matches_exactly_stay_bare` (I1) |
| A typed reply differs by one byte from the hand-built line | every converted line round-trips | `CorpusRoundTripTest` per verb, the `typedHydrationVerbs` byte list, `daemon_status_round_trips_byte_for_byte` |
| A DTO writes `null` where the hand-built line omitted the member (or the reverse) | the omission rules | `OmissionRulesTest`, and the round trips |
| A new token nobody registered | every `error` literal is a registry token | `every_error_literal_in_the_daemon_code_is_a_registry_token` (I1) |
| Provider text with a secret reaches the wire | `message` is redacted | `a_generic_failure_answers_provider_error_and_a_redacted_message` (I1) |
| A surface change without a level | `LEVEL_ADDS` and the constant agree | `IpcContractLevelTest` (every I slice) |
| A hand-built reply returns | none outside the allowlist | `no_hand_built_wire_json_outside_the_allowlist` (I7) |
| A grower slips past the size baseline | baseline only down | `sizeRatchet` against the base (every PR) |
| Parallel agents on sg5 exhaust memory | two test runs at a time | the wave table (section 4) |

## 8. Definition of done

**#265**: `checkModuleEdges` refuses the test edge; the hydration suite is green with no `:app:sync` on its classpath; a mount profile builds no `SyncEngine` (test); both namespaces are refreshed on the core host (test); `mountClientConnected` no longer exists; the ADR and the daemon design name `:app:daemon`; `SyncEngine`'s constructor is unchanged (or D1 says otherwise and the Android app was updated in the same change); `#1207`'s decomposition is written.

**#266**: no hand-built reply or event outside the allowlist (test); every `error` on the wire is a registry token (test); every `Generic(` site that passes a stable token uses the token's type; `daemon.status` and every verb reply round-trip byte for byte; the token table in the documentation is generated from the registry; level 31 and its capability are on `main`; the Windows client's vendored corpus and table are current.

## 9. Decisions for the owner before the start

- **D1. `SyncEngine`'s constructor after the split.** Recommended: unchanged in this plan (the mount-shaped parameters are forwarded to the host). Slimming it changes a published surface for the Android app and 179 test files; that is its own issue, with the Android update in the same change.
- **D2. Where the daemon infrastructure goes.** Recommended: a new `:app:daemon` that depends on `:app:core` and `:app:engine-core`, packages kept. The alternative, engine-core, puts a 1,120-line socket server and the token authentication into what the ADR calls the small shared core.
- **D3. The capability's name.** Recommended: `error.tokens:v1`. It appears in `daemon.status` and in `LEVEL_ADDS`.
- **D4. Old clients see `provider_error` instead of the provider's text in `error`.** The text moves to `message`, which no IPC client reads today; the Windows client never showed it (unknown text was `RetryBounded`); the Linux mount logged it. Recommended: accept; the engine log keeps the text.
- **D5. The Android composite build.** Its `includeBuild("../unidrive/core")` points at the retired repository, so it cannot compile on the build machine. Recommended: a one-line PR in the Android app's repository to `../unidrive-cli/core`, so that E2's "the constructor is unchanged" can be proven by a compile instead of by reading. Without it, E2 and E8 record an API comparison by hand.
- **D6. Two lanes at a time on the build machine.** Eight cores, about 13 GB free while the mount runs. Recommended: yes, with the staging of section 4.

## Appendix A — commands

From `core/` (the wrapper is `core/gradlew`; the repository root has no build):

```
./gradlew :app:hydration:test --tests 'org.krost.unidrive.hydration.SomeTest' -PnoCoverage --offline
./gradlew :app:cli:test --tests '*IpcContractCorpusTest*' --tests '*IpcContractLevelTest*' -PnoCoverage
./gradlew :app:hydration:test -PunidriveTestHost=core -PnoCoverage        # after E3
./gradlew checkModuleEdges sizeRatchet -PsizeRatchetBase=origin/main
./gradlew sizeRatchetLower                                                # after a file shrank
./gradlew :app:cli:detekt                                                 # manual
./gradlew check -PnoCoverage                                              # once, alone
gh api repos/gkrost/universal-drive-core/issues/<pr>/labels -f 'labels[]=baseline-raise'   # E5 only
```

## Appendix B — how this was measured

Three read-only investigations of a file export of `c8a20563`, on 2026-12-01: the wire (every `"""{` template and `buildJsonObject` builder in main code, the `HydrationError` sites, the corpus test, the three clients at their `origin/main`), the engine (`SyncEngine`'s parameters and `init`, the `MountHost` seam, `DaemonRuntime`, the module graph and `checkModuleEdges`, the test files that build a `SyncEngine`), and the process (the `check` and `windows-security` jobs, the ruleset, the size ratchet, the PR conventions of #1138, #1147 and #928). The load-bearing signatures and line numbers quoted in section 2 were read again in the export before this plan was written.
