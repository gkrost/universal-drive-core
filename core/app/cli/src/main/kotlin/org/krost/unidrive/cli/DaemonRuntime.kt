package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withContext
import org.krost.unidrive.AccountOwner
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialHealth
import org.krost.unidrive.authenticateAndLog
import org.krost.unidrive.engine.BackupsNamespace
import org.krost.unidrive.engine.ReadOnlyTrashProvider
import org.krost.unidrive.engine.StrictNameBlocks
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.engine.ViewCache
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.engine.ViewSpec
import org.krost.unidrive.engine.throttleObservingSink
import org.krost.unidrive.hydration.DeleteSweepProgress
import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.hydration.HydrationImpl
import org.krost.unidrive.hydration.HydrationIpcHandler
import org.krost.unidrive.hydration.MountEngine
import org.krost.unidrive.hydration.PauseGate
import org.krost.unidrive.hydration.StateDbNameSpellingStore
import org.krost.unidrive.hydration.provesProviderReachable
import org.krost.unidrive.hydration.serialiseHydrationEvent
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.Os
import org.krost.unidrive.ipc.DaemonStatusReply
import org.krost.unidrive.ipc.StateRows
import org.krost.unidrive.sync.DEFAULT_TOMBSTONE_RETENTION_DAYS
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.PerScanMdc
import org.krost.unidrive.sync.ProcessLock
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.PendingUploads
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.StateDbCorruptException
import org.krost.unidrive.sync.StateDbRecovery
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.deadLiveGaugeOrNull
import org.krost.unidrive.sync.purgeTombstonesEvery
import org.krost.unidrive.sync.maintainAtStart
import org.krost.unidrive.telemetry.TransferHistory
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.ignore.UploadIgnore
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path

/**
 * Per-profile daemon lifecycle, separated from picocli wiring for testability.
 *
 * Per spec docs/dev/specs/unidrive-daemon-design.md §3.3: the picocli class
 * `DaemonRunCommand` is a thin shell that reads its dependencies off
 * `parent: Main` and constructs this runtime. Tests construct DaemonRuntime
 * directly with their own paths + provider factory — no JVM spawn required.
 *
 * Lifecycle (spec §3.2):
 *   1. Acquire ProcessLock(DAEMON). On contention: render holder info, exit 1.
 *   2. Warn on stale FUSE mounts (best-effort). Never abort.
 *   3. Open StateDatabase. On failure: release lock (in cleanup), rethrow.
 *   4. Issue the IPC tokens and register the pre-provider verbs (servePreProviderIpc). A start whose vault
 *      has no answering source (issue#796) binds the socket here and serves the locked phase: daemon.status
 *      in its locked shape, the vault and presence verbs, daemon.shutdown; every other documented verb
 *      answers vault_locked (gkrost/unidrive-cli#1329) until step 6. vault.unlock goes on to step 5,
 *      daemon.shutdown to cleanup.
 *   5. Call provider.authenticateAndLog(). On failure: release lock, rethrow.
 *      Except after a locked start, NO socket is bound until this succeeds.
 *   6. Register handlers, then bind IpcServer LAST — a client that can
 *      connect is guaranteed a reply for every documented verb; binding
 *      earlier accepted requests into the unregistered window and hung
 *      their senders. On bind failure: release lock, rethrow. (A locked start is
 *      already bound: its vault_locked answers end here.)
 *   7. SERVE until close() is called.
 *   8. On close: graceful shutdown bounded by SHUTDOWN_DEADLINE_MS (spec I7): the IPC server closes, the
 *      uploads that are transferring get up to HydrationImpl.UPLOAD_DRAIN_MS to finish (gkrost/unidrive-cli#72),
 *      the rest is cancelled, then state.db, the socket and the lock are released.
 */
// The constructor lists the daemon's seams one by one (tests build it with named arguments); its baseline entry
// quoted the whole parameter list, so it is suppressed here instead.
@Suppress("LongParameterList")
class DaemonRuntime(
    private val profileName: String,
    private val lockFile: Path,
    private val dbPath: Path,
    private val syncRoot: Path,
    private val socketPath: Path,
    private val providerFactory: () -> CloudProvider,
    private val syncPaths: List<String> = emptyList(),
    private val excludePatterns: List<String> = emptyList(),
    // > 0 enables the in-process auto-poll (mount-view-refresh-design.md §5):
    // one periodic enumerate on serveScope, serialised by the sync.enumerate
    // in-flight guard. 0 = off. `daemon run` passes the profile's daemon_poll_seconds
    // (default 60 s, archive#463) or --poll-interval; 0 stays the default here so tests that
    // construct a runtime do not poll.
    private val pollIntervalMs: Long = 0,
    // archive#891: the health line's interval (one INFO line with the heap, GC, threads, enumeration and upload
    // queue, see DaemonHealthLine). `daemon run` passes 60 s; 0 = off, so tests that construct a runtime
    // log nothing.
    private val healthIntervalMs: Long = 0,
    // archive#450: hydration cache budget in bytes (profile key hydration_cache_max_bytes); 0 = unlimited,
    // below 0 = no content cache (#404). `daemon run` passes the config's resolution; a profile without the key
    // gets the config default (disabled). Tests that build a runtime without it get [HydrationImpl.DEFAULT_CACHE_MAX_BYTES].
    private val hydrationCacheMaxBytes: Long = HydrationImpl.DEFAULT_CACHE_MAX_BYTES,
    // issue#72: the profile's configured transfer budget (key `max_concurrent_transfers`); null = the provider's audited
    // cap, clamped at the engine's guard (daemon.status `transfer_budget`, the download width, is unaffected).
    private val maxConcurrentTransfersOverride: Int? = null,
    private val maxConcurrentLargeDownloadsOverride: Int? = null,
    // issue#72: the mount uploads' waiting-queue bound before open_write back-pressures (profile key `upload_queue_depth`).
    private val uploadQueueDepth: Int = HydrationImpl.DEFAULT_UPLOAD_QUEUE_DEPTH,
    // issue#72: how long a hydration-cache file stays un-evictable after its last use (profile key `cache_access_grace_ms`).
    private val cacheAccessGraceMs: Long = HydrationImpl.CACHE_ACCESS_GRACE_MS,
    private val tombstoneRetentionDays: Int = DEFAULT_TOMBSTONE_RETENTION_DAYS, // #863
    // gkrost/unidrive-cli#508: the cold downloads' no-progress limit (profile key `download_stall_timeout`) and its source.
    private val downloadStallTimeout: org.krost.unidrive.sync.DownloadStallTimeout = org.krost.unidrive.sync.DownloadStallTimeout.DEFAULT,
    private val deleteGuards: DeleteGuards = DeleteGuards(),
    // archive#603 (U4): the profile's hosting mode, resolved and gated by `daemon run` before this runtime is
    // constructed. A mount daemon serves the hydration verbs, sync.enumerate and the poller, and routes
    // refresh.run to the always-enumerate path; a mirror daemon refuses the mount verbs (wrong_mode) and
    // keeps refresh.run's legacy reconcile. Reported in daemon.status (mode, capabilities) and the banner.
    private val profileMode: ProfileMode,
    // The profile's config folder (it holds credentials.json and the lock): the IPC token files are
    // written here at every start, before the socket listens (docs/dev/specs/ipc-authentication.md).
    private val ipcTokenDir: Path = lockFile.parent,
    // archive#655: TTL of the quota snapshot in daemon.status (`quota`), in ms; 0 = the quota field
    // renders from the cache only and never refreshes. `daemon run` passes the profile's
    // quota_refresh_minutes (default 15 min).
    private val quotaRefreshMs: Long = 15 * 60_000L,
    // archive#655: whether the provider's quota() reports the account's storage plan (ProviderMetadata
    // hasQuota). False — e.g. localfs — keeps the `quota` field ABSENT from daemon.status.
    private val providerHasQuota: Boolean = true,
    // #1319: the quota snapshot's clock (its instants, the TTL and quota.refresh's floor); the corpus fixes it.
    private val quotaClock: () -> Long = System::currentTimeMillis,
    // archive#586: the offline credential check behind `credential_health` in daemon.status (`daemon run` passes the provider
    // factory's), re-run at most once per TTL and never inside a status request. Null = no check can run: the field then
    // reports `unknown`.
    private val credentialHealthCheck: (() -> CredentialHealth)? = null,
    private val credentialHealthTtlMs: Long = 60_000L,
    // archive#660: the profile's ignore rules (honor_gitignore, ignore_rules). A mount daemon applies them to its uploads, a
    // mirror daemon to its scan and plan, and both report them (daemon.status `ignore`, ignore.explain); null = off, the
    // built-in excludes stay plain patterns.
    private val ignoreSettings: IgnoreSettings? = UploadIgnore.settingsFor(honorGitignore = false, accountRules = emptyList()),
    // The profile's trash_folder_name: the name of the read-only virtual folder that shows the provider's trash. Null =
    // the default, "Papierkorb".
    private val trashFolderName: String? = null,
    // The read-only views of the profile (Recents, ...): the virtual folders that list items living elsewhere in the drive.
    // Only a mount daemon shows them; none (the default) leaves every reply as it was.
    private val views: List<ViewSpec> = emptyList(),
    // Whether the profile shows the account's backups in a read-only folder of their own (BackupsNamespace), and that folder's
    // name (null = the default, "Backups"). Only a mount daemon whose provider declares Capability.Backups shows them; off
    // (the default) leaves every listing and reply as it was.
    private val showBackups: Boolean = false,
    private val backupsFolderName: String? = null,
    // The backups root stays while nothing is in it when the profile says `show_backups = true` (not `auto`).
    private val backupsRootAlways: Boolean = false,
    // How long the references of a view are answered as they are before the next listing starts a refresh (a seam for tests).
    private val viewTtlMs: Long = ViewCache.DEFAULT_TTL_MS,
    // How a start that loses the profile lock ends the process (a seam for tests, which cannot exit).
    private val exitProcess: (Int) -> Unit = { code -> System.exit(code) },
    // archive#678: where the startup replay and the cache sweep run their blocking per-record walks.
    // Dispatchers.IO in production; a seam for tests, which pin that a stop does not wait for them.
    private val startupIoDispatcher: CoroutineDispatcher = kotlinx.coroutines.Dispatchers.IO,
    private val afterProfileLockAcquired: () -> Unit = {},
    // archive#578: the --upload-concurrency flag's override of the profile's upload_concurrency
    // key; null leaves the key in force. Applied to the provider right after construction.
    private val uploadConcurrencyOverride: Int? = null,
    // gkrost/unidrive-cli#715: the byte-rate cap of the mount's transfers in KiB/s (`daemon run --max-bandwidth-kib`, else the
    // config's `max_bandwidth_kbps`), one bucket for the downloads and the uploads; null = none. daemon.status `bandwidth_limit_kib`.
    private val maxBandwidthKib: Int? = null,
    // gkrost/unidrive-cli#72: how long a stop waits for the uploads that are transferring before it cancels them
    // (HydrationImpl.UPLOAD_DRAIN_MS); a seam for tests, which need no ten-second waits.
    private val uploadDrainMs: Long = HydrationImpl.UPLOAD_DRAIN_MS,
    // #1161: the per-install config folder the log-path key lives in. `daemon run` passes the base config folder, the
    // one-shot commands' key; the default (the lock's profile folder) keeps a runtime a test builds self-contained.
    private val configDir: Path = ipcTokenDir,
    private val verifyIntegrity: Boolean = false,
    private val maxPendingAttempts: Int = org.krost.unidrive.sync.model.PendingLocal.MAX_ATTEMPTS,
) {
    private val log = LoggerFactory.getLogger(DaemonRuntime::class.java)

    /** issue#796: the delegating daemon.status renderer — the locked shape while null, the full tail shape after. */
    @Volatile
    private var statusHandler: (suspend () -> String)? = null

    /** issue#37: the client that asked the daemon to stop over IPC (`daemon.shutdown`), as `name (scope wire)`; null without the verb. The pre-provider handler sets it, the run record's stop line reads it. */
    @Volatile internal var shutdownRequester: String? = null

    /**
     * archive#652: how the transfer history file is opened; a seam for tests, which need an open to fail on demand (and to
     * keep hold of the history to see it closed). Default retention (90 days or 200 MB) applies. [resolveHistoryFile] renames an old telemetry.db first (#1181), a seam too.
     */
    internal var openHistory: (profile: String, file: Path) -> TransferHistory =
        { profile, file -> TransferHistory.open(profile, file) }
    internal var resolveHistoryFile: (Path) -> Path = org.krost.unidrive.telemetry.HistoryFileMigration::resolve

    /**
     * archive#813: the profile the sign-in verbs (`auth.begin`, `auth.complete`, `auth.login`) sign in, with its non-secret
     * config. `daemon run` sets it before [start]; null (a runtime a test builds without it) answers them
     * `sign_in_unavailable`.
     */
    internal var signInTarget: ProfileTarget? = null

    /** gkrost/unidrive-cli#861: the engine's own sign-in with the vaulted Internxt password; `daemon run` sets it for an Internxt profile. */
    internal var vaultRelogin: InternxtVaultRelogin? = null

    /** archive#813: when a sign-in through this daemon last loaded new credentials; a credential rejection before it is history. */
    @Volatile
    private var signedInAtMs: Long? = null

    /**
     * issue#796: the vault seam of this run — non-null when vault.enc exists, so the vault.unlock /
     * vault.lock verbs are registered and the `vault-unlock:v1` capability is advertised. The gate
     * starts locked exactly on a locked start: the lifecycle then serves the locked daemon.status
     * shape and defers the provider tail until vault.unlock. `daemon run` sets it before [start];
     * a runtime a test builds without it registers no vault verbs.
     */
    internal var vault: DaemonVault? = null

    /** gkrost/unidrive-cli#798: `[general] require_presence` and the presence-proof seams; `daemon run` sets it before [start]. */
    internal var presence: PresenceSettings = PresenceSettings()

    /** gkrost/unidrive-cli#860: writes a new scope to the profile's `sync_path`; null = `scope.set` answers `wrong_mode`. */
    internal var scopeConfig: ((List<String>) -> Unit)? = null

    // gkrost/unidrive-cli#860: the hold of the row-adding hydration verbs across a live scope change (ScopeWriteGate).
    private val scopeWriteGate = org.krost.unidrive.engine.ScopeWriteGate()

    internal var lock: ProcessLock? = null
    internal var db: StateDatabase? = null

    /** gkrost/unidrive-cli#581: set when a mount-mode start found state.db corrupt and moved it aside; reported by daemon.status. */
    @Volatile private var stateRecovery: StateDbRecovery? = null

    /**
     * Opens state.db. A corrupt file (gkrost/unidrive-cli#581) ends the start with [StateDbCorruptException] — except in
     * mount mode, where the owner decided the daemon recovers by itself: the damaged file is kept as
     * `state.db.corrupt-<time>`, a fresh one is opened, the engine rebuilds from the cloud listing, and the status says
     * so (including that local changes recorded only in the state are lost). Other modes only report.
     */
    private fun openStateDatabase(): StateDatabase {
        try {
            return StateDatabase(dbPath).also { it.initialize() }
        } catch (e: StateDbCorruptException) {
            if (profileMode != ProfileMode.MOUNT) throw e
            val recovery =
                try {
                    StateDbRecovery.moveAside(dbPath)
                } catch (moveFailure: java.io.IOException) {
                    // Cannot recover: report the corruption as a non-mount mode does, with the reason it could not be moved.
                    e.addSuppressed(moveFailure)
                    log.info("daemon: could not move the corrupt state.db at {} aside: {}", dbPath, moveFailure.message)
                    throw e
                }
            log.warn("daemon: {}", recovery.message)
            System.err.println("WARNING: unidrive daemon: ${recovery.message}")
            stateRecovery = recovery
            return StateDatabase(dbPath).also { it.initialize() }
        }
    }

    // archive#655: the daemon's quota snapshot for daemon.status (`quota`). It reads the cache and persists
    // through this runtime's database — the one the lifecycle opens and cleanup closes — and shares the
    // provider factory.
    private val quotaMonitor = QuotaSnapshotMonitor(quotaRefreshMs = quotaRefreshMs, provider = { servingProvider }, db = { db }, clock = quotaClock)

    private var ipcServer: IpcServer? = null
    private val closeSignal = CompletableDeferred<Unit>()

    // Counted down once cleanup() has run. Only armed after the lock is held: a start() that lost
    // the lock race (or never ran) has nothing to wait for, and a shutdown hook must not stall the
    // System.exit that path triggers.
    private val cleanupDone = java.util.concurrent.CountDownLatch(1)

    @Volatile private var lifecycleActive = false
    @Volatile private var startedAtMs: Long = 0

    // The provider this daemon serves with, once it is built: the quota refresh uses it rather than building a second
    // instance with a token state of its own (gkrost/unidrive-cli#442).
    @Volatile private var servingProvider: CloudProvider? = null

    /**
     * Runs the lifecycle until [close]. gkrost/unidrive-cli#225, #1121: the daemon's profile and build are logback properties ([stampDaemonLog]), so every
     * line of every thread carries them; the scope carries [PerScanMdc] for the `scan` id, the one key that changes.
     * Also hands the per-install log-path key its config folder and this profile's sync root (#1161), so the daemon
     * hashes under the key the one-shot commands of the install share.
     */
    suspend fun start() = withContext(PerScanMdc) { stampDaemonLog(profileName); LogPath.use(configDir, listOf(syncRoot)); lifecycle() }

    private suspend fun lifecycle() {
        Files.createDirectories(lockFile.parent)
        val acquiredLock = ProcessLock(lockFile)
        if (!acquiredLock.tryLock(ProcessLock.Mode.DAEMON)) {
            renderLockContentionAndExit(acquiredLock)
            return
        }
        lock = acquiredLock
        lifecycleActive = true

        try {
            afterProfileLockAcquired()

            // 2. Stale-mount warn (spec §3.3) — best-effort, never aborts.
            val staleMounts = StaleMountDetector.detectStaleFuseUnidriveMounts()
            if (staleMounts.isNotEmpty()) {
                System.err.println(
                    "WARNING: detected ${staleMounts.size} stale Universal Drive FUSE mount(s) " +
                        "(likely from a kill -9'd `unidrive mount` parent or prior daemon): " +
                        staleMounts.joinToString(),
                )
                // Emit one ready-to-run command per detected mount (real path,
                // not a `<path>` placeholder) so the operator can copy-paste directly.
                System.err.println("These mounts no longer serve data. Clean up with:")
                staleMounts.forEach { System.err.println("  fusermount3 -u $it") }
            }

            db = openStateDatabase()
            // Before anything is served: the one rewrite of a fragmented file holds it alone (seconds on a large drive).
            runCatching { db!!.maintainAtStart(tombstoneRetentionDays) }.onFailure { log.warn("compacting state.db at start failed", it) }

            // archive#655: seed the quota snapshot from the sync_state cache (the same tuple
            // `quota` persists), so the very first status already shows the last known
            // values flagged stale instead of nulls.
            quotaMonitor.seedFromCache(db!!)

            // issue#796: the IPC auth and the server exist before the provider, so a locked start
            // can bind the socket and take vault.unlock; the pre-provider verbs register and the
            // locked wait runs inside (see servePreProviderIpc). Token rotation stays behind the lock acquisition.
            val pre =
                servePreProviderIpc(
                    ipcTokenDir, profileName, socketPath, profileMode, vault, presence,
                    PreProviderHooks({ ipcServer = it }, { statusHandler }, { startedAtMs }, { startedAtMs = it }, { close() }, { closeSignal.await() }, { shutdownRequester = it }),
                )
            if (pre.shutDownWhileLocked) {
                // A locked daemon honored daemon.shutdown (issue#796 review): the tail's closeSignal
                // await is unreachable before an unlock, so the lifecycle ends here — the outer
                // finally releases db and lock, servePreProviderIpc closed the pre-provider IPC.
                log.info("daemon: locked start ended by shutdown; cleaning up")
                return
            }
            val server = pre.server
            val serveScope = pre.serveScope
            val hydrationLink = pre.hydrationLink
            var transferHistory = pre.transferHistory
            var historyRpc = pre.historyRpc

            // 4. Authenticate. NO socket is bound until this succeeds.
            // The trash namespace is read-only: this wrapper is the last line of that rule, whichever part of the
            // engine starts a write (the same namespace is handed to the engine, whose guard and planner ask it too).
            val trash = TrashNamespace(trashFolderName)
            // The views are a mount front-end feature: a mirror profile has no folder for them. Their roots yield to the live
            // top-level items state.db holds. A view the provider does not declare (Capability.View) is not shown at all: an
            // empty, unavailable folder would stand on every mount of a provider that never has it.
            val cloud = providerFactory()
            val viewNamespaces =
                ViewNamespaces(
                    specs = if (profileMode == ProfileMode.MOUNT) viewsTheProviderHas(cloud) else emptyList(),
                    topLevelNames = { db?.listDirectChildren("")?.map { it.path.removePrefix("/") } ?: emptyList() },
                )
            val backups =
                BackupsNamespace(backupsFolderName, enabled = showBackups && providerShowsBackups(cloud), rootAlways = backupsRootAlways)
            val provider = ReadOnlyTrashProvider(cloud, trash, viewNamespaces, backups)
            servingProvider = provider
            // archive#578: the flag wins over the profile key, same shape as --poll-interval.
            uploadConcurrencyOverride?.let { n ->
                if (!provider.overrideUploadConcurrency(n)) {
                    System.err.println(
                        "unidrive daemon: --upload-concurrency ignored — provider '${provider.id}' does not upload in parts",
                    )
                }
            }
            try {
                authenticateOrRelogin(provider, vaultRelogin, signInTarget, credentialHealthCheck) // #861: an expired Internxt session signs in with the vaulted password
            } catch (e: Exception) {
                System.err.println(daemonAuthFailureLine(profileName, e)) // #267: a profile not signed in says auth_required
                throw e
            }

            // A profile signed in before ids were kept has no account_id (AccountOwner): one identity call with the
            // credentials this start just authenticated with records it. Off the start's path and bounded: a failed or slow
            // call logs one line, the daemon serves either way and the next start tries again.
            AccountOwner.recordInBackground(serveScope, ipcTokenDir, cloud)
            try {
                // cacheKey = profileName keeps the daemon's hydration cache
                // subtree per-account and consistent with MountCommand's
                // co-daemon --cache root (also profile.name), so the FUSE
                // backing store, eviction, and crash-recovery scanner all
                // address the same files.
                // The engine is built first and the hydration layer over it (MountEngine.over(engine)), so
                // the engine's hooks into that layer go through hydrationLink, bound right after the layer
                // is built. archive#301: the enumerate-reap asks whether an upload of a path is queued or in flight
                // before it evicts that path's cache file. viewInvalidationSink fans the event to all
                // subscribers without going through the HydrationImpl flow, which is intentional: the
                // invalidation event originates outside the per-path hydration lifecycle.
                val engine = SyncEngine(
                    provider, db!!, syncRoot = syncRoot, cacheKey = profileName, syncPaths = syncPaths, maxDeletePercentage = deleteGuards.maxDeletePercentage, maxDeleteAbsolute = deleteGuards.maxDeleteAbsolute, maxDeletePerSubtreePercent = deleteGuards.maxDeletePerSubtreePercent, maxDeleteMajority = deleteGuards.maxDeleteMajority, ignoreTopLevelGuard = deleteGuards.ignoreTopLevelGuard, bulkReapGuard = deleteGuards.bulkReapGuard,
                    // gkrost/unidrive-cli#392: the provider TYPE the engine looks its audited limits up by (transfer cap,
                    // download budget). Left blank before, every daemon ran at the fallback of 4 whatever the provider.
                    providerId = cloud.id,
                    verifyIntegrity = verifyIntegrity, maxPendingAttempts = maxPendingAttempts,
                    maxBandwidthKbps = maxBandwidthKib,
                    maxConcurrentTransfersOverride = maxConcurrentTransfersOverride,
                    maxConcurrentLargeDownloadsOverride = maxConcurrentLargeDownloadsOverride,
                    standingScope = syncPaths, excludePatterns = excludePatterns, trashNamespace = trash, viewNamespaces = viewNamespaces,
                    backupsNamespace = backups,
                    mountIgnore = ignoreSettings.takeIf { profileMode == ProfileMode.MOUNT },
                    mirrorIgnore = ignoreSettings.takeIf { profileMode != ProfileMode.MOUNT },
                    uploadInFlight = hydrationLink::hasUploadSlot,
                    conflictLog = daemonConflictLog(profileName, ipcTokenDir), // #768: a conflict loser is always backed up
                    viewInvalidationSink = { changedPaths, full, moved ->
                        // A pass changed rows: the top level may hold a folder with the name of a view's root now.
                        viewNamespaces.invalidate()
                        val cap = HydrationEvent.VIEW_INVALIDATED_PATH_CAP
                        val event = if (full || changedPaths.size > cap) {
                            HydrationEvent.ViewInvalidated(paths = emptyList(), full = true)
                        } else {
                            // archive#595: the renames ride along as an additive hint; a consumer
                            // that ignores them still sees both ends in `paths`.
                            HydrationEvent.ViewInvalidated(
                                paths = changedPaths.toList(),
                                moved = moved.map { HydrationEvent.ViewInvalidated.Moved(it.from, it.to) },
                            )
                        }
                        hydrationLink.dispatchEvent(event)
                    },
                    afterRemoteDeletes = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) }, // #1319: the pass's remote deletes refresh the quota (facility on)
                )
                // archive#560 U3: the mount operations (hydration, uploads, remote folder/delete/rename and
                // the enumeration) run on MountEngine, over this engine's shared core (guard, gather,
                // enumeration: one of each per daemon). The engine itself stays for the refresh.run
                // fallback (RefreshRpcHandler, U4). See MountEngine for who owns what.
                val mount = MountEngine.over(engine)
                // The references of the views, refreshed on the serve scope; a change goes to the subscribers as a
                // view.invalidated for the view's root. Held so the poller can keep them fresh (afterTick below) and the
                // start fill below can fetch them once without a caller (gkrost/unidrive-cli#631).
                val viewCache: ViewCache? =
                    if (!viewNamespaces.isEmpty()) {
                        ViewCache(
                            scope = serveScope,
                            fetch = provider::listView,
                            limitOf = { kind -> viewNamespaces.spec(kind)?.limit ?: 1 },
                            pageCapOf = { kind -> viewNamespaces.spec(kind)?.pageCap ?: 1 },
                            ttlMs = viewTtlMs,
                            onChanged = { kind ->
                                viewNamespaces.rootPath(kind)?.let { root ->
                                    hydrationLink.dispatchEvent(HydrationEvent.ViewInvalidated(paths = listOf(root)))
                                }
                            },
                        ).also { mount.attachViews(it) }
                    } else {
                        null
                    }
                // archive#778: the pause (daemon.pause / daemon.resume); the uploads and downloads of the mount consult it
                // through the front-end, the enumeration and the refresh through the handlers below.
                val pause = mount.pause
                mount.downloadStall.timeoutMs = downloadStallTimeout.seconds * 1000 // gkrost/unidrive-cli#508
                val wrongModeReply = org.krost.unidrive.ipc.ErrorReply(error = org.krost.unidrive.ipc.IpcErrorTokens.WrongMode.token).encode()
                val mountMode = profileMode == ProfileMode.MOUNT
                // archive#652: a mount profile records its transfers; a failure to open the history is logged once and the daemon
                // runs without it. Mirror mode records none (its transfers are the sync pass's).
                transferHistory = if (mountMode) openTransferHistory() else null
                // gkrost/unidrive-cli#29: the strict-name blocks follow the provider's mode at every start, not only when an item is next delivered.
                db?.let { d ->
                    try {
                        val changed = StrictNameBlocks.reconcileAll(d, provider)
                        if (changed > 0) log.info("Strict-name mode: {} row(s) marked or cleared at start", changed)
                    } catch (e: java.sql.SQLException) {
                        log.warn("Strict-name blocks could not be reconciled at start: {}", e.message)
                    }
                }
                // archive#560 U6 (cutover): the hydration runtime exists only on a mount profile. A mirror
                // daemon constructs no hydration layer and keeps no cache — its local bytes live in
                // the sync root its reconcile owns, and every hydration verb gets wrong_mode below.
                // Upload and replay jobs outlive IPC handlers but not this daemon: hydrationUploadScope
                // keeps their scope separate so shutdown can cancel/join it without cancelling the serve scope.
                val hydration: HydrationImpl? =
                    if (mountMode) {
                        HydrationImpl(
                            mount,
                            db!!,
                            recoveryUploadScope = hydrationUploadScope(),
                            cacheMaxBytes = hydrationCacheMaxBytes,
                            uploadQueueDepth = uploadQueueDepth,
                            cacheAccessGraceMs = cacheAccessGraceMs,
                            history = transferHistory, statsFlushMs = org.krost.unidrive.hydration.HydrationStats.DEFAULT_FLUSH_MS, // gkrost/unidrive-cli#606
                        )
                    } else {
                        null
                    }
                if (hydration != null) {
                    log.info(hydrationLimitsLine(mount.transferBudgetSize, uploadQueueDepth, cacheAccessGraceMs))
                }
                val deleteSweep = DeleteSweepProgress() // gkrost/unidrive-cli#851: the released-hold sweep progress the status reports
                val sweeps = org.krost.unidrive.hydration.DeleteSweepAuthorizations(ipcTokenDir.resolve(org.krost.unidrive.hydration.DeleteSweepAuthorizations.FILE), deleteSweep = deleteSweep)
                val hydrationIpc: HydrationIpcHandler? =
                    hydration?.let { h -> // gkrost/unidrive-cli#24: the name_clash guard's first spellings persist in state.db, so a restart keeps them
                        HydrationIpcHandler(h, spellingsStore = db?.let { StateDbNameSpellingStore(it) }, deleteSweep = deleteSweep, sweeps = sweeps, markedDeleteNeedsSweep = presence.policy == org.krost.unidrive.sync.PresencePolicy.DESTRUCTIVE).also { hydrationLink.bind(h, it, db?.let { d -> MountPins(d, { p -> h.hydrate(p) }, hydrationCacheMaxBytes, serveScope, pause) }) }
                    }

                // The construction order from here on is explicit: every handler and the poller exist
                // before anything is launched on serveScope, so the launches below (the cache sweep, the
                // event collector, the upload replay, the poller) find what they signal already built.

                // sync.enumerate handler (mount-view-refresh-design.md §4.1): one-way
                // remote→state.db refresh for mount view consumers. Constructed before the
                // hydration verbs so the subscribe-triggered enumerate (below) can reuse its
                // shared in-flight guard.
                val enumerateHandler = EnumerateRpcHandler(OffLoopEnumeration(mount), serveScope, server::emit, paused = { pause.isPaused })

                // refresh.run handler (spec §4.2). Pass serveScope so refresh
                // jobs are cancelled when the daemon shuts down. Pass db so
                // the F9 `reset` parameter can clear it (keeping the rows that
                // still await upload) before re-enumeration.
                // archive#603 (U4): a mount profile's refresh.run ALWAYS takes the one-way enumerate path —
                // with or without a connected client. The enumerate is remote→state.db only: a reset
                // clears the delta cursor (the enumeration state), pending local intent stays, the last
                // good rows survive a failed or incomplete gather, and nothing is published as a
                // deletion before an authoritative completion. A mirror profile keeps the legacy
                // reconcile (its mounted flag stays false; no hydration subscriber exists there).
                val refreshHandler =
                    RefreshRpcHandler(
                        server,
                        engine,
                        db!!,
                        serveScope,
                        mountClientConnected = { profileMode == ProfileMode.MOUNT },
                        // A reset keeps the rows of uploads still under way (same hook the enumeration's reap uses).
                        uploadInFlight = { path -> hydration?.hasUploadSlot(path) ?: false },
                        paused = { pause.isPaused },
                        afterRun = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) }, // #1319: a completed refresh.run refreshes the quota (facility on)
                    )

                // The remote poll (archive#463), mount-only; built here, started below (see there). The backoff
                // starts escalated when the previous run ended in enumerate failures (archive#517 R3).
                val poller: EnumeratePoller? =
                    if (mountMode) {
                        EnumeratePoller(
                            enumerateHandler, pollIntervalMs, serveScope,
                            onNextAttempt = mount.enumerationTracker::nextAttemptAt,
                            consecutiveFailuresAtStart =
                                db!!.getSyncState(SyncEngine.ENUMERATE_FAILURE_STREAK_KEY)?.toIntOrNull() ?: 0,
                            isBusy = { refreshHandler.isInFlight() },
                            pushHealthy = provider::pushReplacesPoll,
                            awaitResumed = { pause.awaitResumed() },
                            afterTick = {
                                // gkrost/unidrive-cli#631: a list younger than its TTL is answered as it is, one past it is
                                // refreshed behind the answer — a view stays fresh even where nothing ever lists it.
                                viewCache?.let { cc -> for (kind in viewNamespaces.kinds()) cc.get(kind) }
                            },
                        )
                    } else {
                        null
                    }

                db?.let { serveScope.launch(startupIoDispatcher) { it.purgeTombstonesEvery(tombstoneRetentionDays) } } // #607: not at start only
                if (hydration != null && hydrationIpc != null) {
                    launchCacheStart(serveScope, startupIoDispatcher, { hydration.sweepCache() }, hydrationLink.pins) // archive#450, #1450

                    // archive#463: a download or upload that succeeded is a provider round trip that worked, so it cuts
                    // the poller's back-off short. A read served from the warm cache touched no network and does
                    // not (provesProviderReachable). The poller polls at most once per plain interval anyway.
                    serveScope.launch {
                        hydration.events.collect {
                            hydrationIpc.dispatchEvent(it)
                            hydrationLink.pins?.onEvent(it) // #1450: a file written through the mount meets the pin rules
                            if (it.provesProviderReachable()) poller?.providerReachable()
                        }
                    }
                }

                // Reactive remote-change detection: when the FUSE co-daemon issues hydration.subscribe on mount, run ONE guarded
                // enumerate after the reply. The enumerate pulls remote changes into state.db and, when anything changed, the
                // engine's viewInvalidationSink pushes view.invalidated back over this same subscribe stream — so a freshly-mounted
                // view reflects remote renames/deletes without a manual `refresh`, without waiting for the next poll (archive#463).
                // Serialised through the same in-flight guard as sync.enumerate/the poller, so a concurrent enumeration is skipped
                // rather than overlapped.
                // archive#603 (U4): the mount verbs exist only on a mount profile. A mirror daemon answers every
                // hydration verb and sync.enumerate with wrong_mode — the client's command gate refuses
                // before this, but nothing here may serve mount semantics on a mirror profile either.
                // The mount wiring below (handlers, subscribe-hook, upload replay, poller)
                // is mount-only; a mirror daemon keeps sync.subscribe, refresh.run (legacy reconcile)
                // and daemon.status.
                registerPinVerbs(server, hydrationLink.pins.takeIf { mountMode }, scopeWriteGate) // #1450
                for (verb in HydrationIpcHandler.VERBS) {
                    if (!mountMode) {
                        server.registerHandler(verb) { _, _ -> wrongModeReply }
                        continue
                    }
                    // The hydration layer is built above whenever mountMode holds.
                    val ipc = requireNotNull(hydrationIpc) { "mount mode without a hydration layer" }
                    server.registerHandler(verb) { connId, json ->
                        val reply = scopeWriteGate.around(verb) { ipc.handle(connectionId = connId, jsonRequest = json) } // #860: held across a scope change
                        // A READ-scope subscribe (an observer such as a status UI) never starts the enumerate:
                        // observing must not scan the remote. archive#657
                        if (verb == "hydration.subscribe" && isOkReplyLine(reply)) {
                            server.scheduleAfterReply(connId) {
                                // gkrost/unidrive-cli#437: the reply line is out — a replayed subscriber may start
                                // streaming, so the reply stays the connection's first line and the events follow it.
                                ipc.onSubscribeReplyWritten(connId)
                                if (subscribeEnumerates(server.authEnabled, server.scopeOf(connId))) {
                                    // Detached, not awaited: the post-reply hook runs on the connection's
                                    // reader coroutine, and the enumeration a fresh mount triggers can run for
                                    // hours — awaiting it here would leave the socket unread for the whole
                                    // pass (EOF unseen, close listeners delayed, the connection still counted
                                    // against the client cap). The in-flight guard still serialises it with
                                    // the sync.enumerate verb and the poller.
                                    serveScope.launch {
                                        try {
                                            enumerateHandler.runGuarded(reset = false)
                                        } catch (e: CancellationException) {
                                            throw e
                                        } catch (e: Exception) {
                                            log.warn("enumerate-on-subscribe failed", e)
                                        }
                                    }
                                }
                            }
                        }
                        reply
                    }
                }
                if (!mountMode) {
                    server.registerHandler("sync.enumerate") { _, _ -> wrongModeReply }
                }
                if (mountMode) {
                    server.registerConnectionCloseListener { connId ->
                        hydration?.onConnectionClosed(connId)
                    }
                    // A mount client's connections are never closed for being idle (its handles, subscription and refresh routing live on them).
                    server.registerIdleExemptVerbs(HydrationIpcHandler.VERBS)
                    server.registerIdleHold { hydrationIpc?.holdsConnectionState(it) == true } // what a read-scope connection holds (#926)
                    server.registerCancelOnPeerGoneVerbs(HydrationIpcHandler.CANCEL_ON_PEER_GONE_VERBS) // gkrost/unidrive-cli#760
                    hydrationIpc?.apply { start(serveScope, server::writeToConnection); onSubscriberDisconnected(server::closeConnection) }
                    server.registerConnectionCloseListener { connId ->
                        hydrationIpc?.onSubscriberDisconnect(connId)
                    }
                }

                // Engine-side upload recovery: re-enqueue rows written through the
                // mount whose upload never landed (still queued or failed when the
                // daemon last stopped). Runs before any client connects, so a
                // restart alone drains the backlog; the uploads go through the
                // same per-path serialization and daemon-wide transfer budget as
                // client-submitted ones. The co-daemon's recovery-<n> scanner
                // stays as the client-side complement for cache files the row
                // scan cannot see.
                //
                // archive#603 (U4): mount-only. A mirror daemon serves no hydration uploads to replay.
                if (mountMode) {
                    // The hydration layer is built above whenever mountMode holds.
                    val h = requireNotNull(hydration) { "mount mode without a hydration layer" }
                    serveScope.launch {
                        // archive#678: the replay walks every record with blocking file-system work and no
                        // suspension point; on the event loop it starved closeSignal.await(), so a
                        // stop waited for the whole backlog. Off the loop, and with the walk checking
                        // cancellation between records, a stop lands within one record.
                        withContext(startupIoDispatcher) {
                            try {
                                val n = h.replayPendingUploads()
                                if (n > 0) log.info("replayed {} pending upload(s) from state.db", n)
                            } catch (e: CancellationException) {
                                throw e
                            } catch (e: Exception) {
                                log.warn("pending-upload replay failed", e)
                            }
                        }
                    }
                }

                // sync.subscribe — the same wiring as SyncCommand's (gkrost/unidrive-cli#442).
                server.registerSyncSubscribeVerb()

                // history.list / history.subscribe / history.retry (archive#653, gkrost/unidrive-cli#848): the verbs over
                // the transfer history. A mirror daemon, or a mount daemon whose history did not open, answers
                // history_unavailable (never an empty list) and retry_unavailable: there is nothing to retry from.
                historyRpc =
                    HistoryRpcHandler(
                        transferHistory,
                        if (mountMode) HistoryRpcHandler.OPEN_FAILED else HistoryRpcHandler.MIRROR,
                        retry = mountHistoryRetryEngine(hydration),
                    ).also { it.register(server, serveScope) }

                // refresh.run verb (spec §4.2); the handler is constructed above.
                server.registerHandler("refresh.run") { connId, json ->
                    refreshHandler.handle(connId, json)
                }

                // share.create verb (§4.13, #615): one share link for one path, from the daemon's live provider. Both
                // modes — it needs no mount. A provider without Capability.Share answers `unsupported` and
                // daemon.status does not list the share.create capability for it (the client's visibility gate).
                val shareCapable = Capability.Share in provider.capabilities()
                ShareRpcHandler(provider).let { shareHandler -> server.registerHandler("share.create") { _, json -> shareHandler.handle(json) } }

                // sync.enumerate verb (mount-view-refresh-design.md §4.1), mount-only (archive#603: a mirror
                // daemon registered its wrong_mode refusal above). The handler is constructed above
                // (shared with the subscribe-triggered enumerate); here we expose it as an explicit verb
                // whose terminal events fan out to sync.subscribe listeners via server.emit.
                if (mountMode) {
                    server.registerHandler("sync.enumerate") { connId, json ->
                        enumerateHandler.handle(connId, json)
                    }
                }

                // Remote-change discovery (mount-view-refresh-design.md §5, archive#463), on by default in
                // `daemon run`: the notification channel is not reliable, and a mount profile has no
                // other way to learn what changed in the cloud. The enumerate path is cheap on a
                // no-change incremental delta. The first poll runs at start (catch-up after a stop or
                // an outage). Shares the sync.enumerate in-flight guard and skips while a refresh runs,
                // so it never overlaps either. Launched on serveScope so it cancels with the daemon at
                // shutdown. The backoff starts escalated when the previous run ended in enumerate
                // failures (archive#517 R3): a restart into a known-bad remote doesn't re-run the doomed
                // cycle at full cadence. Mount-only (archive#603): a mirror profile's discovery is `sync`'s
                // reconcile, not the mount-view poll (the poller is constructed above, null on a mirror).
                poller?.start()
                // gkrost/unidrive-cli#631: a view's list is fetched only when a caller asks (the cache runs nothing on a
                // timer), and a mount that serves its directories from the filesystem never asks — the view stayed empty
                // for ever. The first fill runs here, once, without waiting for anyone, through the directory so the join
                // and the counts a status reports come with it; the poller's afterTick keeps the lists fresh from then on.
                // list() answers a failed fill at once and the next tick retries, so a provider that is slow to
                // authenticate costs nothing here but a logged warning.
                val viewDirectory = mount.views
                if (viewDirectory != null) {
                    serveScope.launch {
                        for (kind in viewNamespaces.kinds()) viewDirectory.list(kind)
                    }
                }
                // archive#111: a provider with a push channel (Internxt's notifications, Dropbox's longpoll) wakes the poll when
                // something changed in the cloud. Mount-only and only while the poll is on; a mirror daemon registers nothing.
                if (poller != null && pollIntervalMs > 0) wakePollerOnRemoteChangeHint(provider, poller, pause, serveScope)
                // gkrost/unidrive-cli#202: the rows from before the content-id column learn their ids, once per profile, in the
                // background (a provider that names no content returns at once). Mount-only: only the mount's lists carry the id.
                if (mountMode) {
                    serveScope.launch {
                        withContext(startupIoDispatcher) {
                            try {
                                mount.backfillContentIds()
                            } catch (e: CancellationException) {
                                throw e
                            } catch (e: Exception) {
                                log.warn("content-id backfill failed", e)
                            }
                        }
                    }
                }

                // archive#891: one health line per interval (heap, GC, threads, enumeration, upload queue) so the
                // memory a long scan needs is visible while it happens; every 10 s while a transfer or an
                // enumeration runs (gkrost/unidrive-cli#1213). Cancelled with the serve scope.
                if (healthIntervalMs > 0) {
                    DaemonHealthLine(
                        intervalMs = healthIntervalMs,
                        scope = serveScope,
                        enumeration = {
                            mount.enumerationTracker.snapshot().let { it.state.name.lowercase() to it.items }
                        },
                        uploadQueueDepth = { hydration?.uploadHealthSnapshot()?.pending },
                        activeIntervalMs = DaemonHealthCadence.ACTIVE_MS,
                    ).start()
                }

                // credential_health (archive#586): checked off the request path, so the first status can already carry an answer.
                val credentialHealth = CredentialHealthMonitor(credentialHealthCheck, credentialHealthTtlMs, serveScope)
                credentialHealth.refreshAsync()

                // mode + capabilities (archive#603 U4): what this daemon serves, so a client can check the
                // hosting contract before it sends a verb the profile refuses (additive, read-only). Fixed for the run, so
                // rendered once here, not at every status request (gkrost/unidrive-cli#442).
                // gkrost/unidrive-cli#860: scope.get / scope.set; a mount daemon swaps its scope live, a mirror's stays as started.
                val scopeRpc = registerScopeVerbs(server, engine.mountWiring.takeIf { mountMode }, scopeWriteGate, syncPaths, scopeConfig, cloud, { trash.contains(it) || backups.contains(it) || viewNamespaces.contains(it) }, { event -> try { server.emit(serialiseHydrationEvent(event)) } catch (_: Exception) { /* subscriber gone; the in-process dispatch below still runs (an Error must propagate: the encode-site gate, gkrost/unidrive-cli#1332) */ } ; hydrationIpc?.dispatchEvent(event) }, serveScope, if (mountMode) ({ enumerateHandler.runGuarded(reset = false) }) else null)
                val trashVerbs = registerTrashRestoreVerb(server, provider, serveScope, { event -> try { server.emit(serialiseHydrationEvent(event)) } catch (_: Exception) { /* subscriber gone; the in-process dispatch below still runs (an Error must propagate: the encode-site gate, gkrost/unidrive-cli#1332) */ } ; hydrationIpc?.dispatchEvent(event) }, if (mountMode) ({ enumerateHandler.runGuarded(reset = false)?.let { it.ok && !it.skipped } == true }) else null, afterTrashDeleted = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) }) // #664; trash.empty/trash.purge refresh the quota (facility on)
                val quotaVerbs = registerQuotaRefreshVerb(server, quotaMonitor, providerHasQuota, quotaRefreshMs > 0, serveScope) + registerSetTimesVerb(server, hydration?.let { org.krost.unidrive.hydration.MountSetTimes(it, provider, hydrationLink::dispatchEvent) }, scopeWriteGate) + registerDiagnosticsVerbs(server, lockFile.parent, serveScope) // #1319: quota.refresh; #968: hydration.set_times; #1324: daemon.log_level, daemon.diag
                // The history verbs' capabilities (gkrost/unidrive-cli#848) serve only where a history is open.
                val capabilities =
                    daemonCapabilities(profileMode, hydration != null, engine.uploadIgnore != null, viewNamespaces, shareCapable, historyOpen = transferHistory != null, vaultUnlockable = vault != null, scopeSettable = scopeRpc.isSettable, internxtPassword = vault?.internxtProfile != null, trashVerbs = trashVerbs, quotaVerbs = quotaVerbs)

                // daemon.status verb (spec §4.3). protocol_version is the
                // additive cross-repo handshake field (IPC_PROTOCOL_VERSION):
                // co-clients warn/refuse on mismatch instead of failing on a
                // missing field mid-operation. provider/authenticated are the
                // account/auth state a status UI needs; the SPI carries no account
                // identity, so the provider type + name is what we can report
                // truthfully, and `authenticated` only says that credentials are
                // loaded (not that they are valid). enumeration is the progress of
                // the remote enumeration (additive, object always present). Before a
                // connection authenticates, IpcAuth answers daemon.status itself with
                // the minimal reply; this handler serves authenticated connections.
                // issue#796: the handler was registered before the provider (the locked start's
                // delegating registration); the tail swaps the full renderer in. It keeps a `locked`
                // member while the vault data is unavailable — a start still waiting is past this
                // line only after its unlock, but vault.lock on the running daemon returns here.
                statusHandler = {
                    val uptimeMs = System.currentTimeMillis() - startedAtMs
                    val clientCount = server.clientCount
                    val refreshInFlight = refreshHandler.isInFlight()
                    val refreshJobId = refreshHandler.inFlightJobId()
                    // sync_paths: the effective scope (the sync_path entries, as scope.set last changed them; empty = whole drive).
                    val syncPaths = scopeRpc.included()
                    val enumerationStatus = mount.enumerationStatus()
                    // uploads / cache / provider_health (archive#658): the engine's own account of whether everything
                    // is uploaded, how much the hydration cache holds and when the provider last answered.
                    // uploads and cache exist only where a hydration layer does (a mount profile): a mirror
                    // daemon leaves them out, and so does an upload queue that has never been read, because a
                    // front-end must never read an unknown as "nothing pending". Neither read blocks this reply
                    // behind state.db or the cache directory: the previous reading is served (uploadHealthSnapshot),
                    // and the cache walk runs off this request (bytes null until the first).
                    hydration?.requestCacheMeasurement()
                    val uploads = hydration?.uploadHealthSnapshot()?.toJson()
                    val cache = hydration?.cacheHealth()?.toJson()
                    val lastContactMs = lastProviderContactMs(enumerationStatus.lastSuccessAtMs, mount.lastProviderContactAtMs)
                    // strict_names (issue 29): present only for a provider with a strict-name mode; the count reads the rows
                    // (the same ones `uploads.blocked` lists), so a busy state.db can hold the reply briefly, like any reader.
                    // skipped (gkrost/unidrive-cli#405): the listing entries the provider leaves out — OneDrive's
                    // Personal Vault stub and its package entries. Present only while the run has skipped some.
                    val skipped =
                        (cloud as? org.krost.unidrive.EntrySkipReporting)?.skippedEntries()?.let { skipped ->
                            if (skipped.vault == 0L && skipped.packageEntries == 0L && skipped.remoteItem == 0L) null
                            else skippedEntriesJson(skipped.vault, skipped.packageEntries, skipped.remoteItem)
                        }
                    val providerHealth =
                        providerHealthJson(
                            lastContactMs,
                            provider.strictNameMode?.let { on -> strictNamesStatusJson(on, mount.strictNameBlockedCount()) },
                            skipped,
                        )
                    // credential_health (archive#586): the last offline check, or `expired` at once when the provider rejected the
                    // credentials after the check (a transfer or an enumeration failed authentication and nothing worked since).
                    val credentialReading =
                        credentialHealth.reading()
                            .withRejection(rejectionAfterSignIn(mount.authRejectedAtMs, signedInAtMs), lastContactMs)
                    // quota (archive#655): the account's storage plan snapshot. Absent entirely for providers
                    // without an account quota (ProviderMetadata hasQuota=false — localfs probes machine storage).
                    // A client-connected status request is also the refresh trigger; a quota hold (#1073) keeps
                    // the fetch running headless, past the pause rule, so the hold can release by itself.
                    if (providerHasQuota) {
                        quotaMonitor.maybeTriggerQuotaRefresh(clientCount, serveScope, paused = pause.isPaused, quotaHold = pause.current?.reason == PauseGate.QUOTA_HOLD_REASON)
                    }
                    // The typed reply (gkrost/unidrive-cli#266): members in the order the IPC contract corpus pins; a
                    // member the daemon has nothing to report is left out by its default, an always-written one that can
                    // be unknown (engine_build_time_ms, refresh_job_id, upload_concurrency, bandwidth_limit_kib) as an
                    // explicit null. The health objects ride as the kotlinx objects their builders wrote.
                    // #798: one reading of the enrolment for both presence members, so the capability list and the flag agree.
                    val presence = presenceMembers(capabilities, pre.presence)
                    DaemonStatusReply(
                        protocolVersion = IPC_PROTOCOL_VERSION,
                        contractLevel = IPC_CONTRACT_LEVEL,
                        engineVersion = BuildInfo.versionString(),
                        engineBuildTimeMs = BuildInfoReport.buildTimeMs(),
                        mode = profileMode.wireName,
                        capabilities = presence.capabilities,
                        presence = presence.status,
                        uptimeMs = uptimeMs,
                        clientsConnected = clientCount,
                        refreshInFlight = refreshInFlight,
                        refreshJobId = refreshJobId,
                        syncPaths = syncPaths,
                        provider = provider.id,
                        providerName = provider.displayName,
                        authenticated = provider.isAuthenticated,
                        enumeration = enumerationStatus.toJson(),
                        pollIntervalMs = pollIntervalMs,
                        quota = if (!providerHasQuota) null else quotaStatusJson(quotaMonitor.quotaSnapshot),
                        // uploads and cache: a mount profile's hydration layer only; uploads also only once the queue was read.
                        uploads = uploads,
                        cache = cache,
                        providerHealth = providerHealth,
                        // requests (gkrost/unidrive-cli#74): the provider's own account of its HTTP calls; absent for a
                        // provider whose HTTP layer cannot account for them, like quota.
                        requests = requestStatusJson((cloud as? org.krost.unidrive.RequestStatusReporting)?.requestStatus()),
                        credentialHealth = credentialReading.toJson(System.currentTimeMillis()),
                        // state_recovery (gkrost/unidrive-cli#581): present only when this start found state.db corrupt and moved it aside.
                        stateRecovery = stateRecovery?.let(::stateRecoveryJson),
                        // auth (unidrive-cli#387): the same reading as a sign-in question, with the profile folder the check looked in.
                        auth = authStatusOf(credentialReading.state, lockFile.parent, totpRequired = vaultRelogin?.totpRequired == true).toJson(),
                        // notifications (archive#111): the provider's remote-change push channel; `unsupported` where it has none.
                        notifications = notificationsStatusJson(provider.remoteChangeChannelStatus()),
                        // ignore (archive#660): present where the ignore rules apply; held_back counts the folders
                        // whose uploads wait for a rule file that cannot be read.
                        ignore = engine.uploadIgnore?.let { ignoreHealthJson(it.heldBack()) },
                        // trash: present only while something is in the provider's trash. The read-only folder that shows it,
                        // by the path it has now, the name it has on disk (suffixed when a live top-level item holds the
                        // configured name) and the name the profile asks for (trash_folder_name).
                        trash = trash.rootPath()?.let { trashStatusJson(it, trash.configuredName) },
                        // backups: present only while the backups folder exists (the profile shows them and the account has a
                        // backup device), as trash, with the number of devices listed in it.
                        backups =
                            backups.rootPath()?.let { root ->
                                val devices = db?.listDirectChildren(root)?.count { it.isFolder } ?: 0
                                backupsStatusJson(root, backups.configuredName, devices)
                            },
                        // views: present only while the profile shows a read-only view (Recents, ...), one object per view; the
                        // state of each is the last answer the provider gave (nothing here asks it).
                        views = hydration?.viewStatuses()?.takeIf { it.isNotEmpty() }?.let { viewsStatusJson(it) },
                        // remote_incomplete: present only while a truncated cloud object is remembered (count only, no names).
                        remoteIncomplete = mount.remoteIncompleteCount().takeIf { it > 0 }?.let { remoteIncompleteJson(it) },
                        // delete_sweep (gkrost/unidrive-cli#851): present only while a released hold's sweep is under way
                        // (the sweep's total, remaining, start time and id; counts only, no paths).
                        deleteSweep = deleteSweep.snapshot()?.toJson(),
                        // paused (archive#778): present only while the daemon is paused; uploads and quota above keep reporting.
                        paused = pause.current?.toJson(),
                        // locked (issue#796): present only while the vault data is unavailable — the
                        // paused dependents of a vault.lock, or a start that never got here.
                        locked = vault?.gate?.locked == true,
                        // archive#578: the effective part parallelism of the provider's multipart uploads
                        // (null when it does not upload in parts). Additive, read-only.
                        uploadConcurrency = provider.multipartUploadConcurrency(),
                        // gkrost/unidrive-cli#392: how many hydration downloads a client should run at once (the download
                        // budget's small-file width, the transfer cap for a while after a throttle). Additive, read-only.
                        transferBudget = mount.downloadBudget.recommended,
                        uploadBudget = mount.transferBudgetSize,
                        maxClients = server.maxClients,
                        maxRequestBytes = IpcServer.MAX_REQUEST_BYTES,
                        // gkrost/unidrive-cli#715: the byte-rate cap in KiB/s, explicit null when none. Additive; an engine without it omits it.
                        bandwidthLimitKib = maxBandwidthKib,
                        // gkrost/unidrive-cli#508: the cold downloads' no-progress limit in seconds and its source (default, config).
                        downloadStallTimeout = downloadStallTimeoutJson(downloadStallTimeout),
                        // ipc (gkrost/unidrive-cli#460): the requests each verb's handler served since the daemon started, so a
                        // client's change of verbs can be checked on a live daemon. Additive, read-only, always present.
                        ipc = ipcStatusJson(server.requestCounts()),
                        stateRows = db?.deadLiveGaugeOrNull()?.let { StateRows(it.live, it.dead) },
                    ).encode()
                }

                // ignore.explain (archive#660): a read verb; the daemon's own rules answer it, so it says what the upload path
                // decides (the mount's, or the mirror's scan and plan).
                val ignoreHandler = engine.uploadIgnore?.let { IgnoreRpcHandler(it, mount::matchingExcludePattern) }
                server.registerHandler("ignore.explain") { _, json -> ignoreHandler?.explain(json) ?: wrongModeReply }

                // daemon.pause / daemon.resume (archive#778): the daemon holds its pause in memory only. A pause stops every
                // upload, cloud download and cloud enumeration from starting (local writes stay queued, reported as
                // waiting); a transfer already running is judged by the in-flight rule. The change goes to the
                // subscribers of both streams: sync.subscribe (every mode) and hydration.subscribe (mount).
                // A pause with until_ms resumes by itself on serveScope (the timer dies with the daemon, like the pause).
                val pauseHandler =
                    PauseRpcHandler(pause, serveScope) { event ->
                        try {
                            server.emit(serialiseHydrationEvent(event))
                        } catch (_: Exception) {
                            // subscriber gone; the in-process dispatch below still runs (an Error must
                            // propagate: the encode-site gate, gkrost/unidrive-cli#1332)
                        }
                        hydrationIpc?.dispatchEvent(event)
                    }
                server.registerHandler("daemon.pause") { _, json -> pauseHandler.pause(json) }
                server.registerHandler("daemon.resume") { _, _ -> pauseHandler.resume() }
                // issue#796: vault.lock pauses the dependents through the same gate (reason
                // vault_locked, an event to the same subscribers), vault.unlock resumes them.
                pre.vaultRpc.onLocked = { pauseHandler.pauseForVaultLock() }
                pre.vaultRpc.onResumed = { pauseHandler.resumeForVaultUnlock() }
                // gkrost/unidrive-cli#1331: a vault.lock sent after a locked start's vault.unlock, while
                // this tail was still building, flipped the gate to LOCKED_RUNNING with onLocked still
                // null — dropData ran, but no one paused the dependents. Reconcile now that the wiring
                // stands: pauseForVaultLock is idempotent, so a lock that raced it is caught here or by
                // its own invoke, never twice.
                if (vault?.gate?.phase == VaultGate.Phase.LOCKED_RUNNING) pauseHandler.pauseForVaultLock()
                // #1073: the account-level hold of a full remote drive. The mount's typed remote-space refusal
                // (its Failed event with the remote_space token) arms the hold once per crossing: the snapshot
                // is reconciled full, the gate pauses with reason quota, and a release watcher refreshes the
                // quota headless on the hold's cadence until a fresh fetch shows room again. A mirror has no
                // upload queue and no hold.
                hydration?.let { h ->
                    val quotaHold = QuotaHold(pause, pauseHandler, quotaMonitor, { servingProvider }, quotaRefreshMs, serveScope)
                    serveScope.launch { h.events.collect { quotaHold.onEvent(it) } }
                }

                // auth.logout (§4.10): sign the account out while the daemon keeps running — the daemon is the
                // profile-lock holder, so the credential removal is its job (the CLI hands it over over IPC).
                // It refuses while uploads are pending (without credentials they cannot finish) and never
                // touches state.db. Both modes: a mirror daemon is signed out like a mount one.
                // One lock for both sign-out and sign-in: the IPC handlers run in parallel, and the sign-out's
                // forget + credential-file deletion must not run through a sign-in that stored credentials and
                // reloaded them (that would leave credentials in memory with no file on disk, both saying success).
                val authOneAtATime = Mutex()
                val logoutHandler =
                    AuthLogoutRpcHandler(
                        profileDir = ipcTokenDir,
                        db = db!!,
                        providerFactory = providerFactory,
                        // archive#1186: not the isAuthenticated setter, which does nothing on OneDrive, Internxt and Dropbox.
                        forgetCredentials = { provider.forgetCredentials() },
                        // #86: the refusal counts the rows `uploads.pending` counts, not the ones the keep-local rules hold back.
                        pendingRows =
                            hydration?.let { h -> { h.pendingUploadSplit() } }
                                // A mirror daemon: the exclude patterns and the standing scope keep rows local, as in the gate of a stopped profile.
                                ?: PendingGate.keepsLocalRule(excludePatterns, syncPaths).let { keepsLocal ->
                                    { PendingUploads.split(db!!.pendingUploadRows(), keepsLocal, null) }
                                },
                        oneAtATime = authOneAtATime,
                    )
                server.registerHandler(AuthLogoutRpcHandler.VERB) { connectionId, json -> logoutHandler.handle(json, SignOutCaller(server.clientOf(connectionId), server.scopeOf(connectionId), connectionId)) }

                // auth.begin / auth.complete / auth.login (§4.11, archive#813): sign the account in again while the daemon keeps
                // running. The daemon runs the CLI's own sign-in step, which stores the credentials once the provider accepted
                // them; then its own provider instance reloads them in place (no restart, the mount stays), the credential
                // check runs again and an authentication rejection from before the sign-in no longer reads as `expired`.
                val signInHandler =
                    AuthLoginRpcHandler(
                        signInTarget,
                        onSignedIn = {
                            provider.reloadCredentials()
                            signedInAtMs = System.currentTimeMillis()
                            credentialHealth.refreshNow()
                        },
                        oneAtATime = authOneAtATime,
                    )
                server.registerHandler(AuthLoginRpcHandler.BEGIN) { _, json -> signInHandler.begin(json) }
                server.registerHandler(AuthLoginRpcHandler.COMPLETE) { _, json -> signInHandler.complete(json) }
                server.registerHandler(AuthLoginRpcHandler.LOGIN) { _, json -> signInHandler.login(json) }
                vaultRelogin?.let { r -> serveScope.launch { r.watch(credentialHealthTtlMs.coerceAtLeast(1_000), { sessionExpired(credentialHealth, mount, signedInAtMs) }, signInHandler::login) } } // #861

                // auth.check (§4.12, archive#1240): the credential check goes through the daemon's own provider instance, the one that
                // holds and refreshes the token, so a CLI check never races that refresh.
                val checkHandler = AuthCheckRpcHandler(profileName, provider)
                server.registerHandler(AuthCheckRpcHandler.VERB) { _, json -> checkHandler.check(json) }

                // metrics.query (archive#654): the per-minute roll-ups of the provider's request attempts. A mount profile with an open
                // history records them; a mirror daemon (no history) answers "not recording", never zeros.
                val requestMetrics = transferHistory?.requestMetrics()
                // gkrost/unidrive-cli#392: the same attempts tell the download budget about the provider's throttles (a 429 or a
                // Retry-After), so the small-file width narrows to the transfer cap until the provider has been quiet a while.
                // Attached on every daemon, recording or not: the budget needs no history.
                provider.attachRequestMetrics(throttleObservingSink(requestMetrics, mount.downloadBudget::noteThrottle))
                val metricsHandler = MetricsRpcHandler(requestMetrics)
                server.registerHandler("metrics.query") { _, json -> metricsHandler.query(json) }

                // Bind LAST, after every handler above is registered. The socket
                // file appearing is what clients poll for before sending their
                // first verb — starting the server any earlier opens a window in
                // which a request is accepted and then silently dropped ("no
                // handler"), hanging the client that sent it. With the bind here,
                // a connect that succeeds is guaranteed a reply for every
                // documented verb; authentication, engine construction and handler
                // registration all complete before the socket exists. (A locked
                // start bound earlier to take vault.unlock — issue#796; until here its
                // other documented verbs answered vault_locked, gkrost/unidrive-cli#1329.)
                if (!pre.socketBoundEarly) server.start(serveScope) else server.unregisteredVerbReply = { null }
                startedAtMs = System.currentTimeMillis()

                System.err.println(
                    "daemon ready, pid ${ProcessHandle.current().pid()}, socket $socketPath",
                )

                closeSignal.await()
                log.info("daemon: shutting down")
            } finally {
                // Stop accepting hydration verbs and cancel in-flight request handlers first. Upload
                // workers have their own scope, so join them explicitly before cleanup closes state.db.
                phases.phase("server-close") { server.close() }
                ipcServer = null
                phases.phase("serve-join") { pre.serveJob.cancelAndJoin() }
                try {
                    phases.phase("upload-drain") { hydrationLink.hydration?.shutdownUploads(uploadDrainMs) }
                } finally {
                    // archive#652: after the uploads are joined (their last rows are queued by then), before state.db closes.
                    phases.phase("history-close") { historyRpc?.close(); closeTransferHistory(transferHistory) }
                }
            }
        } catch (e: StateDbCorruptException) {
            // The command prints the one line (stderr is also where WARN and up are logged, so no WARN here); the
            // trace stays in the log at debug (gkrost/unidrive-cli#581).
            log.info("daemon: state.db at {} is corrupt; stopping", e.dbPath)
            log.debug("daemon: state.db corrupt", e)
            throw e
        } catch (e: IpcAuth.StartupRefused) {
            // An IPC startup refusal is already reported as its one line.
            throw e
        } catch (e: Exception) {
            log.error("daemon: lifecycle error", e)
            throw e
        } finally {
            cleanup()
            cleanupDone.countDown()
        }
    }

    fun close() {
        closeSignal.complete(Unit)
    }

    /**
     * Request shutdown and block until [start]'s cleanup (IpcServer close, StateDatabase close,
     * lock release) has finished, bounded by [timeoutMs] (spec I7). For the JVM shutdown hook:
     * the JVM halts as soon as every hook returns, so a hook that only called [close] raced the
     * main thread's cleanup and could leave a stale `.lock.pid` and socket behind.
     *
     * Returns true when cleanup completed (or there was nothing to clean up), false on timeout.
     */
    fun shutdownAndWait(timeoutMs: Long = SHUTDOWN_DEADLINE_MS): Boolean {
        close()
        if (!lifecycleActive) return true
        return try {
            cleanupDone.await(timeoutMs, java.util.concurrent.TimeUnit.MILLISECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            false
        }
    }

    private fun renderLockContentionAndExit(lock: ProcessLock) {
        val lines = lockContentionLines(lock.readLiveHolderInfo(), profileName, ProcessLock.Mode.DAEMON, Os.isWindows())
        for (line in lines) System.err.println(line)
        exitProcess(1)
    }

    /**
     * archive#652: opens this mount profile's transfer history, or returns null after one WARN line: the history is never a
     * reason to refuse to serve, so every failure to open it (a file that cannot be restricted to the owner, a damaged
     * or newer database, a full disk) leaves the daemon running without one.
     */
    @Suppress("TooGenericExceptionCaught")
    private fun openTransferHistory(): TransferHistory? =
        try {
            openHistory(profileName, resolveHistoryFile(dbPath.toAbsolutePath().parent))
        } catch (e: Exception) {
            log.warn("transfer history unavailable for profile '{}' ({}: {}); the daemon runs without it", profileName, e.javaClass.simpleName, e.message)
            null
        }

    // archive#111: the push channel is best effort; a channel that cannot start leaves the daemon on its poll alone.
    // The registration suspends (a provider may refresh a token over HTTP to open its channel) instead of
    // blocking the daemon's event loop, which start() runs on.
    private suspend fun wakePollerOnRemoteChangeHint(
        provider: CloudProvider,
        poller: EnumeratePoller,
        pause: PauseGate,
        scope: kotlinx.coroutines.CoroutineScope,
    ) {
        try {
            provider.onRemoteChangeHint { poller.wake() }
            RemoteChangeChannelPause.attach(provider, pause, scope) // #1083
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("remote change hints are off: the provider's channel did not start ({}); the poll stays", e.javaClass.simpleName)
        }
    }

    // Whether the backups folder is shown: only on a mount, and only where the provider declares the backups; one INFO line
    // when the profile asks for it and the provider has none.
    private fun providerShowsBackups(cloud: CloudProvider): Boolean {
        if (profileMode != ProfileMode.MOUNT) return false
        if (Capability.Backups in cloud.capabilities()) return true
        log.info("The backups folder is not shown: the provider '{}' has no backups", cloud.id)
        return false
    }

    // The views the profile asks for that the provider declares; each one it does not is left out with one INFO line. A provider
    // that declares a kind and answers Unsupported at runtime (a server without the route) keeps it: that view is shown unavailable.
    private fun viewsTheProviderHas(cloud: CloudProvider): List<ViewSpec> {
        if (views.isEmpty()) return views
        val declared = cloud.capabilities()
        val (kept, dropped) = views.partition { Capability.View(it.kind) in declared }
        for (spec in dropped) {
            log.info("The {} view is not shown: the provider '{}' has no such view", ViewNamespaces.wireName(spec.kind), cloud.id)
        }
        return kept
    }

    /** archive#652: writes what is queued and closes the history file. Bounded by the history's own close; never throws. */
    @Suppress("TooGenericExceptionCaught")
    private fun closeTransferHistory(history: TransferHistory?) {
        try {
            history?.close()
        } catch (e: Exception) {
            log.warn("closing the transfer history of profile '{}' failed: {}", profileName, e.message)
        }
    }

    internal var phases = ShutdownPhases({ log.info(it) }, debug = { msg, t -> log.debug(msg, t) })
    internal var closeDatabase: (StateDatabase) -> Unit = { it.close() } // test seam
    internal fun cleanup() {
        phases.quietly("ipc-close") { ipcServer?.close() }
        ipcServer = null
        // gkrost/unidrive-cli#455: the provider's notification channel and HTTP client end with the daemon, not with the JVM: an in-process restart (and every test) would otherwise keep them open.
        phases.quietly("provider-close") { servingProvider?.close() }
        servingProvider = null
        phases.quietly("quota-persist") { quotaMonitor.retryQuotaPersist(db) }
        phases.quietly("database-close") { db?.let(closeDatabase) }
        db = null
        phases.quietly("lock-release") { lock?.unlock() }
        lock = null
    }

    companion object {
        /** gkrost/unidrive-cli#72: the cleanup headroom of a stop (spec I7), on top of the upload drain. */
        const val SHUTDOWN_CLEANUP_MS: Long = 10_000

        /** Spec I7: the whole stop, the upload drain (gkrost/unidrive-cli#72) plus the cleanup headroom it had before. */
        const val SHUTDOWN_DEADLINE_MS: Long = HydrationImpl.UPLOAD_DRAIN_MS + SHUTDOWN_CLEANUP_MS

        /** archive#652: the transfer history's file, in the profile's state folder next to state.db. */
        const val HISTORY_FILE_NAME = "history.db"

        // Cross-repo IPC wire-protocol version, surfaced as the additive
        // protocol_version field in the daemon.status reply so co-clients
        // (Rust FUSE crate, C# CfAPI client) can warn/refuse on mismatch
        // instead of failing on a missing field mid-operation. Bump ONLY on
        // a breaking wire change; additive fields do not bump it. The golden
        // corpus under src/test/resources/ipc-contract/ pins the current
        // shape (IpcContractCorpusTest). Version 2 authenticates every
        // connection (IpcAuth, docs/dev/specs/ipc-authentication.md).
        const val IPC_PROTOCOL_VERSION: Int = IpcAuth.PROTOCOL_VERSION

        // contract_level (gkrost/unidrive-cli#445): an integer raised by one with every additive IPC change (a new
        // verb, capability or field), so a client orders engine builds by what they answer; protocol_version moves only
        // on a breaking change and engine_version does not order dev builds. IpcContractLevelTest pins the IPC surface
        // of each level and fails on a change without a raise (8: #851; 9: #848's history verbs; 31: #266's error split; 32: #606's cache stats; 33 PROVISIONAL, #798; 34: trash.empty and trash.purge; 35: #1329's vault_locked, #1331's daemon.resume refused while locked, #1334's and #1348's invalid_reset for refresh.run and sync.enumerate; 38: #1319's quota.refresh; 39: #968's hydration.set_times and #1324's daemon.log_level and daemon.diag, shared with #1413 item 1).
        const val IPC_CONTRACT_LEVEL: Int = 39

        /**
         * Whether a successful `hydration.subscribe` is followed by the one guarded enumerate: only for a
         * full-scope connection, or for a server started without IPC authentication (none of this engine's
         * daemons does). With authentication on, anything but `full`, an unknown scope included, does not
         * enumerate.
         */
        internal fun subscribeEnumerates(
            authEnabled: Boolean,
            scope: String?,
        ): Boolean = !authEnabled || scope == IpcAuth.Scope.FULL.wire
    }
}
