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
import org.krost.unidrive.engine.RemoteEnumeration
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
import org.krost.unidrive.sync.BandwidthLimits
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
import org.krost.unidrive.sync.mountCoreHost
import org.krost.unidrive.telemetry.TransferHistory
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.ignore.UploadIgnore
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path

/**
 * Per-profile daemon lifecycle, apart from the picocli wiring so tests can construct it
 * (docs/dev/specs/unidrive-daemon-design.md §3).
 *
 * 1. Acquire ProcessLock(DAEMON); on contention print the holder and exit 1.
 * 2. Warn about stale FUSE mounts (never aborts).
 * 3. Open the state database.
 * 4. Issue the IPC tokens and register the pre-provider verbs (servePreProviderIpc). A locked start (vault
 *    with no answering source) binds the socket here: daemon.status in its locked shape, the vault and
 *    presence verbs and daemon.shutdown; every other documented verb answers vault_locked until step 6.
 * 5. Authenticate the provider. Except after a locked start, no socket is bound until this succeeds.
 * 6. Register the handlers, then bind IpcServer LAST, so a client that can connect gets a reply to every
 *    documented verb.
 * 7. Serve until close().
 * 8. Shut down within SHUTDOWN_DEADLINE_MS: close the IPC server, give the transferring uploads up to
 *    HydrationImpl.UPLOAD_DRAIN_MS, cancel the rest, release state.db, socket and lock.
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
    // `daemon_poll_seconds`. > 0: one enumerate per interval on serveScope, under the sync.enumerate in-flight guard.
    // 0 = off, the default so that tests do not poll.
    private val pollIntervalMs: Long = 0,
    // Interval of the health log line; 0 = off.
    private val healthIntervalMs: Long = 0,
    // `hydration_cache_max_bytes`; 0 = unlimited, below 0 = no content cache.
    private val hydrationCacheMaxBytes: Long = HydrationImpl.DEFAULT_CACHE_MAX_BYTES,
    // `max_concurrent_transfers`; null = the provider's audited cap, clamped at the engine's guard. Does not change daemon.status
    // `transfer_budget` (the download width).
    private val maxConcurrentTransfersOverride: Int? = null,
    private val maxConcurrentLargeDownloadsOverride: Int? = null,
    // `upload_queue_depth`: bound of the waiting uploads before open_write back-pressures.
    private val uploadQueueDepth: Int = HydrationImpl.DEFAULT_UPLOAD_QUEUE_DEPTH,
    // `cache_access_grace_ms`: how long a cache file stays un-evictable after its last use.
    private val cacheAccessGraceMs: Long = HydrationImpl.CACHE_ACCESS_GRACE_MS,
    private val tombstoneRetentionDays: Int = DEFAULT_TOMBSTONE_RETENTION_DAYS, // #863
    // `download_stall_timeout`: the cold downloads' no-progress limit and its source.
    private val downloadStallTimeout: org.krost.unidrive.sync.DownloadStallTimeout = org.krost.unidrive.sync.DownloadStallTimeout.DEFAULT,
    private val deleteGuards: DeleteGuards = DeleteGuards(),
    // Resolved and gated by `daemon run`. A mount daemon serves the hydration verbs, sync.enumerate and the poller;
    // a mirror daemon refuses the mount verbs (wrong_mode) and keeps refresh.run's reconcile.
    private val profileMode: ProfileMode,
    // The profile's config folder: the IPC token files are written here at every start, before the socket listens
    // (docs/dev/specs/ipc-authentication.md).
    private val ipcTokenDir: Path = lockFile.parent,
    // `quota_refresh_minutes` in ms; 0 = daemon.status `quota` renders from the cache only and never refreshes.
    private val quotaRefreshMs: Long = 15 * 60_000L,
    // false keeps the `quota` field absent from daemon.status.
    private val providerHasQuota: Boolean = true,
    // The quota snapshot's clock: instants, TTL and quota.refresh's floor.
    private val quotaClock: () -> Long = System::currentTimeMillis,
    // Offline; run at most once per TTL, never inside a status request. null = `credential_health` reports `unknown`.
    private val credentialHealthCheck: (() -> CredentialHealth)? = null,
    private val credentialHealthTtlMs: Long = 60_000L,
    // A mount daemon applies these to its uploads, a mirror daemon to its scan and plan; null = off, the built-in
    // excludes stay plain patterns.
    private val ignoreSettings: IgnoreSettings? = UploadIgnore.settingsFor(honorGitignore = false, accountRules = emptyList()),
    // Name of the read-only trash folder; null = "Papierkorb".
    private val trashFolderName: String? = null,
    // Read-only virtual folders (Recents, ...), mount-only.
    private val views: List<ViewSpec> = emptyList(),
    // The read-only backups folder: mount-only, and only for a provider with Capability.Backups.
    private val showBackups: Boolean = false,
    private val backupsFolderName: String? = null,
    // `show_backups = true` (not `auto`): the root stays while empty.
    private val backupsRootAlways: Boolean = false,
    // How long a view's references are answered before a listing starts a refresh.
    private val viewTtlMs: Long = ViewCache.DEFAULT_TTL_MS,
    // How a start that loses the profile lock ends the process (a seam for tests, which cannot exit).
    private val exitProcess: (Int) -> Unit = { code -> System.exit(code) },
    // Runs the startup replay's and cache sweep's blocking walks.
    private val startupIoDispatcher: CoroutineDispatcher = kotlinx.coroutines.Dispatchers.IO,
    private val afterProfileLockAcquired: () -> Unit = {},
    // --upload-concurrency; overrides the profile key.
    private val uploadConcurrencyOverride: Int? = null,
    private val bandwidthLimits: BandwidthLimits = BandwidthLimits(),
    // How long a stop waits for transferring uploads before it cancels them.
    private val uploadDrainMs: Long = HydrationImpl.UPLOAD_DRAIN_MS,
    // The per-install config folder holding the log-path key (the one-shot commands use the same one).
    private val configDir: Path = ipcTokenDir,
    private val verifyIntegrity: Boolean = false,
    private val maxPendingAttempts: Int = org.krost.unidrive.sync.model.PendingLocal.MAX_ATTEMPTS,
) {
    private val log = LoggerFactory.getLogger(DaemonRuntime::class.java)

    // daemon.status renderer: the locked shape while null, the full one after.
    @Volatile
    private var statusHandler: (suspend () -> String)? = null

    /** Who sent `daemon.shutdown`, as `name (scope wire)`; null without it. The run record's stop line reads it. */
    @Volatile internal var shutdownRequester: String? = null

    /** Seam: opens the transfer history (default retention 90 days or 200 MB). [resolveHistoryFile] first renames an old telemetry.db. */
    internal var openHistory: (profile: String, file: Path) -> TransferHistory =
        { profile, file -> TransferHistory.open(profile, file) }
    internal var resolveHistoryFile: (Path) -> Path = org.krost.unidrive.telemetry.HistoryFileMigration::resolve

    /** What the sign-in verbs sign in, set before [start]; null answers them `sign_in_unavailable`. */
    internal var signInTarget: ProfileTarget? = null

    /** Set for an Internxt profile: sign-in with the vaulted password. */
    internal var vaultRelogin: InternxtVaultRelogin? = null

    // When a sign-in through this daemon last loaded new credentials; an earlier rejection is history.
    @Volatile
    private var signedInAtMs: Long? = null

    /**
     * Non-null when vault.enc exists, set before [start]: registers vault.unlock / vault.lock and advertises
     * `vault-unlock:v1`. The gate starts locked exactly on a locked start, which defers the provider tail to
     * vault.unlock.
     */
    internal var vault: DaemonVault? = null

    /** `[general] require_presence` and the presence-proof seams; set before [start]. */
    internal var presence: PresenceSettings = PresenceSettings()

    /** Writes a new scope to `sync_path`; null = `scope.set` answers `wrong_mode`. */
    internal var scopeConfig: ((List<String>) -> Unit)? = null

    // Holds the row-adding hydration verbs across a live scope change.
    private val scopeWriteGate = org.krost.unidrive.engine.ScopeWriteGate()

    internal var lock: ProcessLock? = null
    internal var db: StateDatabase? = null
    @Volatile internal var daemonHost: DaemonHost? = null // what the lifecycle built its mount on; read by tests

    // Set when a mount start moved a corrupt state.db aside; reported by daemon.status.
    @Volatile private var stateRecovery: StateDbRecovery? = null

    /**
     * A corrupt state.db ends the start with [StateDbCorruptException], except in mount mode (owner decision): the
     * file is kept as `state.db.corrupt-<time>`, a fresh one is rebuilt from the cloud listing, and the status says
     * that local changes recorded only in the state are lost.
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
                    // Cannot recover: report the corruption, with why the file could not be moved.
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

    // Persists through this runtime's database.
    private val quotaMonitor = QuotaSnapshotMonitor(quotaRefreshMs = quotaRefreshMs, provider = { servingProvider }, db = { db }, clock = quotaClock)

    private var ipcServer: IpcServer? = null
    private val closeSignal = CompletableDeferred<Unit>()

    // Armed only once the lock is held: a start() that lost the lock race must not make the shutdown hook stall.
    private val cleanupDone = java.util.concurrent.CountDownLatch(1)

    @Volatile private var lifecycleActive = false
    @Volatile private var startedAtMs: Long = 0

    // The quota refresh uses this instance: a second one would have a token state of its own.
    @Volatile private var servingProvider: CloudProvider? = null

    /**
     * Runs the lifecycle until [close]. Profile and build are logback properties ([stampDaemonLog]), so every
     * thread's lines carry them; [PerScanMdc] carries the `scan` id.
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

            // 2. Stale-mount warning.
            val staleMounts = StaleMountDetector.detectStaleFuseUnidriveMounts()
            if (staleMounts.isNotEmpty()) {
                System.err.println(
                    "WARNING: detected ${staleMounts.size} stale Universal Drive FUSE mount(s) " +
                        "(likely from a kill -9'd `unidrive mount` parent or prior daemon): " +
                        staleMounts.joinToString(),
                )
                // The real path, so each command can be pasted as is.
                System.err.println("These mounts no longer serve data. Clean up with:")
                staleMounts.forEach { System.err.println("  fusermount3 -u $it") }
            }

            db = openStateDatabase()
            // Before anything is served: the rewrite of a fragmented file holds it alone (seconds on a large drive).
            runCatching { db!!.maintainAtStart(tombstoneRetentionDays) }.onFailure { log.warn("compacting state.db at start failed", it) }

            // So the first status already shows the last known quota, flagged stale.
            quotaMonitor.seedFromCache(db!!)

            // IPC auth and server exist before the provider, so a locked start can bind and take vault.unlock; the locked
            // wait runs inside servePreProviderIpc. Token rotation stays behind the lock acquisition.
            val pre =
                servePreProviderIpc(
                    ipcTokenDir, profileName, socketPath, profileMode, vault, presence,
                    PreProviderHooks({ ipcServer = it }, { statusHandler }, { startedAtMs }, { startedAtMs = it }, { close() }, { closeSignal.await() }, { shutdownRequester = it }),
                )
            if (pre.shutDownWhileLocked) {
                // daemon.shutdown while locked: the tail's closeSignal await is never reached, so the lifecycle ends here.
                log.info("daemon: locked start ended by shutdown; cleaning up")
                return
            }
            val server = pre.server
            val serveScope = pre.serveScope
            val hydrationLink = pre.hydrationLink
            var transferHistory = pre.transferHistory
            var historyRpc = pre.historyRpc

            // 4. Authenticate. This wrapper is the last line of the trash's read-only rule, whichever part of the engine
            // starts a write.
            val trash = TrashNamespace(trashFolderName)
            // Views are mount-only; their roots yield to live top-level items. One the provider does not declare is not
            // shown at all.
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

            // A profile signed in before ids were kept has no account_id: record it off the start path. A failure logs one
            // line and the next start tries again.
            AccountOwner.recordInBackground(serveScope, ipcTokenDir, cloud)
            try {
                // The hydration layer is built over the host; the host reaches back through hydrationLink, bound below.
                val host = buildMountHost(provider, cloud.id, trash, viewNamespaces, backups, hydrationLink).also { daemonHost = it }
                // One guard, gather and enumeration per daemon, shared with the host.
                val mount = MountEngine.over(host.mountHost)
                // Refreshed on the serve scope; a change goes out as view.invalidated for the view's root.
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
                // The mount's front-end consults the pause; the enumeration and refresh through the handlers below.
                val pause = mount.pause
                mount.downloadStall.timeoutMs = downloadStallTimeout.seconds * 1000 // gkrost/unidrive-cli#508
                val wrongModeReply = org.krost.unidrive.ipc.ErrorReply(error = org.krost.unidrive.ipc.IpcErrorTokens.WrongMode.token).encode()
                val mountMode = profileMode == ProfileMode.MOUNT
                // Only a mount records transfers: a mirror's transfers are the sync pass's.
                transferHistory = if (mountMode) openTransferHistory() else null
                // Strict-name blocks follow the provider's mode at every start, not only when an item is next delivered.
                db?.let { d ->
                    try {
                        val changed = StrictNameBlocks.reconcileAll(d, provider)
                        if (changed > 0) log.info("Strict-name mode: {} row(s) marked or cleared at start", changed)
                    } catch (e: java.sql.SQLException) {
                        log.warn("Strict-name blocks could not be reconciled at start: {}", e.message)
                    }
                }
                // Mount only: a mirror's local bytes live in the sync root its reconcile owns. hydrationUploadScope is separate
                // so shutdown can cancel and join the uploads without cancelling the serve scope.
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

                // Every handler and the poller exist before anything is launched on serveScope, so the launches below find
                // what they signal.

                // sync.enumerate: one-way remote→state.db refresh. Built before the hydration verbs, whose subscribe-triggered
                // enumerate shares its in-flight guard.
                val enumerateHandler = EnumerateRpcHandler(OffLoopEnumeration(mount), serveScope, server::emit, paused = { pause.isPaused })

                // refresh.run. db lets `reset` clear it, keeping the rows that still await upload. A mount profile always takes
                // the one-way enumerate path: pending local intent stays, the last good rows survive a failed or incomplete
                // gather, and nothing is published as a deletion before an authoritative completion. A mirror keeps the
                // reconcile.
                val refreshHandler =
                    RefreshRpcHandler(
                        server,
                        host.enumeration,
                        db!!,
                        serveScope,
                        mirror = host.mirror,
                        mountProfile = { profileMode == ProfileMode.MOUNT },
                        // A reset keeps the rows of uploads still under way.
                        uploadInFlight = { path -> hydration?.hasUploadSlot(path) ?: false },
                        paused = { pause.isPaused },
                        afterRun = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) }, // #1319: a completed refresh.run refreshes the quota (facility on)
                    )

                // Built here, started below. The backoff starts escalated when the previous run ended in enumerate failures.
                val poller: EnumeratePoller? =
                    if (mountMode) {
                        EnumeratePoller(
                            enumerateHandler, pollIntervalMs, serveScope,
                            onNextAttempt = mount.enumerationTracker::nextAttemptAt,
                            consecutiveFailuresAtStart =
                                db!!.getSyncState(RemoteEnumeration.FAILURE_STREAK_KEY)?.toIntOrNull() ?: 0,
                            isBusy = { refreshHandler.isInFlight() },
                            pushHealthy = provider::pushReplacesPoll,
                            awaitResumed = { pause.awaitResumed() },
                            afterTick = {
                                // Refreshed behind the answer once past its TTL, so a view stays fresh where nothing lists it.
                                viewCache?.let { cc -> for (kind in viewNamespaces.kinds()) cc.get(kind) }
                            },
                        )
                    } else {
                        null
                    }

                hydration?.let { h ->
                    try {
                        h.settleStagedWrites()
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        LogPath.warn(log, "staged-write settle at start failed ({})", e.javaClass.simpleName, LogPath.atDebug(e))
                    }
                }
                db?.let { serveScope.launch(startupIoDispatcher) { it.purgeTombstonesEvery(tombstoneRetentionDays) } } // #607: not at start only
                if (hydration != null && hydrationIpc != null) {
                    launchCacheStart(serveScope, startupIoDispatcher, { hydration.sweepCache() }, hydrationLink.pins) // archive#450, #1450

                    // A transfer that succeeded proves the provider reachable and cuts the poller's back-off short (a warm cache
                    // read does not).
                    serveScope.launch {
                        hydration.events.collect {
                            hydrationLink.dispatchEvent(it)
                            if (it.provesProviderReachable()) poller?.providerReachable()
                        }
                    }
                }

                // A co-daemon's hydration.subscribe runs one enumerate after the reply, so a fresh mount shows remote changes
                // without waiting for a poll; the in-flight guard skips it while another enumeration runs.
                // The mount wiring below (handlers, subscribe hook, upload replay, poller) is mount-only: a mirror daemon
                // answers every hydration verb and sync.enumerate with wrong_mode, and serves no mount semantics.
                registerPinVerbs(server, hydrationLink.pins.takeIf { mountMode }, scopeWriteGate) // #1450
                for (verb in HydrationIpcHandler.VERBS) {
                    if (!mountMode) {
                        server.registerHandler(verb) { _, _ -> wrongModeReply }
                        continue
                    }
                    // Built above whenever mountMode holds.
                    val ipc = requireNotNull(hydrationIpc) { "mount mode without a hydration layer" }
                    server.registerHandler(verb) { connId, json ->
                        val reply = scopeWriteGate.around(verb) { ipc.handle(connectionId = connId, jsonRequest = json) } // #860: held across a scope change
                        // A READ-scope subscribe (an observer) must not scan the remote.
                        if (verb == "hydration.subscribe" && isOkReplyLine(reply)) {
                            server.scheduleAfterReply(connId) {
                                // The reply stays the connection's first line; events follow it.
                                ipc.onSubscribeReplyWritten(connId)
                                if (subscribeEnumerates(server.authEnabled, server.scopeOf(connId))) {
                                    // Detached: this hook runs on the connection's reader coroutine and the enumeration can take hours. Awaited,
                                    // EOF would go unseen and the connection keep counting against the client cap.
                                    serveScope.launch {
                                        try {
                                            enumerateHandler.runGuarded(reset = false)
                                        } catch (e: CancellationException) {
                                            throw e
                                        } catch (e: Exception) {
                                            LogPath.warn(log, "enumerate-on-subscribe failed ({})", e.javaClass.simpleName, LogPath.atDebug(e))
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

                // Re-enqueue mount writes whose upload never landed, before any client connects; same per-path serialization
                // and transfer budget as client uploads. The co-daemon's recovery scanner covers cache files the rows miss.
                if (mountMode) {
                    // Built above whenever mountMode holds.
                    val h = requireNotNull(hydration) { "mount mode without a hydration layer" }
                    serveScope.launch {
                        // The replay's blocking walk has no suspension point: on the event loop it would starve closeSignal.await()
                        // and a stop would wait for the whole backlog. It checks cancellation between records.
                        withContext(startupIoDispatcher) {
                            try {
                                val n = h.replayPendingUploads()
                                if (n > 0) log.info("replayed {} pending upload(s) from state.db", n)
                            } catch (e: CancellationException) {
                                throw e
                            } catch (e: Exception) {
                                LogPath.warn(log, "pending-upload replay failed ({})", e.javaClass.simpleName, LogPath.atDebug(e))
                            }
                        }
                    }
                }

                // sync.subscribe, wired as in SyncCommand.
                server.registerSyncSubscribeVerb()

                // Without an open history (mirror, or open failed) these answer history_unavailable, never an empty list, and
                // retry_unavailable.
                historyRpc =
                    HistoryRpcHandler(
                        transferHistory,
                        if (mountMode) HistoryRpcHandler.OPEN_FAILED else HistoryRpcHandler.MIRROR,
                        retry = mountHistoryRetryEngine(hydration),
                    ).also { it.register(server, serveScope) }

                // refresh.run (spec §4.2).
                server.registerHandler("refresh.run") { connId, json ->
                    refreshHandler.handle(connId, json)
                }

                // share.create, both modes. Without Capability.Share it answers `unsupported` and daemon.status omits the
                // capability.
                val shareCapable = Capability.Share in provider.capabilities()
                ShareRpcHandler(provider).let { shareHandler -> server.registerHandler("share.create") { _, json -> shareHandler.handle(json) } }

                // sync.enumerate, mount-only; its terminal events fan out to sync.subscribe listeners.
                if (mountMode) {
                    server.registerHandler("sync.enumerate") { connId, json ->
                        enumerateHandler.handle(connId, json)
                    }
                }

                // On by default: a mount profile has no other reliable way to learn of cloud changes. The first poll catches up
                // at start; shares the sync.enumerate guard and skips while a refresh runs.
                poller?.start()
                // A view's list is otherwise fetched only when a caller asks, and a mount serving directories from the
                // filesystem never asks: fill once here without waiting. A failed fill is retried by the next poll tick.
                val viewDirectory = mount.views
                if (viewDirectory != null) {
                    serveScope.launch {
                        for (kind in viewNamespaces.kinds()) viewDirectory.list(kind)
                    }
                }
                // A push channel wakes the poll on a cloud change; mount-only, and only while the poll is on.
                if (poller != null && pollIntervalMs > 0) wakePollerOnRemoteChangeHint(provider, poller, pause, serveScope)
                // Rows without a content id learn it, once per profile, in the background. Mount-only.
                if (mountMode) {
                    serveScope.launch {
                        withContext(startupIoDispatcher) {
                            try {
                                mount.backfillContentIds()
                            } catch (e: CancellationException) {
                                throw e
                            } catch (e: Exception) {
                                LogPath.warn(log, "content-id backfill failed ({})", e.javaClass.simpleName, LogPath.atDebug(e))
                            }
                        }
                    }
                }

                // Heap, GC, threads, enumeration and upload queue; every 10 s while a transfer or enumeration runs.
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

                // Checked off the request path, so the first status can already answer.
                val credentialHealth = CredentialHealthMonitor(credentialHealthCheck, credentialHealthTtlMs, serveScope)
                credentialHealth.refreshAsync()

                // What this daemon serves, so a client can check before it sends a refused verb. Fixed for the run.
                val scopeRpc = registerScopeVerbs(server, host.mountHost.mountWiring.takeIf { mountMode }, scopeWriteGate, syncPaths, scopeConfig, cloud, { trash.contains(it) || backups.contains(it) || viewNamespaces.contains(it) }, { event -> try { server.emit(serialiseHydrationEvent(event)) } catch (_: Exception) { /* subscriber gone; the in-process dispatch below still runs (an Error must propagate: the encode-site gate, gkrost/unidrive-cli#1332) */ } ; hydrationIpc?.dispatchEvent(event) }, serveScope, if (mountMode) ({ enumerateHandler.runGuarded(reset = false) }) else null)
                val trashVerbs = registerTrashRestoreVerb(server, provider, serveScope, { event -> try { server.emit(serialiseHydrationEvent(event)) } catch (_: Exception) { /* subscriber gone; the in-process dispatch below still runs (an Error must propagate: the encode-site gate, gkrost/unidrive-cli#1332) */ } ; hydrationIpc?.dispatchEvent(event) }, if (mountMode) ({ enumerateHandler.runGuarded(reset = false)?.let { it.ok && !it.skipped } == true }) else null, afterTrashDeleted = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) }) // #664; trash.empty/trash.purge refresh the quota (facility on)
                val quotaVerbs = registerQuotaRefreshVerb(server, quotaMonitor, providerHasQuota, quotaRefreshMs > 0, serveScope) + registerSetTimesVerb(server, hydration?.let { org.krost.unidrive.hydration.MountSetTimes(it, provider, hydrationLink::dispatchEvent) }, scopeWriteGate) + registerDiagnosticsVerbs(server, lockFile.parent, serveScope) // #1319: quota.refresh; #968: hydration.set_times; #1324: daemon.log_level, daemon.diag
                // History capabilities only where a history is open.
                val capabilities =
                    daemonCapabilities(profileMode, hydration != null, host.uploadIgnore != null, viewNamespaces, shareCapable, historyOpen = transferHistory != null, vaultUnlockable = vault != null, scopeSettable = scopeRpc.isSettable, internxtPassword = vault?.internxtProfile != null, trashVerbs = trashVerbs, quotaVerbs = quotaVerbs)

                // daemon.status (spec §4.3). protocol_version is the cross-repo handshake. `authenticated` says only that
                // credentials are loaded, not that they are valid. Unauthenticated connections never get here: IpcAuth answers
                // them with the minimal reply.
                // The handler was registered before the provider; this swaps in the full renderer. It keeps `locked` while
                // the vault data is unavailable (vault.lock on a running daemon).
                statusHandler = {
                    val uptimeMs = System.currentTimeMillis() - startedAtMs
                    val clientCount = server.clientCount
                    val refreshInFlight = refreshHandler.isInFlight()
                    val refreshJobId = refreshHandler.inFlightJobId()
                    // Empty = whole drive.
                    val syncPaths = scopeRpc.included()
                    val enumerationStatus = mount.enumerationStatus()
                    // uploads / cache exist only with a hydration layer, uploads also only once the queue was read: a front-end
                    // must never read unknown as "nothing pending". Neither read blocks this reply: the previous reading is
                    // served and the cache walk runs off the request (bytes null until the first).
                    hydration?.requestCacheMeasurement()
                    val uploads = hydration?.uploadHealthSnapshot()?.toJson()
                    val cache = hydration?.cacheHealth()?.toJson()
                    val lastContactMs = lastProviderContactMs(enumerationStatus.lastSuccessAtMs, mount.lastProviderContactAtMs)
                    // strict_names: only for a provider with that mode; the count reads rows, so a busy state.db can hold the
                    // reply briefly. skipped: listing entries the provider leaves out (OneDrive's Personal Vault stub, packages).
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
                    // `expired` at once when the provider rejected the credentials after the last offline check.
                    val credentialReading =
                        credentialHealth.reading()
                            .withRejection(rejectionAfterSignIn(mount.authRejectedAtMs, signedInAtMs), lastContactMs)
                    // Absent for providers without an account quota. A status request also triggers the refresh; a quota hold
                    // keeps it running headless, past the pause rule, so the hold can release itself.
                    if (providerHasQuota) {
                        quotaMonitor.maybeTriggerQuotaRefresh(clientCount, serveScope, paused = pause.isPaused, quotaHold = pause.current?.reason == PauseGate.QUOTA_HOLD_REASON)
                    }
                    // Members in the order the IPC contract corpus pins. One with nothing to report is left out by its default; an
                    // always-written one that can be unknown (engine_build_time_ms, refresh_job_id, upload_concurrency,
                    // bandwidth_limit_kib) is an explicit null.
                    // Both presence members come from one reading of the enrolment.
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
                        // Mount only; uploads only once the queue was read.
                        uploads = uploads,
                        cache = cache,
                        providerHealth = providerHealth,
                        // Absent when the provider's HTTP layer cannot account for its requests.
                        requests = requestStatusJson((cloud as? org.krost.unidrive.RequestStatusReporting)?.requestStatus()),
                        credentialHealth = credentialReading.toJson(System.currentTimeMillis()),
                        // Only when this start moved a corrupt state.db aside.
                        stateRecovery = stateRecovery?.let(::stateRecoveryJson),
                        // The credential reading as a sign-in question.
                        auth = authStatusOf(credentialReading.state, lockFile.parent, totpRequired = vaultRelogin?.totpRequired == true).toJson(),
                        // `unsupported` where the provider has no push channel.
                        notifications = notificationsStatusJson(provider.remoteChangeChannelStatus()),
                        // held_back counts folders whose uploads wait for an unreadable rule file.
                        ignore = host.uploadIgnore?.let { ignoreHealthJson(it.heldBack()) },
                        // Only while the provider's trash holds something. The folder name is suffixed when a live top-level item holds
                        // the configured one.
                        trash = trash.rootPath()?.let { trashStatusJson(it, trash.configuredName) },
                        // Only while the backups folder exists.
                        backups =
                            backups.rootPath()?.let { root ->
                                val devices = db?.listDirectChildren(root)?.count { it.isFolder } ?: 0
                                backupsStatusJson(root, backups.configuredName, devices)
                            },
                        // Only with a view shown; each state is the provider's last answer.
                        views = hydration?.viewStatuses()?.takeIf { it.isNotEmpty() }?.let { viewsStatusJson(it) },
                        // Count only, no names.
                        remoteIncomplete = mount.remoteIncompleteCount().takeIf { it > 0 }?.let { remoteIncompleteJson(it) },
                        // Only while a released hold's sweep runs; counts, no paths.
                        deleteSweep = deleteSweep.snapshot()?.toJson(),
                        // uploads and quota keep reporting while paused.
                        paused = pause.current?.toJson(),
                        // Set after vault.lock, or by a start that never got here.
                        locked = vault?.gate?.locked == true,
                        // null when the provider does not upload in parts.
                        uploadConcurrency = provider.multipartUploadConcurrency(),
                        // How many hydration downloads a client should run at once.
                        transferBudget = mount.downloadBudget.recommended,
                        uploadBudget = mount.transferBudgetSize,
                        maxClients = server.maxClients,
                        maxRequestBytes = IpcServer.MAX_REQUEST_BYTES,
                        // Null when uncapped: the shared budget's cap, then each direction's.
                        bandwidthLimitKib = bandwidthLimits.shared, downloadLimitKib = bandwidthLimits.download, uploadLimitKib = bandwidthLimits.upload,
                        // Seconds, and the source (default, config).
                        downloadStallTimeout = downloadStallTimeoutJson(downloadStallTimeout),
                        // Requests served per verb since start.
                        ipc = ipcStatusJson(server.requestCounts()),
                        stateRows = db?.deadLiveGaugeOrNull()?.let { StateRows(it.live, it.dead) },
                    ).encode()
                }

                // Answers from the daemon's own rules, so it says what the upload path decides.
                val ignoreHandler = host.uploadIgnore?.let { IgnoreRpcHandler(it, mount::matchingExcludePattern) }
                server.registerHandler("ignore.explain") { _, json -> ignoreHandler?.explain(json) ?: wrongModeReply }

                // The pause is in memory only. It stops uploads, cloud downloads and enumerations from starting (local writes
                // stay queued); running transfers are judged by the in-flight rule. Both streams are told. With until_ms it
                // resumes by itself on serveScope.
                val pauseHandler =
                    PauseRpcHandler(pause, serveScope) { event ->
                        try {
                            server.emit(serialiseHydrationEvent(event))
                        } catch (_: Exception) {
                            // subscriber gone: the in-process dispatch below still runs; an Error must still propagate
                        }
                        hydrationIpc?.dispatchEvent(event)
                    }
                server.registerHandler("daemon.pause") { _, json -> pauseHandler.pause(json) }
                server.registerHandler("daemon.resume") { _, _ -> pauseHandler.resume() }
                // vault.lock pauses the dependents through the same gate, vault.unlock resumes them.
                pre.vaultRpc.onLocked = { pauseHandler.pauseForVaultLock() }
                pre.vaultRpc.onResumed = { pauseHandler.resumeForVaultUnlock() }
                // A vault.lock that arrived while this tail was building found onLocked null and paused nothing: reconcile.
                // pauseForVaultLock is idempotent.
                if (vault?.gate?.phase == VaultGate.Phase.LOCKED_RUNNING) pauseHandler.pauseForVaultLock()
                // A full remote drive: the mount's remote_space refusal arms an account-level hold (reason quota) once per
                // crossing; a watcher refreshes the quota until there is room. A mirror has no upload queue and no hold.
                hydration?.let { h ->
                    val quotaHold = QuotaHold(pause, pauseHandler, quotaMonitor, { servingProvider }, quotaRefreshMs, serveScope)
                    serveScope.launch { h.events.collect { quotaHold.onEvent(it) } }
                }

                // auth.logout: the daemon holds the profile lock, so removing credentials is its job. It refuses while uploads
                // are pending (they could not finish) and never touches state.db.
                // One lock for sign-out and sign-in (handlers run in parallel): a sign-out running through a sign-in would
                // leave credentials in memory with no file on disk, both reporting success.
                val authOneAtATime = Mutex()
                val logoutHandler =
                    AuthLogoutRpcHandler(
                        profileDir = ipcTokenDir,
                        db = db!!,
                        providerFactory = providerFactory,
                        // Not the isAuthenticated setter, which does nothing on OneDrive, Internxt and Dropbox.
                        forgetCredentials = { provider.forgetCredentials() },
                        // Counts what `uploads.pending` counts, without the rows the keep-local rules hold back.
                        pendingRows =
                            hydration?.let { h -> { h.pendingUploadSplit() } }
                                // A mirror: exclude patterns and scope keep rows local, as in the gate of a stopped profile.
                                ?: PendingGate.keepsLocalRule(excludePatterns, syncPaths).let { keepsLocal ->
                                    { PendingUploads.split(db!!.pendingUploadRows(), keepsLocal, null) }
                                },
                        oneAtATime = authOneAtATime,
                    )
                server.registerHandler(AuthLogoutRpcHandler.VERB) { connectionId, json -> logoutHandler.handle(json, SignOutCaller(server.clientOf(connectionId), server.scopeOf(connectionId), connectionId)) }

                // auth.begin / complete / login: the CLI's sign-in step stores the credentials once the provider accepted them;
                // this provider instance reloads them in place (the mount stays) and the credential check runs again.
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

                // auth.check goes through the instance that holds and refreshes the token, so no CLI check races a refresh.
                val checkHandler = AuthCheckRpcHandler(profileName, provider)
                server.registerHandler(AuthCheckRpcHandler.VERB) { _, json -> checkHandler.check(json) }

                // metrics.query: only a daemon with a history records; a mirror answers "not recording", never zeros.
                val requestMetrics = transferHistory?.requestMetrics()
                // Throttles (429, Retry-After) narrow the download budget. Attached on every daemon; it needs no history.
                provider.attachRequestMetrics(throttleObservingSink(requestMetrics, mount.downloadBudget::noteThrottle))
                val metricsHandler = MetricsRpcHandler(requestMetrics)
                server.registerHandler("metrics.query") { _, json -> metricsHandler.query(json) }

                // Bind LAST: clients poll for the socket file, and a request accepted before its handler is registered is
                // dropped and hangs its sender. (A locked start is already bound; its vault_locked answers end here.)
                if (!pre.socketBoundEarly) server.start(serveScope) else server.unregisteredVerbReply = { null }
                startedAtMs = System.currentTimeMillis()

                System.err.println(
                    "daemon ready, pid ${ProcessHandle.current().pid()}, socket $socketPath",
                )

                closeSignal.await()
                log.info("daemon: shutting down")
            } finally {
                // Upload workers have their own scope: join them before cleanup closes state.db.
                phases.phase("server-close") { server.close() }
                ipcServer = null
                phases.phase("serve-join") { pre.serveJob.cancelAndJoin() }
                try {
                    phases.phase("upload-drain") { hydrationLink.hydration?.shutdownUploads(uploadDrainMs) }
                } finally {
                    // After the uploads are joined (their last rows are queued), before state.db closes.
                    phases.phase("history-close") { historyRpc?.close(); closeTransferHistory(transferHistory) }
                }
            }
        } catch (e: StateDbCorruptException) {
            // The command prints the one line; no WARN here, which also goes to stderr. The trace stays at debug.
            log.info("daemon: state.db at {} is corrupt; stopping", e.dbPath)
            log.debug("daemon: state.db corrupt", e)
            throw e
        } catch (e: IpcAuth.StartupRefused) {
            // An IPC startup refusal is already reported as its one line.
            throw e
        } catch (e: Exception) {
            LogPath.error(log, "daemon: lifecycle error ({})\n{}", e.javaClass.simpleName, LogPath.frames(e), LogPath.atDebug(e))
            throw e
        } finally {
            cleanup()
            cleanupDone.countDown()
        }
    }

    // A mount profile gets the shared core host and no SyncEngine. The cache key is the profile name, as for
    // MountCommand's co-daemon: both address the same cache files.
    @Suppress("LongParameterList") // the instances the lifecycle shares with the read-only provider and the hydration layer
    private fun buildMountHost(
        provider: CloudProvider, providerType: String, trash: TrashNamespace, viewNamespaces: ViewNamespaces, backups: BackupsNamespace, hydrationLink: DaemonHydrationLink,
    ): DaemonHost {
        val viewSink = viewInvalidationSink(viewNamespaces, hydrationLink)
        if (profileMode == ProfileMode.MOUNT) {
            val core = mountCoreHost(
                provider, db!!, syncRoot = syncRoot, providerId = providerType, cacheKey = profileName, syncPaths = syncPaths, standingScope = syncPaths, excludePatterns = excludePatterns,
                mountIgnore = ignoreSettings, verifyIntegrity = verifyIntegrity, maxPendingAttempts = maxPendingAttempts, bandwidthLimits = bandwidthLimits,
                maxConcurrentTransfersOverride = maxConcurrentTransfersOverride, maxConcurrentLargeDownloadsOverride = maxConcurrentLargeDownloadsOverride, bulkReapGuard = deleteGuards.bulkReapGuard,
                trashNamespace = trash, viewNamespaces = viewNamespaces, backupsNamespace = backups, viewInvalidationSink = viewSink, uploadInFlight = hydrationLink::hasUploadSlot,
            )
            return DaemonHost(core, core, core.uploadIgnore, mirror = null)
        }
        val engine = SyncEngine(
            provider, db!!, syncRoot = syncRoot, cacheKey = profileName, syncPaths = syncPaths, maxDeletePercentage = deleteGuards.maxDeletePercentage, maxDeleteAbsolute = deleteGuards.maxDeleteAbsolute, maxDeletePerSubtreePercent = deleteGuards.maxDeletePerSubtreePercent, maxDeleteMajority = deleteGuards.maxDeleteMajority, ignoreTopLevelGuard = deleteGuards.ignoreTopLevelGuard, bulkReapGuard = deleteGuards.bulkReapGuard,
            providerId = providerType, verifyIntegrity = verifyIntegrity, maxPendingAttempts = maxPendingAttempts, bandwidthLimits = bandwidthLimits,
            maxConcurrentTransfersOverride = maxConcurrentTransfersOverride, maxConcurrentLargeDownloadsOverride = maxConcurrentLargeDownloadsOverride,
            standingScope = syncPaths, excludePatterns = excludePatterns, trashNamespace = trash, viewNamespaces = viewNamespaces, backupsNamespace = backups,
            mirrorIgnore = ignoreSettings, uploadInFlight = hydrationLink::hasUploadSlot, viewInvalidationSink = viewSink,
            conflictLog = daemonConflictLog(profileName, ipcTokenDir), // #768: a conflict loser is always backed up
            afterRemoteDeletes = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) }, // #1319: the pass's remote deletes refresh the quota (facility on)
        )
        return DaemonHost(engine, engine, engine.uploadIgnore, engine.mirrorRefresh())
    }

    fun close() {
        closeSignal.complete(Unit)
    }

    /**
     * Requests shutdown and blocks until [start]'s cleanup finished, for the JVM shutdown hook: the JVM halts when
     * every hook returns, so calling [close] alone could leave a stale `.lock.pid` and socket behind.
     * false on timeout.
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

    /** The history is never a reason to refuse to serve: any failure to open it logs one WARN and returns null. */
    @Suppress("TooGenericExceptionCaught")
    private fun openTransferHistory(): TransferHistory? =
        try {
            openHistory(profileName, resolveHistoryFile(dbPath.toAbsolutePath().parent))
        } catch (e: Exception) {
            log.warn("transfer history unavailable for profile '{}' ({}: {}); the daemon runs without it", profileName, e.javaClass.simpleName, e.message)
            null
        }

    // Best effort; without it the daemon polls. Suspends (opening a channel may refresh a token over HTTP) so the
    // daemon's event loop is not blocked.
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

    // Mount-only, and only where the provider declares backups.
    private fun providerShowsBackups(cloud: CloudProvider): Boolean {
        if (profileMode != ProfileMode.MOUNT) return false
        if (Capability.Backups in cloud.capabilities()) return true
        log.info("The backups folder is not shown: the provider '{}' has no backups", cloud.id)
        return false
    }

    // Undeclared views are left out. A declared one answering Unsupported at runtime stays, shown unavailable.
    private fun viewsTheProviderHas(cloud: CloudProvider): List<ViewSpec> {
        if (views.isEmpty()) return views
        val declared = cloud.capabilities()
        val (kept, dropped) = views.partition { Capability.View(it.kind) in declared }
        for (spec in dropped) {
            log.info("The {} view is not shown: the provider '{}' has no such view", ViewNamespaces.wireName(spec.kind), cloud.id)
        }
        return kept
    }

    /** Writes what is queued and closes the history file; never throws. */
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
        // Else the provider's channel and HTTP client stay open across an in-process restart.
        phases.quietly("provider-close") { servingProvider?.close() }
        servingProvider = null
        phases.quietly("quota-persist") { quotaMonitor.retryQuotaPersist(db) }
        phases.quietly("database-close") { db?.let(closeDatabase) }
        db = null
        phases.quietly("lock-release") { lock?.unlock() }
        lock = null
    }

    companion object {
        /** Cleanup headroom of a stop, on top of the upload drain. */
        const val SHUTDOWN_CLEANUP_MS: Long = 10_000

        /** The whole stop: upload drain plus cleanup. */
        const val SHUTDOWN_DEADLINE_MS: Long = HydrationImpl.UPLOAD_DRAIN_MS + SHUTDOWN_CLEANUP_MS

        /** In the profile's state folder, next to state.db. */
        const val HISTORY_FILE_NAME = "history.db"

        // IPC wire-protocol version (daemon.status protocol_version), checked by the other clients. Bump ONLY on a
        // breaking change; 2 authenticates every connection (IpcAuth). src/test/resources/ipc-contract/ pins the shape.
        const val IPC_PROTOCOL_VERSION: Int = IpcAuth.PROTOCOL_VERSION

        // Raised by one with every additive IPC change (verb, capability or field), so a client can order engine builds.
        // IpcContractLevelTest pins the surface of each level and fails on a change without a raise.
        const val IPC_CONTRACT_LEVEL: Int = 43

        /**
         * Only a full-scope connection, or a server without IPC authentication, triggers the enumerate; with
         * authentication on, an unknown scope does not.
         */
        internal fun subscribeEnumerates(
            authEnabled: Boolean,
            scope: String?,
        ): Boolean = !authEnabled || scope == IpcAuth.Scope.FULL.wire
    }
}
