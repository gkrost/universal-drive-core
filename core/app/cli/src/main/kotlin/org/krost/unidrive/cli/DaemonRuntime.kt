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
 * Per-profile daemon lifecycle (docs/dev/specs/unidrive-daemon-design.md §3).
 * Binds IpcServer last (unless a locked start binds pre-provider verbs early)
 * so connecting clients get a reply to every documented verb.
 */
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
    // 0 = off.
    private val pollIntervalMs: Long = 0,
    private val healthIntervalMs: Long = 0,
    // 0 = unlimited, below 0 = no content cache.
    private val hydrationCacheMaxBytes: Long = HydrationImpl.DEFAULT_CACHE_MAX_BYTES,
    private val maxConcurrentTransfersOverride: Int? = null,
    private val maxConcurrentLargeDownloadsOverride: Int? = null,
    private val uploadQueueDepth: Int = HydrationImpl.DEFAULT_UPLOAD_QUEUE_DEPTH,
    private val cacheAccessGraceMs: Long = HydrationImpl.CACHE_ACCESS_GRACE_MS,
    private val tombstoneRetentionDays: Int = DEFAULT_TOMBSTONE_RETENTION_DAYS,
    private val downloadStallTimeout: org.krost.unidrive.sync.DownloadStallTimeout = org.krost.unidrive.sync.DownloadStallTimeout.DEFAULT,
    private val deleteGuards: DeleteGuards = DeleteGuards(),
    private val profileMode: ProfileMode,
    private val ipcTokenDir: Path = lockFile.parent,
    // 0 = render from cache only, never refresh.
    private val quotaRefreshMs: Long = 15 * 60_000L,
    private val providerHasQuota: Boolean = true,
    private val quotaClock: () -> Long = System::currentTimeMillis,
    private val credentialHealthCheck: (() -> CredentialHealth)? = null,
    private val credentialHealthTtlMs: Long = 60_000L,
    private val ignoreSettings: IgnoreSettings? = UploadIgnore.settingsFor(honorGitignore = false, accountRules = emptyList()),
    private val trashFolderName: String? = null,
    private val views: List<ViewSpec> = emptyList(),
    private val showBackups: Boolean = false,
    private val backupsFolderName: String? = null,
    private val backupsRootAlways: Boolean = false,
    private val viewTtlMs: Long = ViewCache.DEFAULT_TTL_MS,
    private val exitProcess: (Int) -> Unit = { code -> System.exit(code) },
    private val startupIoDispatcher: CoroutineDispatcher = kotlinx.coroutines.Dispatchers.IO,
    private val afterProfileLockAcquired: () -> Unit = {},
    private val uploadConcurrencyOverride: Int? = null,
    private val bandwidthLimits: BandwidthLimits = BandwidthLimits(),
    private val uploadDrainMs: Long = HydrationImpl.UPLOAD_DRAIN_MS,
    private val configDir: Path = ipcTokenDir,
    private val verifyIntegrity: Boolean = false,
    private val maxPendingAttempts: Int = org.krost.unidrive.sync.model.PendingLocal.MAX_ATTEMPTS,
) {
    private val log = LoggerFactory.getLogger(DaemonRuntime::class.java)

    // Null renders the locked status shape.
    @Volatile
    private var statusHandler: (suspend () -> String)? = null

    @Volatile internal var shutdownRequester: String? = null

    internal var openHistory: (profile: String, file: Path) -> TransferHistory =
        { profile, file -> TransferHistory.open(profile, file) }
    internal var resolveHistoryFile: (Path) -> Path = org.krost.unidrive.telemetry.HistoryFileMigration::resolve

    internal var signInTarget: ProfileTarget? = null

    internal var vaultRelogin: InternxtVaultRelogin? = null

    // Earlier auth rejections are ignored after a successful sign-in.
    @Volatile
    private var signedInAtMs: Long? = null

    /** Non-null when vault.enc exists; must be set before [start]. */
    internal var vault: DaemonVault? = null

    internal var presence: PresenceSettings = PresenceSettings()

    internal var scopeConfig: ((List<String>) -> Unit)? = null

    private val scopeWriteGate = org.krost.unidrive.engine.ScopeWriteGate()

    internal var lock: ProcessLock? = null
    internal var db: StateDatabase? = null
    @Volatile internal var daemonHost: DaemonHost? = null

    @Volatile private var stateRecovery: StateDbRecovery? = null

    // In mount mode a corrupt state.db is moved aside and rebuilt from the cloud listing.
    private fun openStateDatabase(): StateDatabase {
        try {
            return StateDatabase(dbPath).also { it.initialize() }
        } catch (e: StateDbCorruptException) {
            if (profileMode != ProfileMode.MOUNT) throw e
            val recovery =
                try {
                    StateDbRecovery.moveAside(dbPath)
                } catch (moveFailure: java.io.IOException) {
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

    private val quotaMonitor = QuotaSnapshotMonitor(quotaRefreshMs = quotaRefreshMs, provider = { servingProvider }, db = { db }, clock = quotaClock)

    private var ipcServer: IpcServer? = null
    private val closeSignal = CompletableDeferred<Unit>()

    // Armed only once the lock is held, so a lost lock race does not stall shutdown hooks.
    private val cleanupDone = java.util.concurrent.CountDownLatch(1)

    @Volatile private var lifecycleActive = false
    @Volatile private var startedAtMs: Long = 0

    // Shared with quota refresh so both use the same token state.
    @Volatile private var servingProvider: CloudProvider? = null

    /** Runs the lifecycle until [close]. */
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

            val staleMounts = StaleMountDetector.detectStaleFuseUnidriveMounts()
            if (staleMounts.isNotEmpty()) {
                System.err.println(
                    "WARNING: detected ${staleMounts.size} stale Universal Drive FUSE mount(s) " +
                        "(likely from a kill -9'd `unidrive mount` parent or prior daemon): " +
                        staleMounts.joinToString(),
                )
                System.err.println("These mounts no longer serve data. Clean up with:")
                staleMounts.forEach { System.err.println("  fusermount3 -u $it") }
            }

            db = openStateDatabase()
            // Before serving: rewriting a fragmented file holds it exclusively.
            runCatching { db!!.maintainAtStart(tombstoneRetentionDays) }.onFailure { log.warn("compacting state.db at start failed", it) }

            quotaMonitor.seedFromCache(db!!)

            // Pre-provider IPC exists so a locked start can bind and accept vault.unlock; token rotation stays behind the lock.
            val pre =
                servePreProviderIpc(
                    ipcTokenDir, profileName, socketPath, profileMode, vault, presence,
                    PreProviderHooks({ ipcServer = it }, { statusHandler }, { startedAtMs }, { startedAtMs = it }, { close() }, { closeSignal.await() }, { shutdownRequester = it }),
                )
            if (pre.shutDownWhileLocked) {
                log.info("daemon: locked start ended by shutdown; cleaning up")
                return
            }
            val server = pre.server
            val serveScope = pre.serveScope
            val hydrationLink = pre.hydrationLink
            var transferHistory = pre.transferHistory
            var historyRpc = pre.historyRpc

            val trash = TrashNamespace(trashFolderName)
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
            uploadConcurrencyOverride?.let { n ->
                if (!provider.overrideUploadConcurrency(n)) {
                    System.err.println(
                        "unidrive daemon: --upload-concurrency ignored — provider '${provider.id}' does not upload in parts",
                    )
                }
            }
            try {
                authenticateOrRelogin(provider, vaultRelogin, signInTarget, credentialHealthCheck)
            } catch (e: Exception) {
                System.err.println(daemonAuthFailureLine(profileName, e))
                throw e
            }

            AccountOwner.recordInBackground(serveScope, ipcTokenDir, cloud)
            try {
                val host = buildMountHost(provider, cloud.id, trash, viewNamespaces, backups, hydrationLink).also { daemonHost = it }
                val mount = MountEngine.over(host.mountHost)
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
                val pause = mount.pause
                mount.downloadStall.timeoutMs = downloadStallTimeout.seconds * 1000
                val wrongModeReply = org.krost.unidrive.ipc.ErrorReply(error = org.krost.unidrive.ipc.IpcErrorTokens.WrongMode.token).encode()
                val mountMode = profileMode == ProfileMode.MOUNT
                transferHistory = if (mountMode) openTransferHistory() else null
                db?.let { d ->
                    try {
                        val changed = StrictNameBlocks.reconcileAll(d, provider)
                        if (changed > 0) log.info("Strict-name mode: {} row(s) marked or cleared at start", changed)
                    } catch (e: java.sql.SQLException) {
                        log.warn("Strict-name blocks could not be reconciled at start: {}", e.message)
                    }
                }
                // Separate upload scope so shutdown can join uploads without cancelling serveScope.
                val hydration: HydrationImpl? =
                    if (mountMode) {
                        HydrationImpl(
                            mount,
                            db!!,
                            recoveryUploadScope = hydrationUploadScope(),
                            cacheMaxBytes = hydrationCacheMaxBytes,
                            uploadQueueDepth = uploadQueueDepth,
                            cacheAccessGraceMs = cacheAccessGraceMs,
                            history = transferHistory, statsFlushMs = org.krost.unidrive.hydration.HydrationStats.DEFAULT_FLUSH_MS,
                        )
                    } else {
                        null
                    }
                if (hydration != null) {
                    log.info(hydrationLimitsLine(mount.transferBudgetSize, uploadQueueDepth, cacheAccessGraceMs))
                }
                val deleteSweep = DeleteSweepProgress()
                val sweeps = org.krost.unidrive.hydration.DeleteSweepAuthorizations(ipcTokenDir.resolve(org.krost.unidrive.hydration.DeleteSweepAuthorizations.FILE), deleteSweep = deleteSweep)
                val hydrationIpc: HydrationIpcHandler? =
                    hydration?.let { h ->
                        HydrationIpcHandler(h, spellingsStore = db?.let { StateDbNameSpellingStore(it) }, deleteSweep = deleteSweep, sweeps = sweeps, markedDeleteNeedsSweep = presence.policy == org.krost.unidrive.sync.PresencePolicy.DESTRUCTIVE).also { hydrationLink.bind(h, it, db?.let { d -> MountPins(d, { p -> h.hydrate(p) }, hydrationCacheMaxBytes, serveScope, pause) }) }
                    }

                val enumerateHandler = EnumerateRpcHandler(OffLoopEnumeration(mount), serveScope, server::emit, paused = { pause.isPaused })

                // Mount uses one-way enumerate so local intent survives failed gathers; mirror keeps reconcile.
                val refreshHandler =
                    RefreshRpcHandler(
                        server,
                        host.enumeration,
                        db!!,
                        serveScope,
                        mirror = host.mirror,
                        mountProfile = { profileMode == ProfileMode.MOUNT },
                        uploadInFlight = { path -> hydration?.hasUploadSlot(path) ?: false },
                        paused = { pause.isPaused },
                        afterRun = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) },
                    )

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
                db?.let { serveScope.launch(startupIoDispatcher) { it.purgeTombstonesEvery(tombstoneRetentionDays) } }
                if (hydration != null && hydrationIpc != null) {
                    launchCacheStart(serveScope, startupIoDispatcher, { hydration.sweepCache() }, hydrationLink.pins)

                    serveScope.launch {
                        hydration.events.collect {
                            hydrationLink.dispatchEvent(it)
                            if (it.provesProviderReachable()) poller?.providerReachable()
                        }
                    }
                }

                registerPinVerbs(server, hydrationLink.pins.takeIf { mountMode }, scopeWriteGate)
                for (verb in HydrationIpcHandler.VERBS) {
                    if (!mountMode) {
                        server.registerHandler(verb) { _, _ -> wrongModeReply }
                        continue
                    }
                    val ipc = requireNotNull(hydrationIpc) { "mount mode without a hydration layer" }
                    server.registerHandler(verb) { connId, json ->
                        val reply = scopeWriteGate.around(verb) { ipc.handle(connectionId = connId, jsonRequest = json) }
                        // READ-scope observers must not trigger a remote scan.
                        if (verb == "hydration.subscribe" && isOkReplyLine(reply)) {
                            server.scheduleAfterReply(connId) {
                                ipc.onSubscribeReplyWritten(connId)
                                if (subscribeEnumerates(server.authEnabled, server.scopeOf(connId))) {
                                    // Detached: this hook runs on the reader coroutine and enumeration can be long.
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
                    server.registerIdleExemptVerbs(HydrationIpcHandler.VERBS)
                    server.registerIdleHold { hydrationIpc?.holdsConnectionState(it) == true }
                    server.registerCancelOnPeerGoneVerbs(HydrationIpcHandler.CANCEL_ON_PEER_GONE_VERBS)
                    hydrationIpc?.apply { start(serveScope, server::writeToConnection); onSubscriberDisconnected(server::closeConnection) }
                    server.registerConnectionCloseListener { connId ->
                        hydrationIpc?.onSubscriberDisconnect(connId)
                    }
                }

                if (mountMode) {
                    val h = requireNotNull(hydration) { "mount mode without a hydration layer" }
                    serveScope.launch {
                        // Blocking walk with no suspension points: keep off the event loop so shutdown isn't starved.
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

                server.registerSyncSubscribeVerb()

                historyRpc =
                    HistoryRpcHandler(
                        transferHistory,
                        if (mountMode) HistoryRpcHandler.OPEN_FAILED else HistoryRpcHandler.MIRROR,
                        retry = mountHistoryRetryEngine(hydration),
                    ).also { it.register(server, serveScope) }

                server.registerHandler("refresh.run") { connId, json ->
                    refreshHandler.handle(connId, json)
                }

                val shareCapable = Capability.Share in provider.capabilities()
                ShareRpcHandler(provider).let { shareHandler -> server.registerHandler("share.create") { _, json -> shareHandler.handle(json) } }

                if (mountMode) {
                    server.registerHandler("sync.enumerate") { connId, json ->
                        enumerateHandler.handle(connId, json)
                    }
                }

                poller?.start()
                // Pre-fill views so mounts that serve directories from the filesystem don't miss them.
                val viewDirectory = mount.views
                if (viewDirectory != null) {
                    serveScope.launch {
                        for (kind in viewNamespaces.kinds()) viewDirectory.list(kind)
                    }
                }
                if (poller != null && pollIntervalMs > 0) wakePollerOnRemoteChangeHint(provider, poller, pause, serveScope)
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

                val credentialHealth = CredentialHealthMonitor(credentialHealthCheck, credentialHealthTtlMs, serveScope)
                credentialHealth.refreshAsync()

                val scopeRpc = registerScopeVerbs(server, host.mountHost.mountWiring.takeIf { mountMode }, scopeWriteGate, syncPaths, scopeConfig, cloud, { trash.contains(it) || backups.contains(it) || viewNamespaces.contains(it) }, { event -> try { server.emit(serialiseHydrationEvent(event)) } catch (_: Exception) { /* subscriber gone */ } ; hydrationIpc?.dispatchEvent(event) }, serveScope, if (mountMode) ({ enumerateHandler.runGuarded(reset = false) }) else null)
                val trashVerbs = registerTrashRestoreVerb(server, provider, serveScope, { event -> try { server.emit(serialiseHydrationEvent(event)) } catch (_: Exception) { /* subscriber gone */ } ; hydrationIpc?.dispatchEvent(event) }, if (mountMode) ({ enumerateHandler.runGuarded(reset = false)?.let { it.ok && !it.skipped } == true }) else null, afterTrashDeleted = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) })
                val quotaVerbs = registerQuotaRefreshVerb(server, quotaMonitor, providerHasQuota, quotaRefreshMs > 0, serveScope) + registerSetTimesVerb(server, hydration?.let { org.krost.unidrive.hydration.MountSetTimes(it, provider, hydrationLink::dispatchEvent) }, scopeWriteGate) + registerDiagnosticsVerbs(server, lockFile.parent, serveScope)
                val capabilities =
                    daemonCapabilities(profileMode, hydration != null, host.uploadIgnore != null, viewNamespaces, shareCapable, historyOpen = transferHistory != null, vaultUnlockable = vault != null, scopeSettable = scopeRpc.isSettable, internxtPassword = vault?.internxtProfile != null, trashVerbs = trashVerbs, quotaVerbs = quotaVerbs)

                // Replaces the pre-provider locked status handler; stays locked while vault data is unavailable.
                statusHandler = {
                    val uptimeMs = System.currentTimeMillis() - startedAtMs
                    val clientCount = server.clientCount
                    val refreshInFlight = refreshHandler.isInFlight()
                    val refreshJobId = refreshHandler.inFlightJobId()
                    val syncPaths = scopeRpc.included()
                    val enumerationStatus = mount.enumerationStatus()
                    // Non-blocking: serves the previous reading while the cache walk runs asynchronously.
                    hydration?.requestCacheMeasurement()
                    val uploads = hydration?.uploadHealthSnapshot()?.toJson()
                    val cache = hydration?.cacheHealth()?.toJson()
                    val lastContactMs = lastProviderContactMs(enumerationStatus.lastSuccessAtMs, mount.lastProviderContactAtMs)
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
                    val credentialReading =
                        credentialHealth.reading()
                            .withRejection(rejectionAfterSignIn(mount.authRejectedAtMs, signedInAtMs), lastContactMs)
                    // During a quota hold, refresh runs past the pause rule so the hold can release itself.
                    if (providerHasQuota) {
                        quotaMonitor.maybeTriggerQuotaRefresh(clientCount, serveScope, paused = pause.isPaused, quotaHold = pause.current?.reason == PauseGate.QUOTA_HOLD_REASON)
                    }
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
                        uploads = uploads,
                        cache = cache,
                        providerHealth = providerHealth,
                        requests = requestStatusJson((cloud as? org.krost.unidrive.RequestStatusReporting)?.requestStatus()),
                        credentialHealth = credentialReading.toJson(System.currentTimeMillis()),
                        stateRecovery = stateRecovery?.let(::stateRecoveryJson),
                        auth = authStatusOf(credentialReading.state, lockFile.parent, totpRequired = vaultRelogin?.totpRequired == true).toJson(),
                        notifications = notificationsStatusJson(provider.remoteChangeChannelStatus()),
                        ignore = host.uploadIgnore?.let { ignoreHealthJson(it.heldBack()) },
                        trash = trash.rootPath()?.let { trashStatusJson(it, trash.configuredName) },
                        backups =
                            backups.rootPath()?.let { root ->
                                val devices = db?.listDirectChildren(root)?.count { it.isFolder } ?: 0
                                backupsStatusJson(root, backups.configuredName, devices)
                            },
                        views = hydration?.viewStatuses()?.takeIf { it.isNotEmpty() }?.let { viewsStatusJson(it) },
                        remoteIncomplete = mount.remoteIncompleteCount().takeIf { it > 0 }?.let { remoteIncompleteJson(it) },
                        deleteSweep = deleteSweep.snapshot()?.toJson(),
                        paused = pause.current?.toJson(),
                        locked = vault?.gate?.locked == true,
                        uploadConcurrency = provider.multipartUploadConcurrency(),
                        transferBudget = mount.downloadBudget.recommended,
                        uploadBudget = mount.transferBudgetSize,
                        maxClients = server.maxClients,
                        maxRequestBytes = IpcServer.MAX_REQUEST_BYTES,
                        bandwidthLimitKib = bandwidthLimits.shared, downloadLimitKib = bandwidthLimits.download, uploadLimitKib = bandwidthLimits.upload,
                        downloadStallTimeout = downloadStallTimeoutJson(downloadStallTimeout),
                        ipc = ipcStatusJson(server.requestCounts()),
                        stateRows = db?.deadLiveGaugeOrNull()?.let { StateRows(it.live, it.dead) },
                    ).encode()
                }

                val ignoreHandler = host.uploadIgnore?.let { IgnoreRpcHandler(it, mount::matchingExcludePattern) }
                server.registerHandler("ignore.explain") { _, json -> ignoreHandler?.explain(json) ?: wrongModeReply }

                val pauseHandler =
                    PauseRpcHandler(pause, serveScope) { event ->
                        try {
                            server.emit(serialiseHydrationEvent(event))
                        } catch (_: Exception) {
                            // Subscriber gone; in-process dispatch below still runs.
                        }
                        hydrationIpc?.dispatchEvent(event)
                    }
                server.registerHandler("daemon.pause") { _, json -> pauseHandler.pause(json) }
                server.registerHandler("daemon.resume") { _, _ -> pauseHandler.resume() }
                pre.vaultRpc.onLocked = { pauseHandler.pauseForVaultLock() }
                pre.vaultRpc.onResumed = { pauseHandler.resumeForVaultUnlock() }
                // Reconcile if vault.lock arrived while onLocked was still null.
                if (vault?.gate?.phase == VaultGate.Phase.LOCKED_RUNNING) pauseHandler.pauseForVaultLock()
                hydration?.let { h ->
                    val quotaHold = QuotaHold(pause, pauseHandler, quotaMonitor, { servingProvider }, quotaRefreshMs, serveScope)
                    serveScope.launch { h.events.collect { quotaHold.onEvent(it) } }
                }

                // Shared lock so sign-out cannot interleave with sign-in.
                val authOneAtATime = Mutex()
                val logoutHandler =
                    AuthLogoutRpcHandler(
                        profileDir = ipcTokenDir,
                        db = db!!,
                        providerFactory = providerFactory,
                        // Not the isAuthenticated setter, which is a no-op on OneDrive, Internxt and Dropbox.
                        forgetCredentials = { provider.forgetCredentials() },
                        pendingRows =
                            hydration?.let { h -> { h.pendingUploadSplit() } }
                                ?: PendingGate.keepsLocalRule(excludePatterns, syncPaths).let { keepsLocal ->
                                    { PendingUploads.split(db!!.pendingUploadRows(), keepsLocal, null) }
                                },
                        oneAtATime = authOneAtATime,
                    )
                server.registerHandler(AuthLogoutRpcHandler.VERB) { connectionId, json -> logoutHandler.handle(json, SignOutCaller(server.clientOf(connectionId), server.scopeOf(connectionId), connectionId)) }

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
                vaultRelogin?.let { r -> serveScope.launch { r.watch(credentialHealthTtlMs.coerceAtLeast(1_000), { sessionExpired(credentialHealth, mount, signedInAtMs) }, signInHandler::login) } }

                val checkHandler = AuthCheckRpcHandler(profileName, provider)
                server.registerHandler(AuthCheckRpcHandler.VERB) { _, json -> checkHandler.check(json) }

                val requestMetrics = transferHistory?.requestMetrics()
                provider.attachRequestMetrics(throttleObservingSink(requestMetrics, mount.downloadBudget::noteThrottle))
                val metricsHandler = MetricsRpcHandler(requestMetrics)
                server.registerHandler("metrics.query") { _, json -> metricsHandler.query(json) }

                // Bind last so no client connects before handlers are registered.
                if (!pre.socketBoundEarly) server.start(serveScope) else server.unregisteredVerbReply = { null }
                startedAtMs = System.currentTimeMillis()

                System.err.println(
                    "daemon ready, pid ${ProcessHandle.current().pid()}, socket $socketPath",
                )

                closeSignal.await()
                log.info("daemon: shutting down")
            } finally {
                phases.phase("server-close") { server.close() }
                ipcServer = null
                phases.phase("serve-join") { pre.serveJob.cancelAndJoin() }
                try {
                    phases.phase("upload-drain") { hydrationLink.hydration?.shutdownUploads(uploadDrainMs) }
                } finally {
                    // After uploads join so their last rows are queued, before state.db closes.
                    phases.phase("history-close") { historyRpc?.close(); closeTransferHistory(transferHistory) }
                }
            }
        } catch (e: StateDbCorruptException) {
            log.info("daemon: state.db at {} is corrupt; stopping", e.dbPath)
            log.debug("daemon: state.db corrupt", e)
            throw e
        } catch (e: IpcAuth.StartupRefused) {
            throw e
        } catch (e: Exception) {
            LogPath.error(log, "daemon: lifecycle error ({})\n{}", e.javaClass.simpleName, LogPath.frames(e), LogPath.atDebug(e))
            throw e
        } finally {
            cleanup()
            cleanupDone.countDown()
        }
    }

    @Suppress("LongParameterList")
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
            conflictLog = daemonConflictLog(profileName, ipcTokenDir),
            afterRemoteDeletes = { if (providerHasQuota && quotaRefreshMs > 0) quotaMonitor.refreshForQuotaHold(servingProvider) },
        )
        return DaemonHost(engine, engine, engine.uploadIgnore, engine.mirrorRefresh())
    }

    fun close() {
        closeSignal.complete(Unit)
    }

    /** Blocks until [start]'s cleanup finishes, for the JVM shutdown hook. Returns false on timeout. */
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

    @Suppress("TooGenericExceptionCaught")
    private fun openTransferHistory(): TransferHistory? =
        try {
            openHistory(profileName, resolveHistoryFile(dbPath.toAbsolutePath().parent))
        } catch (e: Exception) {
            log.warn("transfer history unavailable for profile '{}' ({}: {}); the daemon runs without it", profileName, e.javaClass.simpleName, e.message)
            null
        }

    private suspend fun wakePollerOnRemoteChangeHint(
        provider: CloudProvider,
        poller: EnumeratePoller,
        pause: PauseGate,
        scope: kotlinx.coroutines.CoroutineScope,
    ) {
        try {
            provider.onRemoteChangeHint { poller.wake() }
            RemoteChangeChannelPause.attach(provider, pause, scope)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("remote change hints are off: the provider's channel did not start ({}); the poll stays", e.javaClass.simpleName)
        }
    }

    private fun providerShowsBackups(cloud: CloudProvider): Boolean {
        if (profileMode != ProfileMode.MOUNT) return false
        if (Capability.Backups in cloud.capabilities()) return true
        log.info("The backups folder is not shown: the provider '{}' has no backups", cloud.id)
        return false
    }

    private fun viewsTheProviderHas(cloud: CloudProvider): List<ViewSpec> {
        if (views.isEmpty()) return views
        val declared = cloud.capabilities()
        val (kept, dropped) = views.partition { Capability.View(it.kind) in declared }
        for (spec in dropped) {
            log.info("The {} view is not shown: the provider '{}' has no such view", ViewNamespaces.wireName(spec.kind), cloud.id)
        }
        return kept
    }

    @Suppress("TooGenericExceptionCaught")
    private fun closeTransferHistory(history: TransferHistory?) {
        try {
            history?.close()
        } catch (e: Exception) {
            log.warn("closing the transfer history of profile '{}' failed: {}", profileName, e.message)
        }
    }

    internal var phases = ShutdownPhases({ log.info(it) }, debug = { msg, t -> log.debug(msg, t) })
    internal var closeDatabase: (StateDatabase) -> Unit = { it.close() }
    internal fun cleanup() {
        phases.quietly("ipc-close") { ipcServer?.close() }
        ipcServer = null
        // Prevents leaving the provider channel and HTTP client open across in-process restarts.
        phases.quietly("provider-close") { servingProvider?.close() }
        servingProvider = null
        phases.quietly("quota-persist") { quotaMonitor.retryQuotaPersist(db) }
        phases.quietly("database-close") { db?.let(closeDatabase) }
        db = null
        phases.quietly("lock-release") { lock?.unlock() }
        lock = null
    }

    companion object {
        const val SHUTDOWN_CLEANUP_MS: Long = 10_000
        const val SHUTDOWN_DEADLINE_MS: Long = HydrationImpl.UPLOAD_DRAIN_MS + SHUTDOWN_CLEANUP_MS
        const val HISTORY_FILE_NAME = "history.db"
        // Wire-protocol version; bump only on a breaking change (pinned by src/test/resources/ipc-contract/).
        const val IPC_PROTOCOL_VERSION: Int = IpcAuth.PROTOCOL_VERSION
        // Raised by one on every additive IPC change; pinned by IpcContractLevelTest.
        const val IPC_CONTRACT_LEVEL: Int = 45

        internal fun subscribeEnumerates(
            authEnabled: Boolean,
            scope: String?,
        ): Boolean = !authEnabled || scope == IpcAuth.Scope.FULL.wire
    }
}
