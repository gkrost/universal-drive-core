package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.selects.select
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.AccountOwner
import org.krost.unidrive.engine.ScopeState
import org.krost.unidrive.onedrive.OneDriveProvider
import org.krost.unidrive.sync.ConflictLog
import org.krost.unidrive.sync.maxPendingAttempts
import org.krost.unidrive.sync.bandwidthLimits
import org.krost.unidrive.sync.verifyIntegritySetting
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcProgressReporter
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.LocalWatcher
import org.krost.unidrive.sync.NotifyProgressReporter
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.ProgressReporter
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SubscriptionRenewalScheduler
import org.krost.unidrive.sync.resetAllReporting
import org.krost.unidrive.sync.SubscriptionStore
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.SyncDirection
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.SyncScope
import org.krost.unidrive.engine.ReadOnlyTrashProvider
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.sync.TrashManager
import org.krost.unidrive.sync.computePollIntervalWithWs
import org.krost.unidrive.sync.pollStateName
import org.slf4j.LoggerFactory
import picocli.CommandLine
import picocli.CommandLine.ArgGroup
import picocli.CommandLine.Command
import picocli.CommandLine.Model.CommandSpec
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import picocli.CommandLine.Spec
import java.nio.file.Path
import java.time.Instant
import java.time.temporal.ChronoUnit
import kotlin.time.Duration.Companion.seconds

/**
 * Owner-only credentials and profile folder before the provider reads them. Skipped by a dry run: an elevated
 * one once tightened the folder so a later non-elevated run failed with an IOException.
 */
internal fun restrictProfileForSync(
    dryRun: Boolean,
    profileDir: Path,
) {
    if (!dryRun) StoragePermissions.restrictProfile(profileDir)
}

@Command(name = "sync", description = ["Sync files with cloud provider"], mixinStandardHelpOptions = true)
open class SyncCommand : Runnable, CommandLine.IExitCodeGenerator {
    // Exit code of a run that ends without a throw. Non-zero when `--watch` stopped on an authentication error
    // (a supervisor must see that), or a `--reset` was refused, declined or could not copy state.db aside.
    private var runExitCode: Int = 0

    override fun getExitCode(): Int = runExitCode

    // refresh sets skipTransfers (no byte transfers); apply sets skipRemoteGather (no provider.delta()).
    open var skipTransfers: Boolean = false
    open var skipRemoteGather: Boolean = false


    @ParentCommand
    lateinit var parent: Main

    @Parameters(
        index = "0",
        arity = "0..1",
        paramLabel = "<profile>",
        description = ["Profile name (alternative to the global -p option)"],
    )
    var profilePositional: String? = null

    @Option(names = ["--watch", "-w"], description = ["Run continuously, polling for changes (adaptive interval)"])
    var watch: Boolean = false

    @Option(names = ["--dry-run"], description = ["Show what would be synced without making changes"])
    var dryRun: Boolean = false

    @Option(
        names = ["--reset"],
        description = [
            "Clear sync state and rescan everything from scratch. Asks first (--yes for scripts);",
            "state.db is copied aside first, as state-before-reset-<UTC time>.db next to it.",
        ],
    )
    var reset: Boolean = false

    @Option(names = ["-y", "--yes"], description = ["With --reset: do not ask first (state.db is still copied aside)"])
    var yes: Boolean = false

    @Option(
        names = ["--sync-path"],
        description = ["Limit sync to a subtree, e.g. --sync-path /Documents. Repeatable."],
    )
    var syncPaths: MutableList<String> = mutableListOf()

    // A --sync-path run persists the scope, and the engine then refuses a bare bidirectional apply on the profile:
    // out-of-scope cloud paths would read as local deletes. --full-tree clears the scope.
    @Option(
        names = ["--full-tree"],
        description = [
            "UD-256: clear the profile's persisted --sync-path history and run whole-cloud",
            "bidirectional reconciliation. DANGER: this is the operation that produced the",
            "2026-05-16 incident — use only when the local sync_root is known to mirror the",
            "entire cloud (otherwise --sync-path is the right answer).",
        ],
    )
    var fullTree: Boolean = false

    // An exclusive group, so picocli refuses `--upload-only --download-only` at parse time.
    @ArgGroup(exclusive = true, multiplicity = "0..1")
    var direction: Direction? = null

    class Direction {
        @Option(names = ["--upload-only"], description = ["Only sync local changes to remote (skip downloads). An item renamed in the cloud gets its local name back there. A file changed on both sides is left as it is when settling it would change a local file. What was deleted in the cloud is deleted here by the next normal sync."])
        var uploadOnly: Boolean = false

        @Option(names = ["--download-only"], description = ["Only sync remote changes to local (skip uploads). A file changed on both sides is left as it is when settling it would change the cloud."])
        var downloadOnly: Boolean = false
    }

    val uploadOnly: Boolean
        get() = direction?.uploadOnly == true

    val downloadOnly: Boolean
        get() = direction?.downloadOnly == true

    @Option(names = ["--force-delete"], description = ["Override deletion safeguard (max_delete_percentage)"])
    var forceDelete: Boolean = false

    // Matters only with the profile's `top_level_guard = true` (default off), which skips deletes in a top-level cloud
    // folder never hydrated here. They are recorded in skipped-ops.jsonl either way.
    @Option(
        names = ["--ignore-top-level-guard"],
        description = [
            "Bypass the guard that skips remote deletes inside a top-level cloud folder from which",
            "nothing was ever downloaded here. The guard is off by default unless the profile sets",
            "top_level_guard = true, so this flag only has an effect then. skipped-ops.jsonl",
            "records both skipped deletes and deletes that were sent; check it before overriding.",
        ],
    )
    var ignoreTopLevelGuard: Boolean = false

    @Option(
        names = ["--propagate-deletes"],
        description = [
            "UD-737: also propagate local-side deletions to remote. REQUIRES --upload-only",
            "(refused without it).",
            "Default for --upload-only is to skip del-remote entirely (push-additive semantics). A file changed in the cloud since is not deleted.",
        ],
    )
    var propagateDeletes: Boolean = false

    @Option(names = ["--exclude"], description = ["Exclude paths matching glob pattern (repeatable)"])
    var cliExcludePatterns: List<String> = emptyList()

    @Option(
        names = ["--streaming-reconciliation"],
        description = [
            "Override the streaming-reconciliation mode for this run.",
            "auto (default): use the TOML key or the persisted sentinel; fall back to off.",
            "on:  force streaming (per-page reconcile, deferred deletes).",
            "off: force the legacy single-shot accumulate-then-reconcile path.",
        ],
    )
    var streamingReconciliationCli: String = "auto"

    @Option(
        names = ["--fast-bootstrap"],
        description = [
            "UD-223: skip first-sync enumeration by adopting the remote's current state",
            "as the cursor. Items already present on the remote before this moment stay",
            "invisible until they next mutate. OneDrive only; other providers warn + ignore.",
        ],
    )
    var fastBootstrap: Boolean = false

    @Option(
        names = ["--trace-requests"],
        description = [
            "Print a per-run summary of the provider's HTTP requests (attempts by method, endpoint",
            "kind and outcome, retries, throttles, bytes) after a one-shot sync. Content-free: no",
            "URL, path or name is printed.",
        ],
    )
    var traceRequests: Boolean = false

    @Spec
    lateinit var spec: CommandSpec

    private val log = LoggerFactory.getLogger(SyncCommand::class.java)

    private fun parseStreamingOverride(): Boolean? =
        when (streamingReconciliationCli.lowercase()) {
            "on", "true", "yes" -> true
            "off", "false", "no" -> false
            "auto", "" -> null
            else ->
                throw CommandLine.ParameterException(
                    spec.commandLine(),
                    "--streaming-reconciliation must be one of auto|on|off; got '$streamingReconciliationCli'",
                )
        }

    // Set once the profile lock is held.
    private var shutdown: SyncShutdown? = null

    override fun run() {
        try {
            runSync()
        } finally {
            // Every way out closes what the run opened and releases the profile lock last; only the first release does it.
            shutdown?.release()
        }
    }

    private fun runSync() {
        // Before any resolveCurrentProfile() call, so `-p X sync` and `sync X` resolve the same profile.
        applyPositionalProfile(parent, profilePositional)
        // The pairs the @ArgGroup cannot express (they share --dry-run).
        if (dryRun && forceDelete) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--dry-run and --force-delete are mutually exclusive: --force-delete is a no-op when no writes happen.",
            )
        }
        // The watch loop calls syncOnce without the dry-run flag: `--watch --dry-run` would run real downloads, uploads
        // and deletes.
        if (dryRun && watch) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--dry-run and --watch are mutually exclusive: a dry-run previews one pass, --watch loops and would run real syncs.",
            )
        }
        // `--reset --dry-run` is a virtual reset on a shadow DB (below).

        // --upload-only is push-additive by default; --propagate-deletes adds the remote deletes.
        if (propagateDeletes && !uploadOnly) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--propagate-deletes is only valid together with --upload-only.",
            )
        }
        // Widening and scoping contradict each other.
        if (fullTree && syncPaths.isNotEmpty()) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--full-tree and --sync-path are mutually exclusive: --full-tree clears the persisted scope and reconciles the whole cloud; --sync-path constrains the run to the given subtrees.",
            )
        }
        // Before anything is touched: --reset clears the state, and a mistyped value must not cost a full rescan.
        parseStreamingOverride()
        // Backslash paths from PowerShell completion would otherwise match nothing in the engine's forward-slash filter.
        syncPaths = SyncScope.normalize(syncPaths).toMutableList()
        // Before the lock or anything else mutates: `sync` is the mirror-mode command.
        parent.requireProfileMode(parent.resolveCurrentProfile(), ProfileMode.MIRROR, "sync")
        // Asked before the lock, so an open question does not hold the profile. A dry run asks nothing.
        if (reset && !dryRun) {
            StateReset.refusal("sync", parent.resolveCurrentProfile().name, yes)?.let {
                System.err.println(it)
                runExitCode = 1
                return
            }
        }
        val lock = parent.acquireProfileLock()
        // One shutdown hook for the whole run: it stops the run, waits for the pass (at most SyncShutdown.DEADLINE_MS),
        // closes what the run registers and releases the lock last. The JVM runs hooks concurrently, so no second one.
        val shutdown = SyncShutdown().also { this.shutdown = it }
        shutdown.unlockingLast { lock.unlock() }

        // Warn, don't abort, about a FUSE mount left by a killed MountCommand.
        val staleMounts = StaleMountDetector.detectStaleFuseUnidriveMounts()
        if (staleMounts.isNotEmpty()) {
            System.err.println(
                "WARNING: detected ${staleMounts.size} stale Universal Drive FUSE mount(s) " +
                    "(likely from a kill -9'd `unidrive mount` parent): ${staleMounts.joinToString()}.",
            )
            // The real path, so each command can be pasted as is.
            System.err.println("These mounts no longer serve data. Clean up with:")
            staleMounts.forEach { System.err.println("  fusermount3 -u $it") }
        }

        val profile = parent.resolveCurrentProfile().also { if (watch) LogOwnership.claim(it.name) } // #897: a watch owns its log
        // Skipped by a dry run (see restrictProfileForSync).
        restrictProfileForSync(dryRun, parent.providerConfigDir())
        // The config folder and config.toml owner-only too, and the first-start migration of plaintext secrets; a dry
        // run skips both.
        if (!dryRun) {
            StoragePermissions.restrictConfig(parent.configBaseDir())
            ConfigSecretMigration.migrateAtStart(parent.configBaseDir().resolve("config.toml"))
        }
        val rawProvider = parent.createProvider()
        shutdown.closing(SyncShutdown.Step.PROVIDER) { rawProvider.close() }
        // The opt-in per-run request summary; the sink is read per request.
        val requestTrace = if (traceRequests) RequestTraceSummary() else null
        requestTrace?.let { rawProvider.attachRequestMetrics(it) }
        if (watch && requestTrace != null) System.err.println("--trace-requests prints its summary after a one-shot sync; --watch prints none.")
        val config = parent.loadSyncConfig()
        // After provider and config, whose errors exit the JVM: an earlier hook would wait out its deadline.
        Runtime.getRuntime().addShutdownHook(Thread({ shutdown.shutdownAndWait() }, "unidrive-sync-shutdown"))
        // config sync_path is the standing scope; --sync-path replaces it. --full-tree against a configured scope is
        // refused: an operator refusal, one line and exit 1, not a usage error.
        if (fullTree && config.syncPaths.isNotEmpty()) {
            System.err.println(
                "Sync error: --full-tree conflicts with sync_path in config.toml for profile '${profile.name}' " +
                    "(${config.syncPaths.joinToString(", ")}). Remove sync_path from the profile to reconcile the whole drive.",
            )
            // Released before the exit, so the hook finds nothing to stop.
            shutdown.release()
            System.exit(1)
            return
        }
        val effectiveSyncPaths = resolveSyncPaths(syncPaths, config.syncPaths)
        val effectiveDirection =
            when {
                uploadOnly -> SyncDirection.UPLOAD
                downloadOnly -> SyncDirection.DOWNLOAD
                else -> config.syncDirection
            }
        // logback.xml owns default file logging; this only adds the `log_file` redirect.
        val logFile = config.logFile
        if (logFile != null) {
            java.nio.file.Files
                .createDirectories(logFile.parent)
            configureFileLogging(logFile)
        }

        // The trash namespace is read-only: this wrapper is the last line of that rule.
        val trash = TrashNamespace(config.trashFolderName(profile.name))
        val provider = ReadOnlyTrashProvider(rawProvider, trash)

        val dbPath = parent.providerConfigDir().resolve("state.db")

        // A dry run never touches the real state.db: it works on a throwaway snapshot. With --reset the snapshot is
        // wiped, keeping the stored sync_root so the drift detector still has a baseline.
        val db: StateDatabase
        if (dryRun) {
            db = StateDatabase.snapshotOf(dbPath)
            if (reset) {
                val scope = ScopeState(db)
                val realSyncRoot = scope.root
                db.resetAll()
                if (!realSyncRoot.isNullOrEmpty()) {
                    scope.setRoot(realSyncRoot)
                }
                println("Sync state virtually reset (dry-run; on-disk state.db untouched).")
            } else {
                println("Dry-run: working on a throwaway copy of state.db; the real state is not touched.")
            }
        } else {
            // Copied before the file is opened, under the profile lock.
            val resetBackup =
                if (reset) {
                    try {
                        StateReset.backup(dbPath)
                    } catch (e: java.io.IOException) {
                        System.err.println("Sync error: state.db could not be copied aside (${e.message}); nothing was reset.")
                        runExitCode = 1
                        return
                    }
                } else {
                    null
                }
            db = StateDatabase(dbPath)
            db.initialize()
            if (reset) {
                val removed = db.resetAllReporting().summary()
                println(if (resetBackup != null) "Sync state cleared ($removed); the previous state.db is saved as $resetBackup." else "Sync state cleared ($removed).")
            }
        }
        shutdown.closing(SyncShutdown.Step.DATABASE) { db.close() }

        applyConfigPinRules(db, config, profile.name)

        val cliReporter = CliProgressReporter(dryRun = dryRun)

        val notifyReporter =
            if (config.desktopNotifications && NotifyProgressReporter.isAvailable()) {
                NotifyProgressReporter(profile.name)
            } else {
                null
            }

        // Every run serves IPC, one-shot too, so the tray and `status` can show progress. The profile lock rules out a
        // socket collision.
        val socketPath = IpcServer.defaultSocketPath(profile.name)
        // A mirror profile keeps no hydration cache, so only the logs are restricted.
        StoragePermissions.restrictLogDir(StoragePermissions.defaultLogDir())
        // New IPC tokens before the socket listens (docs/dev/specs/ipc-authentication.md); the sync never runs without
        // its authenticated IPC.
        val ipcAuth =
            try {
                IpcAuth.issueOrReport(parent.providerConfigDir(), profile.name, BuildInfo.versionString())
            } catch (_: IpcAuth.StartupRefused) {
                shutdown.release()
                kotlin.system.exitProcess(IpcAuth.STARTUP_REFUSED_EXIT_CODE)
            }
        val ipcServer = IpcServer(socketPath, auth = ipcAuth)
        shutdown.closing(SyncShutdown.Step.IPC_SERVER) { ipcServer.close() }
        val ipcReporter = IpcProgressReporter(ipcServer, profile.name)
        val delegates = mutableListOf<ProgressReporter>(cliReporter, ipcReporter)
        if (notifyReporter != null) delegates.add(notifyReporter)
        val reporter = CompositeReporter(delegates)

        // Shown before the first del-remote, so a wrong sync_root is spotted. ASCII for Windows console codepages.
        val directionLabel = effectiveDirection.name.lowercase()
        val mode =
            buildString {
                append(directionLabel)
                if (dryRun) append(", dry-run")
                if (forceDelete) append(", force-delete")
                if (propagateDeletes) append(", propagate-deletes")
                if (watch) append(", watch")
                if (fullTree) append(", full-tree")
            }
        // Shown only when set, so a mistyped sub-path is seen before the scan.
        val syncPathSegment = if (effectiveSyncPaths.isNotEmpty()) " sync_path=${effectiveSyncPaths.joinToString(",")}" else ""
        println(
            "sync: profile=${profile.name} type=${profile.type} " +
                "sync_root=${config.syncRoot}$syncPathSegment mode=$mode",
        )

        // Created early so the engine can suppress echo events; started only with --watch.
        val watcher = if (watch) LocalWatcher(config.syncRoot) else null
        watcher?.let { w -> shutdown.closing(SyncShutdown.Step.WATCHER) { w.stop() } }

        val dataDir = profileDataDir(profile.name)
        val conflictLog =
            ConflictLog(
                logFile = parent.providerConfigDir().resolve("conflicts.jsonl"),
                backupDir = dataDir.resolve("conflict-backups"),
            )

        val trashManager = if (config.trashEmulation) TrashManager(config.syncRoot) else null
        val versionManager =
            if (config.fileVersioning) {
                org.krost.unidrive.sync
                    .VersionManager(config.syncRoot)
            } else {
                null
            }

        // JSONL audit-YYYY-MM-DD.jsonl in the profile folder; a failed emit is a WARN and never blocks the sync.
        val auditLog =
            org.krost.unidrive.sync.audit
                .AuditLog(parent.providerConfigDir(), profile.name)

        // Precedence: CLI > TOML > sync_state sentinel > false.
        val streamingCliOverride: Boolean? = parseStreamingOverride()
        val streamingSentinel: Boolean? =
            db.getSyncState(SyncConfig.STREAMING_RECONCILIATION_SENTINEL_KEY)?.toBooleanStrictOrNull()
        val effectiveStreaming =
            SyncConfig.resolveStreamingReconciliation(
                cliOverride = streamingCliOverride,
                tomlValue = config.streamingReconciliation,
                sentinel = streamingSentinel,
            )

        val engine =
            SyncEngine(
                provider = provider,
                trashNamespace = trash,
                db = db,
                syncRoot = config.syncRoot,
                conflictPolicy = config.conflictPolicy,
                conflictOverrides = config.providerConflictOverrides(profile.name),
                excludePatterns = config.effectiveExcludePatterns(profile.name) + cliExcludePatterns,
                reporter = reporter,
                failureLogPath = parent.providerConfigDir().resolve("failures.jsonl"),
                conflictLog = conflictLog,
                syncPaths = effectiveSyncPaths,
                standingScope = config.syncPaths,
                syncDirection = effectiveDirection,
                propagateDeletes = propagateDeletes,
                maxDeletePercentage = config.maxDeletePercentage,
                maxDeleteAbsolute = config.maxDeleteAbsolute,
                maxDeletePerSubtreePercent = config.maxDeletePerSubtreePercent,
                maxDeleteMajority = config.maxDeleteMajority,
                verifyIntegrity = config.verifyIntegritySetting(profile.name), maxPendingAttempts = config.maxPendingAttempts(profile.name),
                providerId = profile.type,
                // Per account, not per type: two accounts must not collide on the same remote paths in one cache.
                cacheKey = profile.name,
                useTrash = config.useTrash,
                echoSuppress = watcher?.let { w -> { path: String -> w.suppress(path) } },
                echoUnsuppress = watcher?.let { w -> { path: String -> w.unsuppress(path) } },
                trashManager = trashManager,
                trashRetentionDays = config.trashRetentionDays,
                versionManager = versionManager,
                maxVersions = config.maxVersions,
                versionRetentionDays = config.versionRetentionDays,
                bandwidthLimits = config.bandwidthLimits(profile.name),
                // The CLI flag wins over the profile key.
                fastBootstrap = fastBootstrap || profile.rawProvider?.fast_bootstrap == true,
                auditLog = auditLog,
                // Clears the persisted effective_scope.
                allowFullTreeReconciliation = fullTree,
                // Bypassed unless the profile sets `top_level_guard = true`; the flag always bypasses.
                ignoreTopLevelGuard = resolveIgnoreTopLevelGuard(ignoreTopLevelGuard, config, profile.name),
                skippedOpsLogPath = parent.providerConfigDir().resolve("skipped-ops.jsonl"),
                streamingReconciliation = effectiveStreaming,
                // A mirror has no hydration uploads.
                uploadInFlight = { _ -> false },
                // The profile's ignore rules.
                mirrorIgnore = config.ignoreSettings(profile.name),
            )

        // Webhook subscription store. A dry run must use the snapshot, not the real database file.
        val subscriptionStore = SubscriptionStore(if (dryRun) db.file else dbPath)
        subscriptionStore.initialize()
        shutdown.closing(SyncShutdown.Step.SUBSCRIPTIONS) { subscriptionStore.close() }

        // run()'s release closes what was opened, in the order of SyncShutdown.
        try {
            // No MDCContext() here: it cloned the MDC map on every dispatch (most of all allocation in a JFR profile).
            // Worker log lines therefore lack the scan tag.
            runBlocking(org.krost.unidrive.http.Priority.Foreground) {
                // What the shutdown hook cancels and waits for; the IPC accept loop is a child too.
                shutdown.attach(coroutineContext.job)
                try {
                    // A mirror profile runs no hydration runtime and serves no hydration verbs.

                    // Every verb is registered before the socket binds, and nothing binds until authentication succeeded.
                    // Progress reported meanwhile reaches no subscriber.
                    ipcServer.registerSyncSubscribeVerb()

                    provider.authenticateOrSignIn()
                    ipcServer.start(this)

                    // Records a missing account_id once per run, bounded; a failure never stops the run, and a dry run leaves the
                    // folder alone. The job is kept for the exit's bounded drain.
                    val identityJob = if (!dryRun) AccountOwner.recordInBackground(this, parent.providerConfigDir(), rawProvider) else null

                    val rpConfig = profile.rawProvider
                    // Fires one renewal per (lifetime − 24h); cancelled with this scope.
                    var renewalScheduler: SubscriptionRenewalScheduler? = null
                    if (watch && rpConfig?.webhook == true) {
                        renewalScheduler =
                            SubscriptionRenewalScheduler(
                                scope = this,
                                store = subscriptionStore,
                                renew = { pn ->
                                    // The scheduler is passed back in to re-arm; its own job is in its tail, so isScheduledAndValid is false.
                                    ensureSubscription(rawProvider, subscriptionStore, pn, rpConfig, renewalScheduler)
                                },
                            )
                        shutdown.closing(SyncShutdown.Step.RENEWALS, renewalScheduler::cancelAll)
                        ensureSubscription(rawProvider, subscriptionStore, profile.name, rpConfig, renewalScheduler)
                    }

                    if (watch) {
                        println("Starting continuous sync to ${config.syncRoot}")

                        // Wake hints of the provider's push channel, so a remote change ends the poll wait early. Conflated.
                        val remoteWakeChannel = Channel<Unit>(Channel.CONFLATED)
                        // While hints are recent (within WS_SILENCE_THRESHOLD_MS, well above socket.io's reconnect window) the push
                        // channel is healthy and the poll collapses to max_poll_interval.
                        val lastRemoteWakeMs = java.util.concurrent.atomic.AtomicLong(0L)
                        engine.registerRemoteWakeListener(this) {
                            lastRemoteWakeMs.set(System.currentTimeMillis())
                            remoteWakeChannel.trySend(Unit)
                        }

                        var cycleFailures = 0
                        var idleCycles = 3 // start in NORMAL state
                        var lastState = pollStateName(idleCycles)

                        // The boot sync runs first: it creates sync_root, which LocalWatcher.start() needs. The empty-sync_root guard
                        // aborts before both, leaving no empty folder behind.
                        ipcReporter.emitSyncStarted()
                        try {
                            if (rpConfig?.webhook == true) {
                                ensureSubscription(rawProvider, subscriptionStore, profile.name, rpConfig, renewalScheduler)
                            }
                            engine.syncOnce(forceDelete = forceDelete, reason = org.krost.unidrive.sync.SyncReason.BOOT)
                            cycleFailures = 0
                            val hadBootChanges = (cliReporter.lastDownloaded + cliReporter.lastUploaded + cliReporter.lastConflicts) > 0
                            if (hadBootChanges) idleCycles = 0 else idleCycles++
                        } catch (e: AuthenticationException) {
                            ipcReporter.emitSyncError(e.message ?: "Authentication error")
                            System.err.println("Authentication error, stopping: ${e.message}")
                            runExitCode = 1
                            return@runBlocking
                        } catch (e: Exception) {
                            // A pass the shutdown hook cancelled is not a failed pass; any other cancellation is.
                            if (shutdown.stopRequested) throw e
                            ipcReporter.emitSyncError(e.message ?: "Sync failed")
                            cycleFailures++
                            System.err.println(GuardCliText.watchBootFailureLine(e))
                            // The watcher still starts, so later cycles can recover.
                        }

                        watcher!!.start()

                        while (!shutdown.stopRequested) {
                            var hadChanges = false
                            try {
                                if (rpConfig?.webhook == true) {
                                    ensureSubscription(rawProvider, subscriptionStore, profile.name, rpConfig, renewalScheduler)
                                }

                                ipcReporter.emitSyncStarted()
                                engine.syncOnce(forceDelete = forceDelete, reason = org.krost.unidrive.sync.SyncReason.WATCH_POLL)
                                cycleFailures = 0
                                hadChanges = (cliReporter.lastDownloaded + cliReporter.lastUploaded + cliReporter.lastConflicts) > 0
                            } catch (e: AuthenticationException) {
                                ipcReporter.emitSyncError(e.message ?: "Authentication error")
                                System.err.println("Authentication error, stopping: ${e.message}")
                                runExitCode = 1
                                break
                            } catch (e: Exception) {
                                // Cancelled by the shutdown hook (see the boot pass).
                                if (shutdown.stopRequested) throw e
                                ipcReporter.emitSyncError(e.message ?: "Sync failed")
                                cycleFailures++
                                val backoffMs = watchFailureBackoffMs(cycleFailures)
                                System.err.println(GuardCliText.watchCycleFailureLine(cycleFailures, backoffMs, e))
                                delay(backoffMs)
                                continue
                            }

                            if (hadChanges) {
                                idleCycles = 0
                            } else {
                                idleCycles++
                            }

                            val lastWake = lastRemoteWakeMs.get()
                            val wsHealthy =
                                lastWake > 0 && (System.currentTimeMillis() - lastWake) < WS_SILENCE_THRESHOLD_MS
                            val adaptiveSeconds =
                                computePollIntervalWithWs(
                                    idleCycles,
                                    config.minPollInterval,
                                    config.pollInterval,
                                    config.maxPollInterval,
                                    wsHealthy,
                                )
                            val failureBackoffSeconds = if (cycleFailures > 0) (watchFailureBackoffMs(cycleFailures) / 1000).toInt() else 0
                            val intervalSeconds = maxOf(adaptiveSeconds, failureBackoffSeconds)

                            val currentState = pollStateName(idleCycles)
                            if (currentState != lastState) {
                                if (parent.verbose) println("Polling: $currentState (${intervalSeconds}s)")
                                ipcReporter.emitPollState(currentState, intervalSeconds, idleCycles)
                                lastState = currentState
                            }

                            // A local watcher event or a remote-wake hint wakes the next pass; else the poll interval.
                            val localWaiter = async { watcher.awaitChange(intervalSeconds.toLong().seconds) }
                            val remoteWaiter = async { remoteWakeChannel.receive() }
                            val wokeEarly =
                                select<Boolean> {
                                    localWaiter.onAwait { fired ->
                                        remoteWaiter.cancel()
                                        fired
                                    }
                                    remoteWaiter.onAwait {
                                        localWaiter.cancel()
                                        true
                                    }
                                }
                            if (wokeEarly) idleCycles = 0

                            watcher.drainChanges()
                        }
                    } else {
                        // Catch everything so cleanup and System.exit are always reached: a throw unwinding runBlocking would park in
                        // joinBlocking forever on the AF_UNIX accept loop (Windows cannot cancel it), with no error line.
                        var failure: Throwable? = null
                        try {
                            engine.syncOnce(
                                dryRun = dryRun,
                                forceDelete = forceDelete,
                                reason = org.krost.unidrive.sync.SyncReason.MANUAL,
                                skipTransfers = skipTransfers,
                                skipRemoteGather = skipRemoteGather,
                            )
                        } catch (e: Throwable) {
                            failure = e
                        }
                        // A pass cancelled by Ctrl-C did not fail; the exit code is the signal's.
                        if (failure != null && !(failure is CancellationException && shutdown.stopRequested)) {
                            System.err.println(renderSyncFailure(failure))
                            // Stack trace only for unexpected failures under -v: an operator-facing message is complete.
                            if (parent.verbose && !isOperatorFacing(failure)) {
                                failure.printStackTrace(System.err)
                            }
                        }
                        // Before the exit.
                        requestTrace?.let { println(it.render()) }
                        System.out.flush()
                        System.err.flush()
                        drainIdentityJob(identityJob, shutdown.stopRequested)
                        // Closes IPC, provider, subscription store and state.db, then releases the profile lock.
                        shutdown.release()
                        // System.exit rather than unwinding runBlocking, which would park on the accept loop.
                        System.exit(exitCodeFor(failure, reporter.lastFailedCount))
                    }
                } finally {
                    // Any other way out of the body would leave runBlocking waiting for the accept loop, parked in a native accept
                    // that cancellation cannot interrupt: closing the server channel ends it, for a throw and a plain return.
                    runCatching { ipcServer.close() }
                }
            }
        } catch (e: AuthenticationException) {
            // Exits the JVM; the hook closes and releases.
            parent.handleAuthError(e, rawProvider)
        } catch (e: CancellationException) {
            // Cancelled by the shutdown hook: no error line.
            if (!shutdown.stopRequested) throw e
        }
    }

    private suspend fun ensureSubscription(
        rawProvider: CloudProvider,
        store: SubscriptionStore,
        profileName: String,
        rawProviderConfig: org.krost.unidrive.sync.RawProvider,
        scheduler: SubscriptionRenewalScheduler?,
    ) {
        val oneDrive = rawProvider as? OneDriveProvider ?: return
        val webhookUrl = rawProviderConfig.webhook_url ?: return

        // Fast path: a renewal is armed and the subscription comfortably valid.
        if (scheduler?.isScheduledAndValid(profileName) == true) {
            return
        }

        val now = Instant.now()
        val existing = store.get(profileName)
        if (existing != null) {
            val timeToExpiry = ChronoUnit.HOURS.between(now, existing.expiresAt)
            if (timeToExpiry > 24) {
                // Arm the scheduler so the next call takes the fast path.
                scheduler?.schedule(profileName)
                return
            }
            if (timeToExpiry > 1) {
                val newExpiry = now.plus(3, ChronoUnit.DAYS)
                val renewed = oneDrive.renewSubscription(existing.subscriptionId, newExpiry.toString())
                if (renewed) {
                    store.save(profileName, existing.subscriptionId, newExpiry)
                    log.debug("Webhook subscription renewed for profile {}", profileName)
                    scheduler?.schedule(profileName)
                    return
                }
                log.warn("Webhook subscription renewal failed for profile {}, creating new subscription", profileName)
            }
            store.delete(profileName)
        }

        val expiry = now.plus(3, ChronoUnit.DAYS)
        val sub = oneDrive.createSubscription(webhookUrl, expiry.toString(), profileName)
        if (sub != null) {
            val subExpiry =
                sub.expirationDateTime
                    ?.let { runCatching { Instant.parse(it) }.getOrNull() }
                    ?: expiry
            store.save(profileName, sub.id, subExpiry)
            log.debug("Webhook subscription created for profile {}: {}", profileName, sub.id)
            scheduler?.schedule(profileName)
        } else {
            log.warn("Failed to create webhook subscription for profile {}", profileName)
        }
    }

    private fun configureFileLogging(logFile: java.nio.file.Path) {
        val context = org.slf4j.LoggerFactory.getILoggerFactory() as ch.qos.logback.classic.LoggerContext
        val appender = redirectFileAppender(context, logFile)
        val root = context.getLogger(ch.qos.logback.classic.Logger.ROOT_LOGGER_NAME)
        root.addAppender(appender)
    }

    private fun applyConfigPinRules(
        db: StateDatabase,
        config: SyncConfig,
        providerId: String,
    ) {
        for (pattern in config.providerPinIncludes(providerId)) {
            db.addPinRule(pattern, pinned = true)
        }
        for (pattern in config.providerPinExcludes(providerId)) {
            db.addPinRule(pattern, pinned = false)
        }
    }

    companion object {
        /**
         * 10 s, doubling, at most 10 min. The exponent is capped before the shift: the overflowed (negative) value
         * retried without any delay.
         */
        internal fun watchFailureBackoffMs(cycleFailures: Int): Long = minOf(10_000L * (1L shl (cycleFailures - 1).coerceIn(0, 6)), 600_000L)

        internal const val WS_SILENCE_THRESHOLD_MS: Long = 90_000L

        /** 0 = every action transferred; 1 = the run aborted; 2 = completed with per-action failures. */
        internal fun exitCodeFor(
            syncFailure: Throwable?,
            failedActions: Int,
        ): Int =
            when {
                syncFailure != null -> 1
                failedActions > 0 -> 2
                else -> 0
            }

        /**
         * No stack traces for operators: an operator-facing guard's message is the whole error; anything else keeps
         * its class name, and its trace only with [verbose].
         */
        internal fun renderSyncFailure(failure: Throwable): String {
            val message = GuardCliText.messageOrNull(failure) ?: failure.message?.takeIf { it.isNotBlank() }
            return if (isOperatorFacing(failure) && message != null) {
                "Sync error: $message"
            } else {
                "Sync error: ${failure.javaClass.simpleName}: ${message ?: "(no message)"}"
            }
        }

        /** Operator-correctable conditions, as opposed to internal defects. */
        internal fun isOperatorFacing(failure: Throwable): Boolean =
            failure is IllegalStateException || failure is IllegalArgumentException

        internal fun normalizeSyncPath(raw: String?): String? = SyncScope.normalizePath(raw)

        internal fun resolveSyncPaths(
            cli: List<String>,
            configured: List<String>,
        ): List<String> = cli.ifEmpty { configured }
    }
}
