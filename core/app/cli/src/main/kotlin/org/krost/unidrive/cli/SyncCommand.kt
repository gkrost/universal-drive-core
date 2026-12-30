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
 * Owner-only credentials and profile folder before the provider reads them (StoragePermissions). A dry run
 * writes nothing and must not lock the operator out either: an elevated dry run once tightened the folder so
 * a later non-elevated invocation failed with an IOException (archive#626 item 1).
 */
internal fun restrictProfileForSync(
    dryRun: Boolean,
    profileDir: Path,
) {
    if (!dryRun) StoragePermissions.restrictProfile(profileDir)
}

@Command(name = "sync", description = ["Sync files with cloud provider"], mixinStandardHelpOptions = true)
open class SyncCommand : Runnable, CommandLine.IExitCodeGenerator {
    /**
     * The exit code of a run that ends without a throw. 0 unless `--watch` stopped on an authentication
     * error (archive#1082): a supervisor must see that the watch ended because the sign-in is gone; or a
     * `--reset` was refused, declined or could not copy state.db aside (#100), and nothing ran.
     */
    private var runExitCode: Int = 0

    override fun getExitCode(): Int = runExitCode

    // refresh/apply override these via subclass to drive partial syncs.
    // refresh = skipTransfers=true (Pass 1 only, defer byte transfers).
    // apply = skipRemoteGather=true (no provider.delta(), let recovery loops drive).
    // sync = both false (current behaviour).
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

    // UD-256: operator opt-in to take a profile out of scoped-bidirectional mode.
    // After any --sync-path run, the engine persists the scope and refuses bare
    // bidirectional apply on that profile (which would propagate "out-of-scope
    // cloud paths = local deletes" to the cloud). --full-tree clears the persisted
    // scope and runs whole-cloud reconciliation in one go. Mutually exclusive with
    // --sync-path (you either widen or you scope; you can't do both in one run).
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

    // UD-243: picocli @ArgGroup(exclusive = true) rejects `--upload-only
    // --download-only` together at parse time with exit 2, instead of letting
    // the flags slide through to the engine. `multiplicity = "0..1"` keeps
    // both-absent (the default bidirectional case) legal. The nested class is
    // an implementation detail — callers read `uploadOnly` / `downloadOnly`
    // via the backing-field delegates below.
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

    // UD-264: opt-out for the top-level-never-hydrated delete guard. Default
    // (false) skips del-remote actions whose top-level cloud folder has never
    // had a hydrated descendant locally — exactly the 2026-05-16 incident
    // shape. When true, the engine still records skipped paths to
    // skipped-ops.jsonl but does NOT drop the action. Reserved for the rare
    // case where the operator genuinely wants to purge a never-touched
    // top-level (e.g. final cleanup after rename).
    @Option(
        names = ["--ignore-top-level-guard"],
        description = [
            "UD-264: bypass the top-level-never-hydrated del-remote guard. DANGER: this re-enables",
            "the 2026-05-16 incident pattern — only use when you've audited skipped-ops.jsonl and",
            "consciously want to purge a cloud subtree that has never been hydrated locally.",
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

    // gkrost/unidrive-cli#213: the run's shutdown sequence, set once the profile lock is held.
    private var shutdown: SyncShutdown? = null

    override fun run() {
        try {
            runSync()
        } finally {
            // gkrost/unidrive-cli#213: every way out of the run (a return, a refusal, a throw) closes what the run opened
            // and releases the profile lock last, through the sequence of its shutdown hook. Only the first release does it.
            shutdown?.release()
        }
    }

    private fun runSync() {
        // Positional <profile> arg (mirror MountCommand): set parent.provider
        // before any resolveCurrentProfile() call — including the one
        // acquireProfileLock() makes on contention — so both
        // `unidrive -p X sync` and `unidrive sync X` resolve the same profile.
        applyPositionalProfile(parent, profilePositional)
        // UD-243: parse-time rejection of contradictory flag pairs. The
        // upload-only/download-only mutex is already enforced by the
        // @ArgGroup above; these remaining pairs share `--dry-run` and
        // therefore can't all be expressed as a single ArgGroup. Throwing
        // ParameterException still yields picocli exit 2 (the exception is
        // surfaced before any engine-side work runs).
        if (dryRun && forceDelete) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--dry-run and --force-delete are mutually exclusive: --force-delete is a no-op when no writes happen.",
            )
        }
        // The watch loop calls syncOnce without the dry-run flag, so `--watch --dry-run` ran real
        // downloads, uploads and deletes on every poll under a banner that said dry-run. A preview
        // of a loop has no meaning (each pass works on its own throwaway copy of state.db), so the
        // pair is refused rather than half-honoured.
        if (dryRun && watch) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--dry-run and --watch are mutually exclusive: a dry-run previews one pass, --watch loops and would run real syncs.",
            )
        }
        // UD-738: `--reset --dry-run` used to be rejected at parse time because
        // `--reset` clears state on disk and `--dry-run` is supposed to be
        // side-effect-free. Now reinterpreted as a *virtual* reset: open an
        // in-memory shadow DB for this run, leave the on-disk state.db
        // untouched. Wiring lives below where the DB is constructed.

        // UD-737: --propagate-deletes only makes sense as an opt-in modifier for
        // --upload-only. Without it, --upload-only's default is push-additive
        // (no del-remote). With it, locally-deleted entries propagate to remote.
        if (propagateDeletes && !uploadOnly) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--propagate-deletes is only valid together with --upload-only.",
            )
        }
        // UD-256: --full-tree (clear persisted scope, reconcile whole cloud) and
        // --sync-path (constrain to a subtree, add to persisted scope) are
        // contradictory in the same invocation. Reject at parse time.
        if (fullTree && syncPaths.isNotEmpty()) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--full-tree and --sync-path are mutually exclusive: --full-tree clears the persisted scope and reconciles the whole cloud; --sync-path constrains the run to the given subtrees.",
            )
        }
        // Checked before anything is touched: --reset clears the state, and a mistyped value must not cost a full rescan (archive#1085).
        parseStreamingOverride()
        // UD-405: normalise --sync-path at the CLI boundary. PowerShell tab-
        // completion routinely produces backslash-prefixed values like
        // `'\Project Notes'`; without normalisation the engine's
        // scope filter (which compares against forward-slash paths) silently
        // matches nothing and the sync runs against zero in-scope items.
        // Mirrors UD-299's sync_root normalisation philosophy: do-what-I-mean
        // for paths instead of failing loud.
        syncPaths = SyncScope.normalize(syncPaths).toMutableList()
        // archive#603 (U4): the hosting contract, before the lock or anything else mutates - `sync` is the
        // mirror-mode command; a modeless or mount profile is refused before anything is touched.
        parent.requireProfileMode(parent.resolveCurrentProfile(), ProfileMode.MIRROR, "sync")
        // #100: a reset throws away what the profile knows about its files, so it is asked for before the lock (a
        // question left open must not hold the profile). A dry run resets a throwaway copy only and asks nothing.
        if (reset && !dryRun) {
            StateReset.refusal("sync", parent.resolveCurrentProfile().name, yes)?.let {
                System.err.println(it)
                runExitCode = 1
                return
            }
        }
        val lock = parent.acquireProfileLock()
        // gkrost/unidrive-cli#213: one shutdown hook for the whole run, one-shot or --watch. It stops the run, waits for
        // the pass (at most SyncShutdown.DEADLINE_MS), closes what the run registers below and releases the lock last.
        // The JVM starts its hooks at once and in no order, so a second hook would race it.
        val shutdown = SyncShutdown().also { this.shutdown = it }
        shutdown.unlockingLast { lock.unlock() }

        // Spec mount-sync-mode-mutex §3.4.1: warn-but-do-not-abort if a
        // stale unidrive FUSE mount survived a kill -9'd MountCommand.
        val staleMounts = StaleMountDetector.detectStaleFuseUnidriveMounts()
        if (staleMounts.isNotEmpty()) {
            System.err.println(
                "WARNING: detected ${staleMounts.size} stale Universal Drive FUSE mount(s) " +
                    "(likely from a kill -9'd `unidrive mount` parent): ${staleMounts.joinToString()}.",
            )
            // Emit one ready-to-run command per detected mount (real path,
            // not a `<path>` placeholder) so the operator can copy-paste directly.
            System.err.println("These mounts no longer serve data. Clean up with:")
            staleMounts.forEach { System.err.println("  fusermount3 -u $it") }
        }

        val profile = parent.resolveCurrentProfile().also { if (watch) LogOwnership.claim(it.name) } // #897: a watch owns its log
        // Owner-only credentials and profile folder before the provider reads them (StoragePermissions);
        // a dry run skips it (see restrictProfileForSync).
        restrictProfileForSync(dryRun, parent.providerConfigDir())
        // issue#786: the same treatment for the config folder + config.toml itself (owner-only, so it
        // stops inheriting other principals' access), and the first-start migration of the config's
        // plaintext secret fields; both rewrite nothing, so a dry run skips them too.
        if (!dryRun) {
            StoragePermissions.restrictConfig(parent.configBaseDir())
            ConfigSecretMigration.migrateAtStart(parent.configBaseDir().resolve("config.toml"))
        }
        val rawProvider = parent.createProvider()
        shutdown.closing(SyncShutdown.Step.PROVIDER) { rawProvider.close() }
        // #578: the opt-in per-run request summary, attached through the same late-bound seam the daemon attaches
        // its recorder to; the tap reads the sink per request, so everything the run sends from here on is counted.
        val requestTrace = if (traceRequests) RequestTraceSummary() else null
        requestTrace?.let { rawProvider.attachRequestMetrics(it) }
        if (watch && requestTrace != null) System.err.println("--trace-requests prints its summary after a one-shot sync; --watch prints none.")
        val config = parent.loadSyncConfig()
        // #749 finding 5: after the provider and config, whose errors exit the JVM; an earlier hook would wait out its deadline.
        Runtime.getRuntime().addShutdownHook(Thread({ shutdown.shutdownAndWait() }, "unidrive-sync-shutdown"))
        // A sync_path in config.toml is the profile's standing scope; --sync-path
        // replaces it for this invocation. --full-tree would run unscoped against a
        // profile whose scope is configured, so it is refused rather than silently
        // overriding what the user wrote down. Thrown as a picocli ParameterException
        // this printed the whole usage block under the one-line message; it is an
        // operator refusal, not a usage error: one line, exit 1.
        if (fullTree && config.syncPaths.isNotEmpty()) {
            System.err.println(
                "Sync error: --full-tree conflicts with sync_path in config.toml for profile '${profile.name}' " +
                    "(${config.syncPaths.joinToString(", ")}). Remove sync_path from the profile to reconcile the whole drive.",
            )
            // Released before the exit, which runs the shutdown hook: the run is over, there is nothing for it to stop.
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
        // UD-251: default file logging is owned by logback.xml (writes to
        // ${LOCALAPPDATA}/unidrive/unidrive.log with MDC). Only attach an
        // additional programmatic appender when the user has explicitly set
        // `log_file` in config.toml to redirect output to a custom path.
        val logFile = config.logFile
        if (logFile != null) {
            java.nio.file.Files
                .createDirectories(logFile.parent)
            configureFileLogging(logFile)
        }

        // The trash namespace is read-only: the wrapper is the last line of that rule, and the same namespace goes to the
        // engine, whose guard and planner ask it too.
        val trash = TrashNamespace(config.trashFolderName(profile.name))
        val provider = ReadOnlyTrashProvider(rawProvider, trash)

        val dbPath = parent.providerConfigDir().resolve("state.db")

        // UD-738: virtual-reset mode. With `--reset --dry-run`, plan against a
        // fresh in-memory DB while leaving state.db on disk untouched. Copy
        // the real DB's stored sync_root into the shadow so UD-299's drift
        // detector still has a baseline to compare against (otherwise the
        // shadow would always look like "first sync ever" and the detector
        // would silently no-op).
        // A dry-run never touches the real state.db: it runs on a throwaway snapshot of it. With --reset the
        // snapshot is wiped (a virtual reset), keeping only the stored sync_root so the drift detector still has
        // a baseline to compare against.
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
            // #100: copied before the file is opened, under the profile lock: the copy is what the last run left.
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

        // Apply config pin patterns to DB
        applyConfigPinRules(db, config, profile.name)

        val cliReporter = CliProgressReporter(dryRun = dryRun)

        val notifyReporter =
            if (config.desktopNotifications && NotifyProgressReporter.isAvailable()) {
                NotifyProgressReporter(profile.name)
            } else {
                null
            }

        // UD-746 / UD-240a: advertise IPC for every sync run, not just
        // --watch. One-shot syncs (the common case for an operator running
        // `unidrive sync` from a shell) now expose their socket so the tray
        // and `unidrive status` can show live progress instead of "no
        // daemon." Profile lock (UD-272) ensures only one sync per profile
        // runs at a time, so socket creation can't collide.
        val socketPath = IpcServer.defaultSocketPath(profile.name)
        // archive#560 U6: a mirror profile keeps no hydration cache, so only the logs are restricted here.
        StoragePermissions.restrictLogDir(StoragePermissions.defaultLogDir())
        // New IPC tokens for this run, before the socket listens (docs/dev/specs/ipc-authentication.md):
        // the sync serves sync.subscribe as the daemon does, so it authenticates its clients the same way and
        // never runs without its IPC (the refusal is already reported as one line).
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

        // UD-296: surface profile + provider type + sync_root + direction up
        // front so users can spot sync_root drift (wrong directory pointed at)
        // before the planner produces its first del-remote line. ASCII-only
        // for Windows console codepage hostility.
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
        // UD-741: include sync_path conditionally — silent when unset (the
        // common case), surfaced when set so the user can spot a typo'd
        // sub-path before the scan eats minutes of wall-clock.
        val syncPathSegment = if (effectiveSyncPaths.isNotEmpty()) " sync_path=${effectiveSyncPaths.joinToString(",")}" else ""
        println(
            "sync: profile=${profile.name} type=${profile.type} " +
                "sync_root=${config.syncRoot}$syncPathSegment mode=$mode",
        )

        // Create the watcher early so SyncEngine can suppress echo events.
        // In non-watch mode we still pass the callbacks (they become no-ops since
        // watcher is only started in watch mode).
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

        // UD-113: structured per-action audit log. JSONL date-stamped under
        // {profileConfigDir}/audit-YYYY-MM-DD.jsonl. Always-on; emit failures
        // are swallowed at WARN, never blocks the sync engine.
        val auditLog =
            org.krost.unidrive.sync.audit
                .AuditLog(parent.providerConfigDir(), profile.name)

        // Streaming reconciliation: resolve effective mode in precedence
        // order (CLI > TOML > sync_state sentinel > false). See
        // [SyncConfig.resolveStreamingReconciliation] doc for the rationale.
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
                // Cache namespace keyed per-account (profile.name), not per-type: two accounts of the same
                // provider type must not share one hydration cache dir and collide on identical remote paths.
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
                // UD-223: CLI flag wins over config.toml per-profile setting.
                fastBootstrap = fastBootstrap || profile.rawProvider?.fast_bootstrap == true,
                auditLog = auditLog,
                // UD-256: pass --full-tree through to the engine so it clears the
                // persisted effective_scope and bypasses the bare-bidirectional refusal.
                allowFullTreeReconciliation = fullTree,
                // UD-264: opt-out for the top-level-never-hydrated guard: the profile's `top_level_guard` (default off), or the flag.
                ignoreTopLevelGuard = resolveIgnoreTopLevelGuard(ignoreTopLevelGuard, config, profile.name),
                skippedOpsLogPath = parent.providerConfigDir().resolve("skipped-ops.jsonl"),
                streamingReconciliation = effectiveStreaming,
                // archive#301/#560 U6: a mirror has no hydration uploads to ask about — the cache-eviction
                // reap guard is permanently clear here.
                uploadInFlight = { _ -> false },
                // archive#660: the profile's ignore rules (rule files in the sync root, honor_gitignore, ignore_rules).
                mirrorIgnore = config.ignoreSettings(profile.name),
            )

        // Webhook subscription store (shared DB file, separate table)
        // In a dry-run the store must share the snapshot, not open the real database file.
        val subscriptionStore = SubscriptionStore(if (dryRun) db.file else dbPath)
        subscriptionStore.initialize()
        shutdown.closing(SyncShutdown.Step.SUBSCRIPTIONS) { subscriptionStore.close() }

        // What the run opened is closed by run()'s release, in the order of SyncShutdown, on every way out.
        try {
            // UD-254a: dropped MDCContext() here. Live JFR (2026-05-02) showed
            // `LogbackMDCAdapter.getPropertyMap` accounting for 80.63 % of all
            // allocation pressure — every coroutine resume on this hot path was
            // cloning the MDC HashMap (getCopyOfContextMap save + setContextMap
            // restore = 2 allocations per dispatch). With Pass-2 upload workers
            // suspending repeatedly through Ktor's HTTP/2 stack the count went
            // into the millions.
            //
            // UD-212 originally added MDCContext() so worker-thread log lines
            // would inherit the `profile=<name>` MDC tag. Trade now: worker
            // log lines lose `[profile]` / `[scan]` interpolation. Acceptable
            // because (a) one daemon = one profile (logs are unambiguous) and
            // (b) scan/profile are still on the synchronous main thread for
            // the engine's banner lines (`Scan started`/`Scan ended`). The
            // canonical follow-up — id-in-message logging on coroutine paths
            // per the lessons/mdc-in-suspend.md guidance — is the wider Slice
            // B in UD-254a's body and out of scope for this single-file fix.
            runBlocking(org.krost.unidrive.http.Priority.Foreground) {
                // gkrost/unidrive-cli#213: the coroutine the shutdown hook cancels and waits for. Every pass and its transfers
                // run under it; the IPC accept loop is a child too, and the finally below closes it once the body is left.
                shutdown.attach(coroutineContext.job)
                try {
                    // archive#560 U6 (cutover): a mirror profile runs no hydration runtime and serves no
                    // hydration verbs — its local bytes live in the sync root its reconcile owns, and
                    // there is no cache. A mount profile is served by `daemon run` (the hosting
                    // contract, archive#603), which constructs the hydration layer there.

                    // gkrost/unidrive-cli#442: the daemon's rule, here too: every verb is registered before the socket
                    // binds (a request in between got unknown_verb), and nothing binds until authentication succeeded (a
                    // sync that cannot sign in publishes no socket). The progress the run reports meanwhile reaches no
                    // subscriber, as before a client connected.
                    ipcServer.registerSyncSubscribeVerb()

                    provider.authenticateOrSignIn()
                    ipcServer.start(this)

                    // A profile signed in before ids were kept has no account_id (AccountOwner): once per run, one bounded
                    // identity call with the credentials just authenticated records it. A failure never stops the run. A dry
                    // run leaves the profile folder alone. The job is kept for the exit's bounded drain (gkrost/unidrive-cli#1400).
                    val identityJob = if (!dryRun) AccountOwner.recordInBackground(this, parent.providerConfigDir(), rawProvider) else null

                    // Ensure webhook subscription if configured
                    val rpConfig = profile.rawProvider
                    // UD-303: coroutine-scoped scheduler that fires one renewal per
                    // (lifetime − 24h) window instead of relying on every poll cycle
                    // to re-check the expiry column. Lifecycle ties to this scope —
                    // cancelled automatically when runBlocking unwinds.
                    var renewalScheduler: SubscriptionRenewalScheduler? = null
                    if (watch && rpConfig?.webhook == true) {
                        renewalScheduler =
                            SubscriptionRenewalScheduler(
                                scope = this,
                                store = subscriptionStore,
                                renew = { pn ->
                                    // Scheduler-triggered renewal. Pass the scheduler back in so
                                    // that after the Graph save we re-arm for the next window.
                                    // `isScheduledAndValid` returns false here (the scheduled job
                                    // is in its tail, having already consumed its delay), so we
                                    // fall through to the real renewal path.
                                    ensureSubscription(rawProvider, subscriptionStore, pn, rpConfig, renewalScheduler)
                                },
                            )
                        shutdown.closing(SyncShutdown.Step.RENEWALS, renewalScheduler::cancelAll)
                        ensureSubscription(rawProvider, subscriptionStore, profile.name, rpConfig, renewalScheduler)
                    }

                    if (watch) {
                        println("Starting continuous sync to ${config.syncRoot}")

                        // Coalesced channel for provider-emitted remote-change wake
                        // hints (Internxt notifications WS). The engine debounces
                        // raw frames; on the debounced fire we trySend onto this
                        // channel and the poll-wait below selects between the
                        // local watcher and this channel so a remote mutation
                        // wakes the loop early without waiting out the adaptive
                        // interval. Conflated → at most one pending hint.
                        val remoteWakeChannel = Channel<Unit>(Channel.CONFLATED)
                        // Track the most recent remote-wake hint timestamp so the
                        // poll cadence can collapse to `max_poll_interval` (stale
                        // heartbeat) while a server-pushed change feed is healthy.
                        // The engine already debounces raw frames (5s); we therefore
                        // see at most one hint per debounce window, including the
                        // one socket.io fires on (re)connect. WS-healthy is just
                        // "the last hint is recent enough that aggressive polling
                        // would be a waste." Silence beyond WS_SILENCE_THRESHOLD_MS
                        // falls back to the existing adaptive ladder. The threshold
                        // is comfortably larger than socket.io's reconnect window
                        // so a transient disconnect doesn't flap us back to
                        // aggressive poll.
                        val lastRemoteWakeMs = java.util.concurrent.atomic.AtomicLong(0L)
                        engine.registerRemoteWakeListener(this) {
                            lastRemoteWakeMs.set(System.currentTimeMillis())
                            remoteWakeChannel.trySend(Unit)
                        }

                        var cycleFailures = 0
                        var idleCycles = 3 // start in NORMAL state
                        var lastState = pollStateName(idleCycles)

                        // archive#137 / PR archive#195 P2-2: run the BOOT sync first so engine.syncOnce
                        // creates sync_root (Files.createDirectories) before LocalWatcher
                        // walks it. Without this ordering, watcher.start() throws on a
                        // non-existent sync_root — the engine only creates it inside
                        // doSyncOnce, which previously ran after watcher.start(). The
                        // empty-sync_root guard property from archive#137 is preserved: if the
                        // guard fires here it aborts before both dir-creation and watcher-
                        // start, leaving no empty sync_root behind.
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
                            // gkrost/unidrive-cli#213: once the shutdown hook has cancelled the pass, its end is not a failed
                            // pass to report or retry: the run ends and the hook closes after it. Before that, a cancellation
                            // (a timeout that escaped the pass) is still a failed cycle.
                            if (shutdown.stopRequested) throw e
                            ipcReporter.emitSyncError(e.message ?: "Sync failed")
                            cycleFailures++
                            System.err.println(GuardCliText.watchBootFailureLine(e))
                            // Fall through: watcher still starts so subsequent poll
                            // cycles can recover. sync_root may not exist yet; watcher
                            // start may fail — let the exception propagate naturally.
                        }

                        // sync_root now exists (engine.syncOnce ran createDirectories).
                        // Start the watcher only after the boot sync so it never walks
                        // a directory that doesn't exist yet.
                        watcher!!.start()

                        while (!shutdown.stopRequested) {
                            var hadChanges = false
                            try {
                                // Renew webhook subscription if needed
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
                                // A pass the shutdown hook cancelled (see the boot pass above).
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

                            // Wait for either a local watcher event OR a debounced
                            // remote-wake hint from the provider's push channel —
                            // whichever fires first wakes the next sync pass early.
                            // Falls through on timeout (next adaptive poll tick).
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
                        // Wrap in try/finally so we ALWAYS reach cleanup + System.exit,
                        // even when syncOnce throws. The previous straight-line version
                        // had this bug: any throw between `Scan ended` and System.exit
                        // (deletion safeguards, reconciler invariants, etc.) propagated
                        // out into runBlocking's unwind, which then parked forever in
                        // joinBlocking waiting for the AF_UNIX accept loop to cancel
                        // (Windows: it doesn't). Jstack verified the symptom — main
                        // stuck in joinBlocking with no exit logging, no Error: line,
                        // just silence.
                        //
                        // Print the exception explicitly (printStackTrace to stderr) so
                        // failure modes don't disappear behind picocli's exception
                        // handler that never gets a chance to run.
                        var failure: Throwable? = null
                        try {
                            engine.syncOnce(
                                dryRun = dryRun,
                                forceDelete = forceDelete,
                                reason = org.krost.unidrive.sync.SyncReason.MANUAL,
                                // refresh / apply set these via subclass.
                                skipTransfers = skipTransfers,
                                skipRemoteGather = skipRemoteGather,
                            )
                        } catch (e: Throwable) {
                            failure = e
                        }
                        // gkrost/unidrive-cli#213: a pass the shutdown hook cancelled (Ctrl-C) did not fail; the hook said
                        // "Shutting down..." and the exit code is the signal's.
                        if (failure != null && !(failure is CancellationException && shutdown.stopRequested)) {
                            System.err.println(renderSyncFailure(failure))
                            // Only dump the JVM stack trace for unexpected
                            // failures, and only under -v. An operator-facing guard
                            // (mis-pointed sync_root, tripped safeguard) carries a
                            // complete actionable message — a stack trace there is the
                            // very noise the "never stack traces" rule forbids.
                            if (parent.verbose && !isOperatorFacing(failure)) {
                                failure.printStackTrace(System.err)
                            }
                        }
                        // #578: the run's request summary, after the pass and before the exit code decides the run is over.
                        requestTrace?.let { println(it.render()) }
                        System.out.flush()
                        System.err.flush()
                        drainIdentityJob(identityJob, shutdown.stopRequested)
                        // Closes the IPC server, the provider, the subscription store and state.db, then releases the
                        // profile lock (SyncShutdown).
                        shutdown.release()
                        // System.exit triggers JVM shutdown directly. The one shutdown hook finds the run released and
                        // returns at once → halts within milliseconds. Bypasses the runBlocking unwind that would
                        // otherwise park forever on the AF_UNIX accept loop the OS won't let us cancel.
                        System.exit(exitCodeFor(failure, reporter.lastFailedCount))
                    }
                } finally {
                    // Any way out of the body before the exits above (a provider that refuses to authenticate,
                    // a failed subscription, the watch loop stopping on an authentication error) would leave
                    // runBlocking waiting for its children, and the accept loop is one of them, parked in a
                    // native accept that cancellation cannot interrupt. Closing the server channel ends it. A
                    // throw then reaches the outer handlers and picocli prints it with exit 1; a plain return,
                    // which a catch would not see, now ends the command as well.
                    runCatching { ipcServer.close() }
                }
            }
        } catch (e: AuthenticationException) {
            // Exits the JVM; the shutdown hook finds the run's coroutine ended and closes and releases in order.
            parent.handleAuthError(e, rawProvider)
        } catch (e: CancellationException) {
            // gkrost/unidrive-cli#213: the shutdown hook cancelled the run. It ends here without an error line; run()'s
            // release (or the hook's) closes and releases.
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

        // UD-303: per-cycle fast path — a scheduled renewal is already armed
        // for a subscription that's still comfortably valid.
        if (scheduler?.isScheduledAndValid(profileName) == true) {
            return
        }

        val now = Instant.now()
        val existing = store.get(profileName)
        if (existing != null) {
            val timeToExpiry = ChronoUnit.HOURS.between(now, existing.expiresAt)
            if (timeToExpiry > 24) {
                // Still valid, no action needed — but arm the scheduler so the
                // next per-cycle call hits the fast path above.
                scheduler?.schedule(profileName)
                return
            }
            if (timeToExpiry > 1) {
                // Expires within 24h but still valid — try renewal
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
            // Expired or renewal failed — delete stale record
            store.delete(profileName)
        }

        // Create new subscription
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
         * archive#1048: the pause after the [cycleFailures]-th failed watch cycle in a row: 10 s, doubling, at most 10 min.
         * The exponent is capped before the shift: `10_000 * 2^50` overflows a Long, and the wrapped (negative)
         * value made the loop retry without any delay from the 51st failure on.
         */
        internal fun watchFailureBackoffMs(cycleFailures: Int): Long = minOf(10_000L * (1L shl (cycleFailures - 1).coerceIn(0, 6)), 600_000L)

        internal const val WS_SILENCE_THRESHOLD_MS: Long = 90_000L

        /**
         * archive#530: the process exit code of a one-shot `sync` run. 0 = completed and every action
         * transferred; 1 = the run aborted with an exception; 2 = completed, but per-action
         * failures happened (the "Sync complete: … N failed" run) — a script or a scheduled task
         * must be able to tell a partial failure from success. Before this, every run that
         * reached the summary printed 0.
         */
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
         * Render a sync failure as a clean, operator-facing message instead
         * of a raw stack trace (project rule: CLI errors show formatted help,
         * never stack traces).
         *
         * Operator-facing guards — the empty-sync_root / wrong-directory check,
         * deletion safeguards, reconciler invariants — throw [IllegalStateException]
         * / [IllegalArgumentException] carrying an actionable, fully formed message.
         * For those, the message IS the error; the class name and the JVM stack
         * trace are noise. Render the bare message.
         *
         * Genuinely unexpected throwables (NPE, IOException, …) keep a class-name
         * prefix so they're identifiable in a bug report. Their stack trace is
         * surfaced only when [verbose] is set, matching the rest of the CLI's
         * `-v`-gated diagnostics.
         */
        internal fun renderSyncFailure(failure: Throwable): String {
            val message = GuardCliText.messageOrNull(failure) ?: failure.message?.takeIf { it.isNotBlank() }
            return if (isOperatorFacing(failure) && message != null) {
                "Sync error: $message"
            } else {
                "Sync error: ${failure.javaClass.simpleName}: ${message ?: "(no message)"}"
            }
        }

        /**
         * True for exception types the engine uses to signal an operator-correctable
         * condition (mis-pointed sync_root, tripped safeguard, broken invariant)
         * rather than an internal defect. These carry a complete, actionable message.
         */
        internal fun isOperatorFacing(failure: Throwable): Boolean =
            failure is IllegalStateException || failure is IllegalArgumentException

        internal fun normalizeSyncPath(raw: String?): String? = SyncScope.normalizePath(raw)

        internal fun resolveSyncPaths(
            cli: List<String>,
            configured: List<String>,
        ): List<String> = cli.ifEmpty { configured }
    }
}
