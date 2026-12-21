package org.krost.unidrive.cli

import org.krost.unidrive.AuthRequiredException
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CredentialHealth
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthException
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.ProcessFacts
import org.krost.unidrive.sync.StateDbCorruptException
import org.krost.unidrive.sync.backups
import org.krost.unidrive.sync.isLockHolder
import org.krost.unidrive.sync.lookupProcess
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.cacheAccessGraceMs
import org.krost.unidrive.sync.downloadStallTimeout
import org.krost.unidrive.sync.tombstoneRetentionDays
import org.krost.unidrive.sync.maxConcurrentLargeDownloadsOverride
import org.krost.unidrive.sync.maxConcurrentTransfersOverride
import org.krost.unidrive.sync.maxPendingAttempts
import org.krost.unidrive.sync.verifyIntegritySetting
import org.krost.unidrive.sync.uploadQueueDepth
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import kotlinx.coroutines.runBlocking

@Command(
    name = "daemon",
    description = ["Manage the per-profile daemon (IPC server, hydration, refresh)"],
    mixinStandardHelpOptions = true,
    subcommands = [
        DaemonRunCommand::class,
        DaemonStatusCommand::class,
        DaemonStopCommand::class,
        DaemonLogLevelCommand::class,
        DaemonDiagCommand::class,
    ],
)
class DaemonCommand : Runnable {
    @ParentCommand
    lateinit var parent: Main

    override fun run() {
        println("Usage: unidrive daemon <run|status|stop>")
    }
}

// ── daemon run ───────────────────────────────────────────────────────────────

/**
 * gkrost/unidrive-cli#715: the byte-rate cap a daemon runs with, in KiB/s: the `--max-bandwidth-kib` flag when given, else
 * the config's `[general] max_bandwidth_kbps` (the same unit, KiB/s). Null = no cap: no value, or a value of 0 or below
 * (`--max-bandwidth-kib 0` lifts a cap the config sets, for this account only).
 */
internal fun effectiveBandwidthKib(
    flag: Int?,
    general: Int?,
): Int? = (flag ?: general)?.takeIf { it > 0 }

/**
 * issue#796: the vault's start state, resolved once before the credential health reads it: the
 * passphrase chain (env → systemd credential → unlock helper → console) runs here. A headless run
 * with vault.enc and no answering source starts locked instead of exiting, unless
 * `[general] require_vault` keeps the exit-78 semantics — and a profile that needs no vaulted
 * fields runs normally either way. The config comes back for the rest of the start.
 */
private fun resolveStartVault(
    parent: Main,
    profile: org.krost.unidrive.sync.ProfileInfo,
): Pair<SyncConfig, DaemonVaultStart> {
    val config = parent.loadSyncConfig()
    val vaultStart = parent.resolveDaemonVaultStart(profile, parent.rawGeneral())
    return config to vaultStart
}

/**
 * archive#865: a daemon start never runs an interactive sign-in. When the offline credential
 * check says the profile cannot authenticate without one, refuse here — typed reason on
 * stderr (the start log a front-end reads), non-zero exit — instead of letting the
 * provider camp on its prompt. useVault = true because the start's own provider creation
 * merges vault credentials; a vault-stored S3 key must not read as "missing" here. A locked
 * start (issue#796) reads the check without the vault (it cannot be read yet) and its refusal is
 * not an error: the missing credentials are the ones vault.unlock will bring.
 */
private fun credentialHealthGate(
    parent: Main,
    profile: org.krost.unidrive.sync.ProfileInfo,
    startLocked: Boolean,
) {
    var health = parent.checkCredentialHealth(profile, parent.providerConfigDir(), useVault = !startLocked)
    if (!startLocked) {
        // gkrost/unidrive-cli#1166: a keyring that is not unlocked yet (autostart at login) is a wait, not a refusal.
        if (keyringUnavailable(health)) {
            System.err.println(daemonKeyringWaitLine(profile.name))
            health = awaitKeyring(health, { parent.checkCredentialHealth(profile, parent.providerConfigDir(), useVault = true) })
        }
        daemonStartCredentialRefusal(profile.name, health, parent.providerConfigDir())?.let { refusal ->
            // gkrost/unidrive-cli#861: an expired Internxt session (never a missing one) is signed in again with the vaulted
            // password first; a two-factor account is not, and the refusal says why.
            val expired = CredentialHealthMonitor.toReading(health, 0L).state == CredentialHealthMonitor.State.EXPIRED
            val relogin = if (expired) parent.reloginBeforeStartRefusal(profile) else null
            if (relogin == InternxtVaultRelogin.Outcome.SIGNED_IN) return
            System.err.println(
                if (relogin == InternxtVaultRelogin.Outcome.TOTP_REQUIRED) "$refusal (totp_required: the vaulted password needs a two-factor code)" else refusal,
            )
            // A keyring still locked after the wait exits 75, which the unit restarts (78 is a clean stop, no restart).
            kotlin.system.exitProcess(if (keyringUnavailable(health)) TRANSIENT_REFUSAL_EXIT else parent.MODE_REFUSAL_EXIT)
        }
    }
}

/** Exit code of a start refused for a reason that passes by itself (a locked keyring): EX_TEMPFAIL, restarted by the unit. */
internal const val TRANSIENT_REFUSAL_EXIT: Int = 75

/**
 * The line a daemon start prints when it begins to wait for the user keyring. A spawner that started the daemon reads it
 * in the start log as the daemon's own word that the start is waiting (gkrost/unidrive-cli#1449).
 */
internal fun daemonKeyringWaitLine(profileName: String): String =
    "unidrive daemon: waiting up to ${KEYRING_WAIT_BUDGET_MS / 60_000} min for the user keyring (profile '$profileName')"

/** How long a start waits for the user keyring to unlock before it refuses, and how often it looks again. */
internal const val KEYRING_WAIT_BUDGET_MS: Long = 10 * 60_000L
internal const val KEYRING_WAIT_INTERVAL_MS: Long = 15_000L

/**
 * gkrost/unidrive-cli#1166: the credential check could not reach the store (keyring locked, service not running yet)
 * and may succeed later. A store that answered "no such entry" is not this: nothing will change by waiting.
 */
internal fun keyringUnavailable(health: CredentialHealth): Boolean =
    health is CredentialHealth.Missing && health.retryable

/** Looks again every [intervalMs] while the keyring is unavailable, for at most [budgetMs]; returns the last reading. */
internal fun awaitKeyring(
    first: CredentialHealth,
    recheck: () -> CredentialHealth,
    sleep: (Long) -> Unit = Thread::sleep,
    now: () -> Long = System::currentTimeMillis,
    budgetMs: Long = KEYRING_WAIT_BUDGET_MS,
    intervalMs: Long = KEYRING_WAIT_INTERVAL_MS,
): CredentialHealth {
    val deadline = now() + budgetMs
    var health = first
    while (keyringUnavailable(health) && now() < deadline) {
        sleep(intervalMs)
        health = recheck()
    }
    return health
}

@Command(name = "run", description = ["Run the daemon in the foreground until SIGTERM"], mixinStandardHelpOptions = true)
class DaemonRunCommand : Runnable {
    @ParentCommand
    lateinit var daemonCmd: DaemonCommand

    @Parameters(
        index = "0",
        arity = "0..1",
        paramLabel = "<profile>",
        description = ["Profile name (alternative to the global -p option)"],
    )
    var profilePositional: String? = null

    @Option(
        names = ["--poll-interval"],
        paramLabel = "<duration>",
        description = [
            "How often to poll the cloud for changes made elsewhere (e.g. 60s, 5m; a bare number is seconds). " +
                "The first poll runs at start; after a provider failure the interval backs off (up to 10 min). " +
                "0 = off. Default: the profile's daemon_poll_seconds (60).",
        ],
    )
    var pollInterval: String? = null

    // archive#578: the part parallelism of multipart uploads, overriding the profile's
    // upload_concurrency key the same way --poll-interval overrides daemon_poll_seconds.
    @Option(
        names = ["--upload-concurrency"],
        paramLabel = "<n>",
        description = [
            "How many parts of a large upload go over the wire at once (1 = the old single stream). " +
                "Wins over the profile's upload_concurrency key; ignored by providers that do not upload in parts. " +
                "Default: the profile's upload_concurrency (4).",
        ],
    )
    var uploadConcurrency: Int? = null

    // gkrost/unidrive-cli#715: the byte-rate cap of this account's mount transfers, overriding the config's
    // [general] max_bandwidth_kbps for this daemon only, the way --upload-concurrency overrides upload_concurrency.
    @Option(
        names = ["--max-bandwidth-kib"],
        paramLabel = "<KiB/s>",
        description = [
            "Cap the combined rate of this daemon's transfers (hydration downloads and uploads, one shared budget) " +
                "at <KiB/s> kibibytes per second; 0 = no cap. Wins over [general] max_bandwidth_kbps. " +
                "Default: max_bandwidth_kbps, else no cap.",
        ],
    )
    var maxBandwidthKib: Int? = null

    @picocli.CommandLine.Spec
    lateinit var spec: picocli.CommandLine.Model.CommandSpec

    override fun run() {
        val parent = daemonCmd.parent
        applyPositionalProfile(parent, profilePositional)
        val profile = parent.resolveCurrentProfile().also { parent.refuseIfXtraEncryptionDropped(it); LogOwnership.claim(it.name) }
        // archive#603 (U4): the hosting contract. The daemon serves both modes, but a profile without a mode is
        // refused before any provider write, token rotation or mutable startup recovery.
        val mode = parent.requireAnyProfileMode(profile, "daemon run")
        protectConfigAtStart(parent)
        val (config, vaultStart) = resolveStartVault(parent, profile)
        val startLocked = vaultStart is DaemonVaultStart.Locked
        credentialHealthGate(parent, profile, startLocked)
        // Owner-only permissions, also for what an earlier version created: the credentials and the
        // profile folder, the IPC folder (defaultSocketPath), then the hydration cache and the logs.
        StoragePermissions.restrictProfile(parent.providerConfigDir())
        val lockFile = parent.providerConfigDir().resolve(".lock")
        val dbPath = parent.providerConfigDir().resolve("state.db")
        val socketPath = IpcServer.defaultSocketPath(profile.name)
        StoragePermissions.restrictCacheAndLogs(
            SyncEngine.hydrationCacheRoot(SyncEngine.defaultHydrationCacheRoot(), profile.name),
            StoragePermissions.defaultLogDir(),
        )
        val pollIntervalMs = EnumeratePoller.effectiveIntervalMs(pollInterval, config.daemonPollSeconds(profile.name))
        val backups = config.backups(profile.name)

        // archive#578: refuse an out-of-range override here, before a daemon starts with it.
        uploadConcurrency?.let { n ->
            if (n !in 1..org.krost.unidrive.internxt.InternxtConfig.MAX_UPLOAD_CONCURRENCY) {
                throw picocli.CommandLine.ParameterException(
                    spec.commandLine(),
                    "--upload-concurrency must be in 1..${org.krost.unidrive.internxt.InternxtConfig.MAX_UPLOAD_CONCURRENCY} (got $n)",
                )
            }
        }

        maxBandwidthKib?.takeIf { it < 0 }?.let { throw picocli.CommandLine.ParameterException(spec.commandLine(), "--max-bandwidth-kib must be 0 or more (got $it)") }
        val runRecord = DaemonRunRecord(parent.providerConfigDir().resolve(DaemonRunRecord.FILE_NAME))
        val runtime = DaemonRuntime(
            profileName = profile.name,
            lockFile = lockFile,
            dbPath = dbPath,
            configDir = parent.configBaseDir(), // #1161: the log-path key lives in the base config folder, the one-shot commands' folder
            verifyIntegrity = config.verifyIntegritySetting(profile.name),
            syncRoot = config.syncRoot,
            socketPath = socketPath,
            providerFactory = { parent.createProvider() },
            syncPaths = config.syncPaths,
            excludePatterns = config.effectiveExcludePatterns(profile.name),
            ignoreSettings = config.ignoreSettings(profile.name),
            trashFolderName = config.trashFolderName(profile.name),
            backupsFolderName = backups.folderName,
            showBackups = backups.show,
            backupsRootAlways = backups.rootAlways,
            views = ConfiguredViews.of(config, profile.name),
            pollIntervalMs = pollIntervalMs,
            // archive#891: the health line, one INFO line per minute in unidrive.log.
            healthIntervalMs = 60_000,
            hydrationCacheMaxBytes = config.hydrationCacheMaxBytes(profile.name),
            // issue#72: the profile's transfer budget, upload queue depth and cache access grace.
            maxConcurrentTransfersOverride = config.maxConcurrentTransfersOverride(profile.name),
            maxConcurrentLargeDownloadsOverride = config.maxConcurrentLargeDownloadsOverride(profile.name),
            uploadQueueDepth = config.uploadQueueDepth(profile.name), downloadStallTimeout = config.downloadStallTimeout(profile.name), // #508
            cacheAccessGraceMs = config.cacheAccessGraceMs(profile.name), tombstoneRetentionDays = config.tombstoneRetentionDays(profile.name),
            deleteGuards = deleteGuardsFor(config, profile.name),
            profileMode = mode,
            maxPendingAttempts = config.maxPendingAttempts(profile.name),
            // archive#655: the quota snapshot's TTL (profile config quota_refresh_minutes, default 15
            // min, 0 = off) and whether the provider reports an ACCOUNT quota at all (localfs
            // probes machine storage — daemon.status carries no quota field for it).
            quotaRefreshMs = config.quotaRefreshMs(),
            providerHasQuota = org.krost.unidrive.ProviderRegistry.getMetadata(profile.type)?.hasQuota ?: true,
            // archive#586: credential_health in daemon.status. The offline check reads token files only; the vault is left
            // out (it may prompt for a passphrase, and a daemon has no one to answer).
            credentialHealthCheck = { parent.checkCredentialHealth(profile, lockFile.parent, useVault = false) },
            afterProfileLockAcquired = {
                SyncEngine.migrateLegacyHydrationCacheRoot(SyncEngine.defaultHydrationCacheRoot(), profile.name)
                runRecord.begin() // #37: with the profile lock held, so a refused second start leaves the record alone
            },
            // archive#578: the --upload-concurrency flag's override of the profile's upload_concurrency key;
            // null leaves the key in force. Applied to the provider right after construction.
            uploadConcurrencyOverride = uploadConcurrency,
            maxBandwidthKib = effectiveBandwidthKib(maxBandwidthKib, config.maxBandwidthKbps),
            // issue#796: the vault seam — the verbs and the `vault-unlock:v1` capability exist when
            // vault.enc exists; the gate starts locked exactly on a locked start.
        ).apply { scopeConfig = { scope -> ScopeConfig.writeScope(parent.configBaseDir().resolve("config.toml"), profile.name, scope) }; presence = presenceSettings(parent, profile) } // #860: sync_path, as `scope set`; #798, #1553: require_presence
        parent.wireDaemonVault(runtime, profile, vaultStart) // #861: an Internxt profile's sign-in in the vault
        // archive#813: the profile the sign-in verbs sign in (its non-secret config, as `auth begin/complete/login` resolve it).
        // A config that cannot be read for it leaves them answering sign_in_unavailable; the daemon runs either way.
        runtime.signInTarget =
            runCatching { resolveProfileTarget(parent, profile.name) }
                .getOrNull()
                ?.let { ProfileTarget(it.name, it.type, parent.providerConfigDir(), it.properties) }
        // The startup banner reports the mode and the capabilities (archive#603 U4), so an operator — and a
        // client reading the log — can see what this daemon serves without asking it over IPC.
        println(
            "unidrive daemon ${BuildInfo.versionString()} — profile '${profile.name}' " +
                "(${mode.wireName}) — capabilities: ${mode.capabilities.joinToString(" ")}",
        )

        // Install SIGTERM handler that signals graceful shutdown. It must wait for the main
        // thread's cleanup: the JVM halts once all hooks return.
        Runtime.getRuntime().addShutdownHook(Thread { runRecord.onShutdownSignal { runtime.shutdownAndWait() } })
        // issue#37: the run record's last seen, at the health line's cadence; a touch after a stop was seen is a no-op.
        runRecord.touchEvery(DaemonRunRecord.TOUCH_INTERVAL_MS)
        // issue#37: the stop line names the client that asked (the pre-provider handler records it on the runtime).
        runRecord.requestedBy = { runtime.shutdownRequester }
        runDaemonOrExit(runRecord, runtime, parent)
    }
}

/**
 * Runs the daemon's serve loop and maps the failures that end a start to their exit codes: an IPC startup refusal
 * (the reason is already on stderr and in the log, as one line), a corrupt state.db (one line, no stack trace, a code
 * of its own rather than 1, which Restart=on-failure would retry at a fixed interval), and refused credentials
 * (exit 78, the config-shaped refusal the shipped units treat as a clean stop). Split out of [DaemonRunCommand.run]
 * for the size ratchet; behaviour is exactly the inline catch chain it was.
 */
private fun runDaemonOrExit(
    runRecord: DaemonRunRecord,
    runtime: DaemonRuntime,
    parent: Main,
) {
    try {
        runRecord.around { runBlocking { runtime.start() } }
    } catch (_: IpcAuth.StartupRefused) {
        kotlin.system.exitProcess(IpcAuth.STARTUP_REFUSED_EXIT_CODE)
    } catch (e: StateDbCorruptException) {
        // The file is not touched: moving it aside is the operator's call.
        System.err.println("Error: unidrive daemon: ${e.message}")
        kotlin.system.exitProcess(StateDbCorruptException.EXIT_CODE)
    } catch (_: AuthenticationException) {
        kotlin.system.exitProcess(parent.MODE_REFUSAL_EXIT)
    }
}

// ── daemon status ────────────────────────────────────────────────────────────

/**
 * Read-only status for the running daemon.
 *
 * Two-stage output per spec unidrive-daemon-design.md §3.3:
 *   1. `.lock.pid` (file-derived): PID + mode — printed when the pid is alive.
 *      A dead pid (daemon kill -9'd) is reported as a stale lock instead.
 *   2. `daemon.status` RPC reply (uptime_ms, clients_connected,
 *      refresh_in_flight, refresh_job_id) — printed when the socket is
 *      reachable.
 *
 * If the daemon is alive but the socket is gone (mid-shutdown), prints the
 * file-derived line and a "socket unreachable" note.
 * Honors the chicken-and-egg constraint: never need the daemon to be up
 * just to know whether it's up.
 */

/**
 * issue#786: the config folder and config.toml stop inheriting other principals' access, and any
 * plaintext secret fields migrate to at-rest protection, before a provider reads the config.
 */
private fun protectConfigAtStart(parent: Main) {
    StoragePermissions.restrictConfig(parent.configBaseDir())
    ConfigSecretMigration.migrateAtStart(parent.configBaseDir().resolve("config.toml"))
}

@Command(name = "status", description = ["Show daemon status for the current profile"], mixinStandardHelpOptions = true)
class DaemonStatusCommand : Runnable {
    @ParentCommand
    lateinit var daemonCmd: DaemonCommand

    @Parameters(
        index = "0",
        arity = "0..1",
        paramLabel = "<profile>",
        description = ["Profile name (alternative to the global -p option)"],
    )
    var profilePositional: String? = null

    override fun run() {
        val parent = daemonCmd.parent
        applyPositionalProfile(parent, profilePositional)
        val profile = parent.resolveCurrentProfile()
        val lockFile = parent.providerConfigDir().resolve(".lock")
        val pidFile = lockFile.resolveSibling("${lockFile.fileName}.pid")

        val pid = when (val check = checkDaemonLock(profile.name, pidFile)) {
            is DaemonLockCheck.NotRunning -> {
                System.err.println(check.message)
                System.exit(1)
                return
            }
            is DaemonLockCheck.Refused -> {
                System.err.println(check.message)
                System.exit(1)
                return
            }
            is DaemonLockCheck.Running -> check.pid
        }
        println("pid $pid, mode daemon")

        // RPC enrichment per spec §4.3 — file-derived data above,
        // RPC-derived below. The chicken-and-egg case is honored: a
        // missing socket file means we can't reach the daemon, but
        // we've already printed the file-derived line.
        val socketPath = org.krost.unidrive.sync.IpcServer.defaultSocketPath(profile.name)
        if (!java.nio.file.Files.exists(socketPath)) {
            System.err.println(daemonSocketGoneMessage(pid, socketPath))
            return
        }
        try {
            // daemon.status is a read verb: a read-scope connection (docs/dev/specs/ipc-authentication.md).
            val endpoint = IpcEndpoint(socketPath, parent.providerConfigDir(), profile.name)
            val reply = requestDaemonStatus(endpoint)
            if (reply != null) println(reply) else System.err.println("daemon closed the connection without a status reply")
        } catch (e: IpcAuthException) {
            System.err.println("daemon IPC authentication failed: ${e.message}")
        } catch (e: IpcTimeoutException) {
            System.err.println("${e.message}; it may be busy or stuck")
        } catch (e: java.io.IOException) {
            System.err.println("daemon socket unreachable: ${e.message}")
        }
    }
}

/**
 * One `daemon.status` round trip over a read-scope connection: the reply line, or null when the daemon answers no line.
 * The reply carries the enumeration object and the account quota, so it can run to many KiB. A daemon that does not
 * answer within [timeoutMs] is an [IpcTimeoutException]; a request that could not be written is an [java.io.IOException]. Throws [IpcAuthException] and [java.io.IOException].
 */
internal fun requestDaemonStatus(
    endpoint: IpcEndpoint,
    timeoutMs: Long = DAEMON_STATUS_TIMEOUT_MS,
): String? =
    // daemon.status is a read verb: a read-scope connection (docs/dev/specs/ipc-authentication.md).
    when (val reply = ipcRequest(endpoint, IpcAuth.Scope.READ, """{"verb":"daemon.status"}""", timeoutMs)) {
        is IpcReply.Line -> reply.text
        IpcReply.Closed -> null
        IpcReply.TimedOut -> throw IpcTimeoutException(timeoutMs)
        // The request never left this process, so the daemon is not shown to be stuck: say the write failed.
        IpcReply.NotWritten -> throw java.io.IOException("the daemon.status request could not be written to the daemon socket")
    }

internal const val DAEMON_STATUS_TIMEOUT_MS = 10_000L

/**
 * One `quota.refresh` round trip over a read-scope connection (#1319): the reply line —
 * `{"ok":true,"quota":{…},"from_cache":true|false}` — or null when the daemon answers no line. The verb may fetch
 * from the provider first (its 30 s floor permitting), so unlike [requestDaemonStatus] its default timeout leaves a
 * fetch's worth of room. Throws [IpcAuthException] and [java.io.IOException] like [requestDaemonStatus] does.
 */
internal fun requestQuotaRefresh(
    endpoint: IpcEndpoint,
    timeoutMs: Long = QUOTA_REFRESH_TIMEOUT_MS,
): String? =
    // quota.refresh is a read verb: a read-scope connection (docs/dev/specs/ipc-authentication.md).
    when (val reply = ipcRequest(endpoint, IpcAuth.Scope.READ, """{"verb":"quota.refresh"}""", timeoutMs)) {
        is IpcReply.Line -> reply.text
        IpcReply.Closed -> null
        IpcReply.TimedOut -> throw IpcTimeoutException(timeoutMs)
        // The request never left this process, so the daemon is not shown to be stuck: say the write failed.
        IpcReply.NotWritten -> throw java.io.IOException("the quota.refresh request could not be written to the daemon socket")
    }

internal const val QUOTA_REFRESH_TIMEOUT_MS = 30_000L

// ── daemon stop ──────────────────────────────────────────────────────────────

@Command(name = "stop", description = ["Ask the running daemon to shut down over IPC (falling back to terminating it) and wait for it to exit"], mixinStandardHelpOptions = true)
class DaemonStopCommand : Runnable {
    @ParentCommand
    lateinit var daemonCmd: DaemonCommand

    @Parameters(
        index = "0",
        arity = "0..1",
        paramLabel = "<profile>",
        description = ["Profile name (alternative to the global -p option)"],
    )
    var profilePositional: String? = null

    @Option(
        names = ["--force"],
        description = [
            "Stop the daemon even when a FUSE mount it serves is still live. " +
                "Without this flag, daemon stop refuses so the mount is not orphaned.",
        ],
    )
    var force: Boolean = false

    companion object {
        // gkrost/unidrive-cli#72: the daemon's whole graceful stop (10 s upload drain + 10 s cleanup) + 2 s buffer.
        const val STOP_DEADLINE_MS: Long = DaemonRuntime.SHUTDOWN_DEADLINE_MS + 2_000
        const val FORCED_STOP_DEADLINE_MS: Long = 5_000  // wait after destroy() before giving up
    }

    // archive#419: a daemon that was hard-killed never runs its shutdown code (`Process.destroy()` is
    // TerminateProcess on Windows, which skips JVM shutdown hooks), so its socket file and
    // .meta sibling outlive it. Remove them once the process is gone; a socket that still
    // answers a connect belongs to a live daemon and is left alone. Best-effort.
    private fun removeLeftoverSocket(profileName: String) {
        runCatching { IpcServer.removeStaleSocketFiles(IpcServer.defaultSocketPath(profileName)) }
    }

    override fun run() {
        val parent = daemonCmd.parent
        applyPositionalProfile(parent, profilePositional)
        val profile = parent.resolveCurrentProfile()
        val lockFile = parent.providerConfigDir().resolve(".lock")
        val pidFile = lockFile.resolveSibling("${lockFile.fileName}.pid")

        val contents = when (val result = readLockPid(pidFile)) {
            is LockPidReadResult.Absent -> {
                println("no daemon running for profile '${profile.name}'")
                return  // idempotent stop; exit 0
            }
            is LockPidReadResult.Malformed -> {
                System.err.println("malformed lock-pid file at $pidFile: '${result.raw}'")
                System.exit(1)
                return
            }
            is LockPidReadResult.Present -> result.contents
        }
        val pid = contents.pid
        val modeToken = contents.modeToken
        if (modeToken != "daemon") {
            System.err.println(daemonModeMismatchMessage(profile.name, modeToken, pid))
            System.exit(1)
            return
        }

        // Resolve the daemon process first. A dead daemon (kill -9'd or crashed)
        // leaves a stale .lock.pid; stopping is then a no-op cleanup that must
        // succeed so the profile isn't stuck. This precedes the live-mount guard
        // below because that guard is only meaningful for a LIVE daemon — a dead
        // daemon's IPC server is already gone, so its mount is already orphaned
        // and refusing to clean up the stale lock helps nobody.
        val handle = if (isLockHolder(pid, pidFile)) ProcessHandle.of(pid).orElse(null) else null
        if (handle == null || !handle.isAlive) {
            // Also the recycled-pid case: a live process that is not the lock's writer is never signalled.
            println("daemon for profile '${profile.name}' (PID $pid) is not running (stale .lock.pid); cleaning up")
            runCatching { deleteLockPidIfUnchanged(pidFile, contents) }
            removeLeftoverSocket(profile.name)
            return
        }

        // Refuse (without --force) when a FUSE mount served by this (live) daemon
        // is still live. Stopping the daemon tears down its IPC server; the
        // co-daemon then loses its backend and the mount serves broken state
        // (reads return EIO/ENOENT) with no other warning. The link between a
        // mount and this daemon is the IPC socket the co-daemon connected to.
        if (!force) {
            val socketPath = IpcServer.defaultSocketPath(profile.name)
            if (StaleMountDetector.hasLiveMountForSocket(socketPath.toString())) {
                System.err.println(
                    "refusing to stop daemon for profile '${profile.name}': a FUSE mount it " +
                        "serves is still live. Stopping now would orphan the mount " +
                        "(reads then fail with EIO/ENOENT). Unmount it first " +
                        "(`fusermount -u <mountpoint>`), or re-run with --force to stop anyway.",
                )
                System.exit(1)
                return
            }
        }

        // Ask the daemon to stop over IPC first (signal-free, runs the clean shutdown path on every
        // OS); Process.destroy() is only the fallback. On Windows destroy() is TerminateProcess,
        // which skips the shutdown hooks and leaves a stale socket and lock.
        val socketPath = IpcServer.defaultSocketPath(profile.name)
        val endpoint = IpcEndpoint(socketPath, parent.providerConfigDir(), profile.name)
        var reply: ShutdownReply = ShutdownReply.Unavailable
        val outcome = stopDaemonProcess(
            requestShutdown = { requestDaemonShutdownReply(endpoint).also { reply = it } == ShutdownReply.Accepted },
            awaitExit = { timeoutMs -> awaitProcessExit(handle, timeoutMs) },
            destroy = { handle.destroy() },
            gracefulDeadlineMs = STOP_DEADLINE_MS,
            forcedDeadlineMs = FORCED_STOP_DEADLINE_MS,
            refused = { !force && reply.isPresenceRefusal() },
        )
        when (outcome) {
            DaemonStopOutcome.REFUSED -> {
                val why = (reply as? ShutdownReply.NoProof)?.error?.message
                    ?: "it requires a presence proof for daemon.shutdown ([general] require_presence = \"admin\")"
                System.err.println(
                    "refusing to stop daemon for profile '${profile.name}': $why. " +
                        "Re-run with --force to terminate it without its shutdown hooks.",
                )
                System.exit(1)
            }
            DaemonStopOutcome.GRACEFUL -> {
                removeLeftoverSocket(profile.name)
                println("daemon for profile '${profile.name}' stopped")
            }
            DaemonStopOutcome.FORCED -> {
                removeLeftoverSocket(profile.name)
                println(
                    "daemon for profile '${profile.name}' did not stop gracefully; terminated it " +
                        "(its shutdown hooks may not have run)",
                )
            }
            DaemonStopOutcome.FAILED -> {
                System.err.println(
                    "daemon for profile '${profile.name}' did not exit within " +
                        "${STOP_DEADLINE_MS + FORCED_STOP_DEADLINE_MS}ms; " +
                        "send SIGKILL manually if needed (`kill -9 $pid`).",
                )
                System.exit(1)
            }
        }
    }
}

// ── daemon stop: graceful-first stop ─────────────────────────────────────────

internal enum class DaemonStopOutcome {
    /** The daemon accepted daemon.shutdown and exited on its own. */
    GRACEFUL,

    /** The daemon had to be destroyed (socket unreachable, or it did not exit in time). */
    FORCED,

    /** The daemon is still running after destroy. */
    FAILED,

    /** The daemon refused `daemon.shutdown` for want of a presence proof; nothing was destroyed. */
    REFUSED,
}

/**
 * Stop a daemon: ask it to exit over IPC ([requestShutdown] returns true once the daemon acked
 * daemon.shutdown) and wait [gracefulDeadlineMs] for the process to go; only when the verb is not
 * accepted or the process outlives the deadline is it [destroy]ed and waited on for
 * [forcedDeadlineMs]. [awaitExit] returns true when the process has exited.
 */
internal fun stopDaemonProcess(
    requestShutdown: () -> Boolean,
    awaitExit: (timeoutMs: Long) -> Boolean,
    destroy: () -> Unit,
    gracefulDeadlineMs: Long,
    forcedDeadlineMs: Long,
    refused: () -> Boolean = { false },
): DaemonStopOutcome {
    if (requestShutdown() && awaitExit(gracefulDeadlineMs)) return DaemonStopOutcome.GRACEFUL
    // A refusal for want of a presence proof is not a reason to terminate (destroy() skips the shutdown hooks).
    if (refused()) return DaemonStopOutcome.REFUSED
    destroy()
    return if (awaitExit(forcedDeadlineMs)) DaemonStopOutcome.FORCED else DaemonStopOutcome.FAILED
}

// gkrost/unidrive-cli#455: the one wait for an engine process to exit, shared by `daemon stop` and the deploy stopper. Waits on
// [exit] (the handle's own onExit; a test passes one that never completes) for at most [timeoutMs] and answers whether the
// process is gone. No polling: the wait ends the moment the process does.
internal fun awaitProcessExit(
    handle: ProcessHandle,
    timeoutMs: Long,
    exit: java.util.concurrent.CompletableFuture<ProcessHandle> = handle.onExit(),
): Boolean =
    try {
        exit.get(timeoutMs.coerceAtLeast(0), java.util.concurrent.TimeUnit.MILLISECONDS)
        !handle.isAlive
    } catch (_: java.util.concurrent.TimeoutException) {
        !handle.isAlive
    }

/**
 * Send `daemon.shutdown` to the daemon listening on [endpoint] and wait for its ack. Returns true
 * when the daemon has accepted the request: it replied ok, or it dropped the connection after the
 * request was written (a daemon already closing its sockets can reset the connection before the
 * ack is read, notably on Windows; the caller still verifies the process exits and falls back to
 * destroy()). Returns false when the socket is absent or unreachable, the IPC handshake fails (an
 * admin verb needs a full-scope connection), the request could not be written, or the reply is
 * negative or missing. Never throws.
 */
internal fun requestDaemonShutdown(endpoint: IpcEndpoint, timeoutMs: Long = 3_000): Boolean =
    requestDaemonShutdownReply(endpoint, timeoutMs) == ShutdownReply.Accepted

/** The daemon's answer to `daemon.shutdown`: accepted, refused with its error token, or no answer (see [requestDaemonShutdown]). */
internal sealed interface ShutdownReply {
    data object Accepted : ShutdownReply

    data class Refused(val token: String) : ShutdownReply

    data object Unavailable : ShutdownReply

    /** Not sent: the CLI could not get the presence proof the verb needs (gkrost/unidrive-cli#1013). */
    data class NoProof(val error: LifecycleError) : ShutdownReply

    /** A refusal for want of a presence proof (`require_presence`), as opposed to any other failure. */
    fun isPresenceRefusal(): Boolean = this is NoProof || (this is Refused && token.startsWith("presence_"))
}

private fun shutdownReplyOf(body: kotlinx.serialization.json.JsonObject?): ShutdownReply {
    if (body?.isOkReply() == true) return ShutdownReply.Accepted
    val token = (body?.get("error") as? kotlinx.serialization.json.JsonPrimitive)?.takeIf { it.isString }?.content
    return if (token == null) ShutdownReply.Unavailable else ShutdownReply.Refused(token)
}

internal fun requestDaemonShutdownReply(endpoint: IpcEndpoint, timeoutMs: Long = 3_000): ShutdownReply {
    if (!Files.exists(endpoint.socketPath)) return ShutdownReply.Unavailable
    return try {
        when (val reply = ipcRequest(endpoint, IpcAuth.Scope.FULL, """{"verb":"daemon.shutdown"}""", timeoutMs)) {
            is IpcReply.Line -> shutdownReplyOf(reply.text.asJsonObjectOrNull())
            IpcReply.Closed -> ShutdownReply.Accepted
            IpcReply.TimedOut, IpcReply.NotWritten -> ShutdownReply.Unavailable
        }
    } catch (_: java.io.IOException) {
        ShutdownReply.Unavailable
    } catch (e: LifecycleError) {
        ShutdownReply.NoProof(e)
    }
}

// ── .lock.pid parsing helper ────────────────────────────────────────────────

/**
 * Parsed contents of a `.lock.pid` sidecar file.
 *
 * Per spec mount-sync-mode-mutex-design.md §3.1, the wire format is
 * `<pid> <mode>\n`. This data class exposes the two fields; consumers
 * that need to interpret the mode (e.g. distinguish `daemon` from `sync`)
 * use [LockPidContents.modeToken] directly.
 *
 * @property pid the holder's process ID.
 * @property modeToken the wire-format mode token (e.g. "daemon", "sync"),
 *   or null when the sidecar carries no mode field (legacy pid-only format).
 */
internal data class LockPidContents(val pid: Long, val modeToken: String?)

/**
 * Result of trying to read a `.lock.pid` file.
 */
internal sealed class LockPidReadResult {
    object Absent : LockPidReadResult()
    data class Malformed(val raw: String) : LockPidReadResult()
    data class Present(val contents: LockPidContents) : LockPidReadResult()
}

/**
 * Read the `.lock.pid` sidecar at [pidFile]. Returns one of three states:
 *   - [LockPidReadResult.Absent] — file doesn't exist
 *   - [LockPidReadResult.Malformed] — file exists but pid field is unparseable
 *   - [LockPidReadResult.Present] — file parsed cleanly
 *
 * Used by both DaemonStatusCommand and DaemonStopCommand to avoid
 * duplicating the parse logic. If a third consumer arrives (e.g. doctor
 * health check), extract this further.
 */
internal fun readLockPid(pidFile: java.nio.file.Path): LockPidReadResult {
    // No exists() pre-check: the daemon can remove the file between the check and the read (gkrost/unidrive-cli#455).
    val raw =
        try {
            java.nio.file.Files.readString(pidFile).trim()
        } catch (_: java.nio.file.NoSuchFileException) {
            return LockPidReadResult.Absent
        }
    val parts = raw.split(Regex("\\s+"), limit = 2)
    val pid = parts.getOrNull(0)?.toLongOrNull() ?: return LockPidReadResult.Malformed(raw)
    val modeToken = parts.getOrNull(1)
    return LockPidReadResult.Present(LockPidContents(pid, modeToken))
}

/**
 * gkrost/unidrive-cli#926 S5: deletes the stale [pidFile] only while it still holds [read]. A daemon that started after
 * it was read stamped its own pid there, and keeps it.
 */
internal fun deleteLockPidIfUnchanged(
    pidFile: java.nio.file.Path,
    read: LockPidContents,
): Boolean {
    val now = readLockPid(pidFile)
    if (now !is LockPidReadResult.Present || now.contents != read) return false
    return java.nio.file.Files.deleteIfExists(pidFile)
}

/** True when [pid] is a running process that can be the writer of [pidFile]. Shared by `daemon status`, `doctor` and `migrate`. */
internal fun isLockHolderAlive(
    pid: Long,
    pidFile: java.nio.file.Path,
    lookup: (Long) -> ProcessFacts? = ::lookupProcess,
): Boolean = isLockHolder(pid, pidFile, lookup)

/** What `daemon status` learns from the `.lock.pid` sidecar, before it asks the daemon anything. */
internal sealed class DaemonLockCheck {
    /** No live daemon holds the profile; [message] goes to stderr. */
    data class NotRunning(val message: String) : DaemonLockCheck()

    /** The sidecar is unusable or held by something that is not a daemon; [message] goes to stderr. */
    data class Refused(val message: String) : DaemonLockCheck()

    /** A live daemon (mode `daemon`) holds the profile. */
    data class Running(val pid: Long) : DaemonLockCheck()
}

internal fun checkDaemonLock(
    profileName: String,
    pidFile: java.nio.file.Path,
    lookup: (Long) -> ProcessFacts? = ::lookupProcess,
    isAlive: (Long) -> Boolean = { isLockHolderAlive(it, pidFile, lookup) },
): DaemonLockCheck =
    when (val result = readLockPid(pidFile)) {
        is LockPidReadResult.Absent -> DaemonLockCheck.NotRunning("no daemon running for profile '$profileName'")
        is LockPidReadResult.Malformed ->
            DaemonLockCheck.Refused("malformed lock-pid file at $pidFile: '${result.raw}'")
        is LockPidReadResult.Present -> {
            val pid = result.contents.pid
            val modeToken = result.contents.modeToken
            // A killed holder never runs its cleanup, so its sidecar outlives it. Judge liveness
            // before the mode: a dead holder of any mode is a stale lock, not a daemon.
            if (!isAlive(pid)) {
                DaemonLockCheck.NotRunning("no daemon running for profile '$profileName' (stale lock from pid $pid)")
            } else if (modeToken != "daemon") {
                DaemonLockCheck.Refused(daemonModeMismatchMessage(profileName, modeToken, pid))
            } else {
                DaemonLockCheck.Running(pid)
            }
        }
    }

/**
 * gkrost/unidrive-cli#794: what `daemon status` says when the daemon (pid [pid]) runs but its socket file is not there.
 * Not necessarily a shutdown: a cleanup of the temp folder leaves a healthy daemon unreachable, and the daemon binds the
 * file again within a few seconds (IpcServer.watchSocketFile), so the first advice is to ask again, the second to restart.
 */
internal fun daemonSocketGoneMessage(
    pid: Long,
    socketPath: java.nio.file.Path,
): String =
    "the daemon (pid $pid) is running but its IPC socket $socketPath is gone: it is shutting down, or something deleted the " +
        "file (a cleanup of its folder). A running daemon binds it again within " +
        "${IpcServer.SOCKET_WATCH_INTERVAL_MS / 1000} s: ask again; if it stays gone, restart the daemon " +
        "(`daemon stop`, then start it; a stop does not need the socket)."

/**
 * Operator-facing message for the case where a `.lock.pid` holder's mode is
 * not `daemon`. Shared by `daemon status` and `daemon stop` so both commands
 * refuse a non-daemon lock holder with identical, symmetric wording. The
 * legacy pid-only sidecar (no mode field) renders as `legacy (pre-mode-mutex)` — it
 * predates the mode-mutex and is treated as a non-daemon holder (typically a legacy
 * `unidrive sync` watcher).
 */
internal fun daemonModeMismatchMessage(profileName: String, modeToken: String?, pid: Long): String {
    val rendered = modeToken ?: "legacy (pre-mode-mutex)"
    return "lock for profile '$profileName' is held by mode '$rendered', not 'daemon'. " +
        "Use the appropriate stop mechanism (e.g. `kill $pid` for sync)."
}

/**
 * Apply a positional `<profile>` argument to [parent] before
 * [Main.resolveCurrentProfile] runs. Mirrors `MountCommand.profileNameOverride`
 * (sets `parent.provider` + invalidates the memoised profile cache). Lets
 * `unidrive daemon run <profile>` / `unidrive sync <profile>` /
 * `unidrive refresh <profile>` work alongside the global `-p <profile>` form,
 * matching `unidrive mount`'s precedent. No-op when [positional] is null.
 */
internal fun applyPositionalProfile(parent: Main, positional: String?) {
    if (positional != null) {
        parent.provider = positional
        parent.invalidateProfileCaches()
    }
}

/**
 * archive#865: the one-line start refusal when the profile's offline credential health says the daemon
 * cannot authenticate without an interactive sign-in; null = the start may proceed. "Expired" is
 * decided by the same remainingMs-exact mapping daemon.status's credential_health uses
 * ([CredentialHealthMonitor.toReading]), so a start and a running daemon mean the same thing by
 * "expired" — a credential still inside its validity (EXPIRING) never refuses a start.
 *
 * The line names the profile, carries the stable [AuthRequiredException.REASON] token for a
 * front-end to match in the start log, and ends with the sign-in-again remedy.
 */
internal fun daemonStartCredentialRefusal(
    profileName: String,
    health: CredentialHealth,
    profileDir: java.nio.file.Path? = null,
): String? {
    val needsSignIn =
        when (CredentialHealthMonitor.toReading(health, checkedAtMs = 0L).state) {
            CredentialHealthMonitor.State.OK, CredentialHealthMonitor.State.EXPIRING -> false
            CredentialHealthMonitor.State.EXPIRED,
            CredentialHealthMonitor.State.MISSING,
            CredentialHealthMonitor.State.UNKNOWN,
            -> true
        }
    if (!needsSignIn) return null
    val detail =
        when (health) {
            is CredentialHealth.Missing -> health.message
            is CredentialHealth.Warning -> health.message
            is CredentialHealth.ExpiresIn -> health.message
            is CredentialHealth.Ok -> "credential check inconclusive"
        }
    // unidrive-cli#387: the folder the check looked in, so a front-end (or a person) sees where the credentials were expected.
    val looked = profileDir?.let { ", looked in $it" }.orEmpty()
    return "Error: unidrive daemon: ${AuthRequiredException.REASON}: profile '$profileName' needs a " +
        "sign-in before it can start ($detail$looked); refusing to prompt without an interactive terminal. " +
        "Sign in again: unidrive -p $profileName auth"
}

/**
 * The start's stderr line when authenticating the provider failed. gkrost/unidrive-cli#267: with nothing stored to sign in
 * with ([NotSignedInException]: OneDrive, Dropbox), it carries [AuthRequiredException.REASON] and the remedy as
 * [daemonStartCredentialRefusal] does, so a front-end offers its sign-in. That matters most after a locked start, which
 * skips the offline credential gate. Internxt's [AuthRequiredException] already says the token in its message.
 */
internal fun daemonAuthFailureLine(
    profileName: String,
    e: Throwable,
): String =
    if (e is org.krost.unidrive.NotSignedInException) {
        "Error: unidrive daemon: ${AuthRequiredException.REASON}: profile '$profileName' is not signed in (${e.message}). " +
            "Sign in again: unidrive -p $profileName auth"
    } else {
        "unidrive daemon: authentication failed for profile '$profileName': ${e.message}"
    }
