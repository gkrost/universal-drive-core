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
import org.krost.unidrive.sync.bandwidthLimits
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
 * The vault's start state, resolved once before the credential health reads it. A headless run with vault.enc
 * and no answering passphrase source starts locked, unless `[general] require_vault` keeps exit 78; a profile
 * without vaulted fields runs normally either way.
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
 * A daemon start never signs in interactively: without usable credentials it refuses here (reason on stderr,
 * non-zero exit). useVault = true, so a vault-stored S3 key does not read as missing. A locked start cannot
 * read the vault yet and is not refused.
 */
private fun credentialHealthGate(
    parent: Main,
    profile: org.krost.unidrive.sync.ProfileInfo,
    startLocked: Boolean,
) {
    var health = parent.checkCredentialHealth(profile, parent.providerConfigDir(), useVault = !startLocked)
    if (!startLocked) {
        // A keyring not unlocked yet (autostart at login) is a wait, not a refusal.
        if (keyringUnavailable(health)) {
            System.err.println(daemonKeyringWaitLine(profile.name))
            health = awaitKeyring(health, { parent.checkCredentialHealth(profile, parent.providerConfigDir(), useVault = true) })
        }
        daemonStartCredentialRefusal(profile.name, health, parent.providerConfigDir())?.let { refusal ->
            // An expired (never a missing) Internxt session is signed in again with the vaulted password first; not for a
            // two-factor account.
            val expired = CredentialHealthMonitor.toReading(health, 0L).state == CredentialHealthMonitor.State.EXPIRED
            val relogin = if (expired) parent.reloginBeforeStartRefusal(profile) else null
            if (relogin == InternxtVaultRelogin.Outcome.SIGNED_IN) return
            System.err.println(
                if (relogin == InternxtVaultRelogin.Outcome.TOTP_REQUIRED) "$refusal (totp_required: the vaulted password needs a two-factor code)" else refusal,
            )
            // A keyring still locked exits 75, which the unit restarts (78 is a clean stop, no restart).
            kotlin.system.exitProcess(if (keyringUnavailable(health)) TRANSIENT_REFUSAL_EXIT else parent.MODE_REFUSAL_EXIT)
        }
    }
}

/** EX_TEMPFAIL, which the unit restarts: the reason passes by itself. */
internal const val TRANSIENT_REFUSAL_EXIT: Int = 75

/** Printed when a start begins to wait for the user keyring; a spawner reads it in the start log as "waiting". */
internal fun daemonKeyringWaitLine(profileName: String): String =
    "unidrive daemon: waiting up to ${KEYRING_WAIT_BUDGET_MS / 60_000} min for the user keyring (profile '$profileName')"

/** How long a start waits for the user keyring, and how often it looks again. */
internal const val KEYRING_WAIT_BUDGET_MS: Long = 10 * 60_000L
internal const val KEYRING_WAIT_INTERVAL_MS: Long = 15_000L

/** The store could not be reached and may succeed later; "no such entry" is not this. */
internal fun keyringUnavailable(health: CredentialHealth): Boolean =
    health is CredentialHealth.Missing && health.retryable

/** Retries every [intervalMs] while the keyring is unavailable, for at most [budgetMs]; returns the last reading. */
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

    // Overrides the profile's upload_concurrency.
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

    // Byte-rate cap of this daemon's mount transfers; overrides the config's bandwidth keys.
    @Option(
        names = ["--max-bandwidth-kib"],
        paramLabel = "<KiB/s>",
        description = [
            "Cap the combined rate of this daemon's transfers (hydration downloads and uploads, one shared budget) " +
                "at <KiB/s> kibibytes per second; 0 = no cap. Wins over the config's max_bandwidth_kbps, max_download_kbps and " +
                "max_upload_kbps, for both directions. Default: those keys, else no cap.",
        ],
    )
    var maxBandwidthKib: Int? = null

    @picocli.CommandLine.Spec
    lateinit var spec: picocli.CommandLine.Model.CommandSpec

    override fun run() {
        val parent = daemonCmd.parent
        applyPositionalProfile(parent, profilePositional)
        val profile = parent.resolveCurrentProfile().also { parent.refuseIfXtraEncryptionDropped(it); LogOwnership.claim(it.name) }
        // A profile without a mode is refused before any provider write, token rotation or startup recovery.
        val mode = parent.requireAnyProfileMode(profile, "daemon run")
        protectConfigAtStart(parent)
        val (config, vaultStart) = resolveStartVault(parent, profile)
        val startLocked = vaultStart is DaemonVaultStart.Locked
        credentialHealthGate(parent, profile, startLocked)
        // Owner-only, also what an earlier version created: credentials, profile folder, IPC folder, cache and logs.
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

        // Refuse an out-of-range override before a daemon starts with it.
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
            // One health line per minute.
            healthIntervalMs = 60_000,
            hydrationCacheMaxBytes = config.hydrationCacheMaxBytes(profile.name),
            maxConcurrentTransfersOverride = config.maxConcurrentTransfersOverride(profile.name),
            maxConcurrentLargeDownloadsOverride = config.maxConcurrentLargeDownloadsOverride(profile.name),
            uploadQueueDepth = config.uploadQueueDepth(profile.name), downloadStallTimeout = config.downloadStallTimeout(profile.name), // #508
            cacheAccessGraceMs = config.cacheAccessGraceMs(profile.name), tombstoneRetentionDays = config.tombstoneRetentionDays(profile.name),
            deleteGuards = deleteGuardsFor(config, profile.name),
            profileMode = mode,
            maxPendingAttempts = config.maxPendingAttempts(profile.name),
            // Quota snapshot TTL (0 = off) and whether the provider reports an account quota at all (localfs does not).
            quotaRefreshMs = config.quotaRefreshMs(),
            providerHasQuota = org.krost.unidrive.ProviderRegistry.getMetadata(profile.type)?.hasQuota ?: true,
            // The offline check reads token files only: the vault may prompt, and a daemon has no one to answer.
            credentialHealthCheck = { parent.checkCredentialHealth(profile, lockFile.parent, useVault = false) },
            afterProfileLockAcquired = {
                SyncEngine.migrateLegacyHydrationCacheRoot(SyncEngine.defaultHydrationCacheRoot(), profile.name)
                runRecord.begin() // #37: with the profile lock held, so a refused second start leaves the record alone
            },
            // Overrides the profile's upload_concurrency; null leaves it.
            uploadConcurrencyOverride = uploadConcurrency,
            bandwidthLimits = config.bandwidthLimits(profile.name, flag = maxBandwidthKib),
            // Only with a vault.enc; the gate starts locked exactly on a locked start.
        ).apply { scopeConfig = { scope -> ScopeConfig.writeScope(parent.configBaseDir().resolve("config.toml"), profile.name, scope) }; presence = presenceSettings(parent, profile) } // #860: sync_path, as `scope set`; #798, #1553: require_presence
        parent.wireDaemonVault(runtime, profile, vaultStart) // #861: an Internxt profile's sign-in in the vault
        // A config that cannot be read leaves the sign-in verbs answering sign_in_unavailable; the daemon runs anyway.
        runtime.signInTarget =
            runCatching { resolveProfileTarget(parent, profile.name) }
                .getOrNull()
                ?.let { ProfileTarget(it.name, it.type, parent.providerConfigDir(), it.properties) }
        // The banner reports mode and capabilities.
        println(
            "unidrive daemon ${BuildInfo.versionString()} — profile '${profile.name}' " +
                "(${mode.wireName}) — capabilities: ${mode.capabilities.joinToString(" ")}",
        )

        // The hook must wait for the main thread's cleanup: the JVM halts once all hooks return.
        Runtime.getRuntime().addShutdownHook(Thread { runRecord.onShutdownSignal { runtime.shutdownAndWait() } })
        // A touch after a stop was seen is a no-op.
        runRecord.touchEvery(DaemonRunRecord.TOUCH_INTERVAL_MS)
        // The stop line names the client that asked.
        runRecord.requestedBy = { runtime.shutdownRequester }
        runDaemonOrExit(runRecord, runtime, parent)
    }
}

/**
 * Runs the serve loop and maps start-ending failures to exit codes. A corrupt state.db gets a code of its own,
 * not 1, which Restart=on-failure would retry; refused credentials exit 78, a clean stop for the units.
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
 * Read-only, spec unidrive-daemon-design.md §3.3: first what `.lock.pid` says (a dead pid is a stale lock),
 * then the `daemon.status` reply when the socket is reachable. The daemon need not be up to learn whether it is.
 */

/** Makes the config folder and config.toml owner-only and migrates plaintext secrets, before a provider reads them. */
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

        // The RPC part (spec §4.3); the file-derived line is already printed.
        val socketPath = org.krost.unidrive.sync.IpcServer.defaultSocketPath(profile.name)
        if (!java.nio.file.Files.exists(socketPath)) {
            System.err.println(daemonSocketGoneMessage(pid, socketPath))
            return
        }
        try {
            // A read verb: read scope.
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
 * One `daemon.status` round trip on a read-scope connection; null when the daemon answers no line. No answer
 * within [timeoutMs] is an [IpcTimeoutException]. Throws [IpcAuthException] and [java.io.IOException], the
 * latter also when the request could not be written.
 */
internal fun requestDaemonStatus(
    endpoint: IpcEndpoint,
    timeoutMs: Long = DAEMON_STATUS_TIMEOUT_MS,
): String? =
    // Read scope.
    when (val reply = ipcRequest(endpoint, IpcAuth.Scope.READ, """{"verb":"daemon.status"}""", timeoutMs)) {
        is IpcReply.Line -> reply.text
        IpcReply.Closed -> null
        IpcReply.TimedOut -> throw IpcTimeoutException(timeoutMs)
        // The request never left this process, so the daemon is not shown to be stuck.
        IpcReply.NotWritten -> throw java.io.IOException("the daemon.status request could not be written to the daemon socket")
    }

internal const val DAEMON_STATUS_TIMEOUT_MS = 10_000L

/**
 * One `quota.refresh` round trip on a read-scope connection; null when no line comes. The verb may fetch from
 * the provider first, hence the longer default timeout. Throws as [requestDaemonStatus].
 */
internal fun requestQuotaRefresh(
    endpoint: IpcEndpoint,
    timeoutMs: Long = QUOTA_REFRESH_TIMEOUT_MS,
): String? =
    // Read scope.
    when (val reply = ipcRequest(endpoint, IpcAuth.Scope.READ, """{"verb":"quota.refresh"}""", timeoutMs)) {
        is IpcReply.Line -> reply.text
        IpcReply.Closed -> null
        IpcReply.TimedOut -> throw IpcTimeoutException(timeoutMs)
        // The request never left this process, so the daemon is not shown to be stuck.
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
        // The daemon's whole graceful stop (10 s upload drain + 10 s cleanup) + 2 s buffer.
        const val STOP_DEADLINE_MS: Long = DaemonRuntime.SHUTDOWN_DEADLINE_MS + 2_000
        const val FORCED_STOP_DEADLINE_MS: Long = 5_000  // wait after destroy() before giving up
    }

    // A hard-killed daemon (TerminateProcess on Windows skips shutdown hooks) leaves its socket and .meta behind:
    // remove them once the process is gone, but never a socket that still answers.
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

        // A dead daemon leaves a stale .lock.pid: stopping is then a cleanup that must succeed. This precedes the
        // live-mount guard, which only means something for a live daemon.
        val handle = if (isLockHolder(pid, pidFile)) ProcessHandle.of(pid).orElse(null) else null
        if (handle == null || !handle.isAlive) {
            // Also the recycled-pid case: a process that is not the lock's writer is never signalled.
            println("daemon for profile '${profile.name}' (PID $pid) is not running (stale .lock.pid); cleaning up")
            runCatching { deleteLockPidIfUnchanged(pidFile, contents) }
            removeLeftoverSocket(profile.name)
            return
        }

        // Without --force, refuse while a FUSE mount still uses this daemon's IPC socket: its reads would fail
        // (EIO/ENOENT) with no other warning.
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

        // IPC first: it runs the clean shutdown on every OS. destroy() is TerminateProcess on Windows and leaves a
        // stale socket and lock.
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
    /** Accepted daemon.shutdown and exited. */
    GRACEFUL,

    /** Had to be destroyed (socket unreachable, or no exit in time). */
    FORCED,

    /** Still running after destroy. */
    FAILED,

    /** Refused for want of a presence proof; nothing was destroyed. */
    REFUSED,
}

/**
 * IPC shutdown first, waiting [gracefulDeadlineMs]; [destroy] only when the verb is not accepted or the
 * process outlives that, then wait [forcedDeadlineMs].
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
    // Never destroy() over a missing presence proof.
    if (refused()) return DaemonStopOutcome.REFUSED
    destroy()
    return if (awaitExit(forcedDeadlineMs)) DaemonStopOutcome.FORCED else DaemonStopOutcome.FAILED
}

// Waits on [exit] for at most [timeoutMs]; true when the process is gone.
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
 * True when the daemon accepted `daemon.shutdown`: an ok reply, or a connection dropped after the request was
 * written (a closing daemon can reset it first, notably on Windows; the caller still verifies the exit).
 * Never throws.
 */
internal fun requestDaemonShutdown(endpoint: IpcEndpoint, timeoutMs: Long = 3_000): Boolean =
    requestDaemonShutdownReply(endpoint, timeoutMs) == ShutdownReply.Accepted

/** Accepted, refused with its error token, or no answer. */
internal sealed interface ShutdownReply {
    data object Accepted : ShutdownReply

    data class Refused(val token: String) : ShutdownReply

    data object Unavailable : ShutdownReply

    /** Not sent: no presence proof could be obtained. */
    data class NoProof(val error: LifecycleError) : ShutdownReply

    /** Refused under `require_presence`. */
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

/** A `.lock.pid` sidecar, wire format `<pid> <mode>\n`; [modeToken] is null in the legacy pid-only form. */
internal data class LockPidContents(val pid: Long, val modeToken: String?)

internal sealed class LockPidReadResult {
    object Absent : LockPidReadResult()
    data class Malformed(val raw: String) : LockPidReadResult()
    data class Present(val contents: LockPidContents) : LockPidReadResult()
}

/** Reads the `.lock.pid` sidecar at [pidFile]: absent, malformed or present. */
internal fun readLockPid(pidFile: java.nio.file.Path): LockPidReadResult {
    // No exists() pre-check: the daemon can remove the file in between.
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

/** Deletes the stale [pidFile] only while it still holds [read]: a daemon started since keeps its own. */
internal fun deleteLockPidIfUnchanged(
    pidFile: java.nio.file.Path,
    read: LockPidContents,
): Boolean {
    val now = readLockPid(pidFile)
    if (now !is LockPidReadResult.Present || now.contents != read) return false
    return java.nio.file.Files.deleteIfExists(pidFile)
}

/** True when [pid] is a running process that can be the writer of [pidFile]. */
internal fun isLockHolderAlive(
    pid: Long,
    pidFile: java.nio.file.Path,
    lookup: (Long) -> ProcessFacts? = ::lookupProcess,
): Boolean = isLockHolder(pid, pidFile, lookup)

/** What `daemon status` learns from the sidecar before asking the daemon. */
internal sealed class DaemonLockCheck {
    /** No live daemon holds the profile; [message] goes to stderr. */
    data class NotRunning(val message: String) : DaemonLockCheck()

    /** Sidecar unusable or held by a non-daemon; [message] goes to stderr. */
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
            // Liveness before mode: a dead holder of any mode is a stale lock.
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
 * The daemon runs but its socket file is gone. Not necessarily a shutdown: a temp cleanup does that, and the
 * daemon rebinds within seconds (IpcServer.watchSocketFile), so advise asking again before restarting.
 */
internal fun daemonSocketGoneMessage(
    pid: Long,
    socketPath: java.nio.file.Path,
): String =
    "the daemon (pid $pid) is running but its IPC socket $socketPath is gone: it is shutting down, or something deleted the " +
        "file (a cleanup of its folder). A running daemon binds it again within " +
        "${IpcServer.SOCKET_WATCH_INTERVAL_MS / 1000} s: ask again; if it stays gone, restart the daemon " +
        "(`daemon stop`, then start it; a stop does not need the socket)."

/** Shared by `daemon status` and `daemon stop` for a non-daemon lock holder. A pid-only sidecar counts as one. */
internal fun daemonModeMismatchMessage(profileName: String, modeToken: String?, pid: Long): String {
    val rendered = modeToken ?: "legacy (pre-mode-mutex)"
    return "lock for profile '$profileName' is held by mode '$rendered', not 'daemon'. " +
        "Use the appropriate stop mechanism (e.g. `kill $pid` for sync)."
}

/** Applies a positional `<profile>` to [parent], before [Main.resolveCurrentProfile]; no-op when null. */
internal fun applyPositionalProfile(parent: Main, positional: String?) {
    if (positional != null) {
        parent.provider = positional
        parent.invalidateProfileCaches()
    }
}

/**
 * The start refusal when the profile cannot authenticate without a sign-in; null = proceed. "Expired" is mapped
 * as in daemon.status ([CredentialHealthMonitor.toReading]); an EXPIRING credential never refuses. The line
 * carries [AuthRequiredException.REASON], which front-ends match in the start log.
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
    // The folder checked, so a front-end sees where the credentials were expected.
    val looked = profileDir?.let { ", looked in $it" }.orEmpty()
    return "Error: unidrive daemon: ${AuthRequiredException.REASON}: profile '$profileName' needs a " +
        "sign-in before it can start ($detail$looked); refusing to prompt without an interactive terminal. " +
        "Sign in again: unidrive -p $profileName auth"
}

/**
 * The stderr line when authentication failed. A [NotSignedInException] carries [AuthRequiredException.REASON]
 * and the remedy, so a front-end offers its sign-in (a locked start skips the offline gate).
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
