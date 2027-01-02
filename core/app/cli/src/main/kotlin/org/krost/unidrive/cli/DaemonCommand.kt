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

// Headless run with vault.enc and no passphrase starts locked unless require_vault forces exit 78.
private fun resolveStartVault(
    parent: Main,
    profile: org.krost.unidrive.sync.ProfileInfo,
): Pair<SyncConfig, DaemonVaultStart> {
    val config = parent.loadSyncConfig()
    val vaultStart = parent.resolveDaemonVaultStart(profile, parent.rawGeneral())
    return config to vaultStart
}

// useVault=true so vault-stored keys do not read as missing; locked starts skip the gate.
private fun credentialHealthGate(
    parent: Main,
    profile: org.krost.unidrive.sync.ProfileInfo,
    startLocked: Boolean,
) {
    var health = parent.checkCredentialHealth(profile, parent.providerConfigDir(), useVault = !startLocked)
    if (!startLocked) {
        if (keyringUnavailable(health)) {
            System.err.println(daemonKeyringWaitLine(profile.name))
            health = awaitKeyring(health, { parent.checkCredentialHealth(profile, parent.providerConfigDir(), useVault = true) })
        }
        daemonStartCredentialRefusal(profile.name, health, parent.providerConfigDir())?.let { refusal ->
            val expired = CredentialHealthMonitor.toReading(health, 0L).state == CredentialHealthMonitor.State.EXPIRED
            val relogin = if (expired) parent.reloginBeforeStartRefusal(profile) else null
            if (relogin == InternxtVaultRelogin.Outcome.SIGNED_IN) return
            System.err.println(
                if (relogin == InternxtVaultRelogin.Outcome.TOTP_REQUIRED) "$refusal (totp_required: the vaulted password needs a two-factor code)" else refusal,
            )
            // Exit 75 (EX_TEMPFAIL) makes the service unit restart; 78 is a clean stop.
            kotlin.system.exitProcess(if (keyringUnavailable(health)) TRANSIENT_REFUSAL_EXIT else parent.MODE_REFUSAL_EXIT)
        }
    }
}

/** EX_TEMPFAIL: signals the service unit to restart. */
internal const val TRANSIENT_REFUSAL_EXIT: Int = 75

internal fun daemonKeyringWaitLine(profileName: String): String =
    "unidrive daemon: waiting up to ${KEYRING_WAIT_BUDGET_MS / 60_000} min for the user keyring (profile '$profileName')"

internal const val KEYRING_WAIT_BUDGET_MS: Long = 10 * 60_000L
internal const val KEYRING_WAIT_INTERVAL_MS: Long = 15_000L

internal fun keyringUnavailable(health: CredentialHealth): Boolean =
    health is CredentialHealth.Missing && health.retryable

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
        val mode = parent.requireAnyProfileMode(profile, "daemon run")
        protectConfigAtStart(parent)
        val (config, vaultStart) = resolveStartVault(parent, profile)
        val startLocked = vaultStart is DaemonVaultStart.Locked
        credentialHealthGate(parent, profile, startLocked)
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
            configDir = parent.configBaseDir(),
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
            healthIntervalMs = 60_000,
            hydrationCacheMaxBytes = config.hydrationCacheMaxBytes(profile.name),
            maxConcurrentTransfersOverride = config.maxConcurrentTransfersOverride(profile.name),
            maxConcurrentLargeDownloadsOverride = config.maxConcurrentLargeDownloadsOverride(profile.name),
            uploadQueueDepth = config.uploadQueueDepth(profile.name), downloadStallTimeout = config.downloadStallTimeout(profile.name),
            cacheAccessGraceMs = config.cacheAccessGraceMs(profile.name), tombstoneRetentionDays = config.tombstoneRetentionDays(profile.name),
            deleteGuards = deleteGuardsFor(config, profile.name),
            profileMode = mode,
            maxPendingAttempts = config.maxPendingAttempts(profile.name),
            quotaRefreshMs = config.quotaRefreshMs(),
            providerHasQuota = org.krost.unidrive.ProviderRegistry.getMetadata(profile.type)?.hasQuota ?: true,
            // Offline check only: a daemon has no interactive caller to answer a vault prompt.
            credentialHealthCheck = { parent.checkCredentialHealth(profile, lockFile.parent, useVault = false) },
            afterProfileLockAcquired = {
                SyncEngine.migrateLegacyHydrationCacheRoot(SyncEngine.defaultHydrationCacheRoot(), profile.name)
                runRecord.begin()
            },
            uploadConcurrencyOverride = uploadConcurrency,
            bandwidthLimits = config.bandwidthLimits(profile.name, flag = maxBandwidthKib),
        ).apply { scopeConfig = { scope -> ScopeConfig.writeScope(parent.configBaseDir().resolve("config.toml"), profile.name, scope) }; presence = presenceSettings(parent, profile) }
        parent.wireDaemonVault(runtime, profile, vaultStart)
        runtime.signInTarget =
            runCatching { resolveProfileTarget(parent, profile.name) }
                .getOrNull()
                ?.let { ProfileTarget(it.name, it.type, parent.providerConfigDir(), it.properties) }
        println(
            "unidrive daemon ${BuildInfo.versionString()} — profile '${profile.name}' " +
                "(${mode.wireName}) — capabilities: ${mode.capabilities.joinToString(" ")}",
        )

        Runtime.getRuntime().addShutdownHook(Thread { runRecord.onShutdownSignal { runtime.shutdownAndWait() } })
        runRecord.touchEvery(DaemonRunRecord.TOUCH_INTERVAL_MS)
        runRecord.requestedBy = { runtime.shutdownRequester }
        runDaemonOrExit(runRecord, runtime, parent)
    }
}

// Corrupt state.db uses its own exit code so Restart=on-failure does not retry it; auth refusal exits 78.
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
        System.err.println("Error: unidrive daemon: ${e.message}")
        kotlin.system.exitProcess(StateDbCorruptException.EXIT_CODE)
    } catch (_: AuthenticationException) {
        kotlin.system.exitProcess(parent.MODE_REFUSAL_EXIT)
    }
}

// ── daemon status ────────────────────────────────────────────────────────────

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

        val socketPath = org.krost.unidrive.sync.IpcServer.defaultSocketPath(profile.name)
        if (!java.nio.file.Files.exists(socketPath)) {
            System.err.println(daemonSocketGoneMessage(pid, socketPath))
            return
        }
        try {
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

internal fun requestDaemonStatus(
    endpoint: IpcEndpoint,
    timeoutMs: Long = DAEMON_STATUS_TIMEOUT_MS,
): String? =
    when (val reply = ipcRequest(endpoint, IpcAuth.Scope.READ, """{"verb":"daemon.status"}""", timeoutMs)) {
        is IpcReply.Line -> reply.text
        IpcReply.Closed -> null
        IpcReply.TimedOut -> throw IpcTimeoutException(timeoutMs)
        IpcReply.NotWritten -> throw java.io.IOException("the daemon.status request could not be written to the daemon socket")
    }

internal const val DAEMON_STATUS_TIMEOUT_MS = 10_000L

internal fun requestQuotaRefresh(
    endpoint: IpcEndpoint,
    timeoutMs: Long = QUOTA_REFRESH_TIMEOUT_MS,
): String? =
    when (val reply = ipcRequest(endpoint, IpcAuth.Scope.READ, """{"verb":"quota.refresh"}""", timeoutMs)) {
        is IpcReply.Line -> reply.text
        IpcReply.Closed -> null
        IpcReply.TimedOut -> throw IpcTimeoutException(timeoutMs)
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
        const val STOP_DEADLINE_MS: Long = DaemonRuntime.SHUTDOWN_DEADLINE_MS + 2_000
        const val FORCED_STOP_DEADLINE_MS: Long = 5_000
    }

    // TerminateProcess on Windows skips shutdown hooks, leaving stale socket files behind.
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
                return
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

        // Handle stale .lock.pid before checking live mounts; never signal a recycled PID.
        val handle = if (isLockHolder(pid, pidFile)) ProcessHandle.of(pid).orElse(null) else null
        if (handle == null || !handle.isAlive) {
            println("daemon for profile '${profile.name}' (PID $pid) is not running (stale .lock.pid); cleaning up")
            runCatching { deleteLockPidIfUnchanged(pidFile, contents) }
            removeLeftoverSocket(profile.name)
            return
        }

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
    GRACEFUL,
    FORCED,
    FAILED,
    REFUSED,
}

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

// A closing daemon can drop the connection before replying (notably on Windows); caller verifies exit.
internal fun requestDaemonShutdown(endpoint: IpcEndpoint, timeoutMs: Long = 3_000): Boolean =
    requestDaemonShutdownReply(endpoint, timeoutMs) == ShutdownReply.Accepted

internal sealed interface ShutdownReply {
    data object Accepted : ShutdownReply

    data class Refused(val token: String) : ShutdownReply

    data object Unavailable : ShutdownReply

    data class NoProof(val error: LifecycleError) : ShutdownReply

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

internal data class LockPidContents(val pid: Long, val modeToken: String?)

internal sealed class LockPidReadResult {
    object Absent : LockPidReadResult()
    data class Malformed(val raw: String) : LockPidReadResult()
    data class Present(val contents: LockPidContents) : LockPidReadResult()
}

internal fun readLockPid(pidFile: java.nio.file.Path): LockPidReadResult {
    // Avoid exists() TOCTOU race with a daemon removing the file.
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

internal fun deleteLockPidIfUnchanged(
    pidFile: java.nio.file.Path,
    read: LockPidContents,
): Boolean {
    val now = readLockPid(pidFile)
    if (now !is LockPidReadResult.Present || now.contents != read) return false
    return java.nio.file.Files.deleteIfExists(pidFile)
}

internal fun isLockHolderAlive(
    pid: Long,
    pidFile: java.nio.file.Path,
    lookup: (Long) -> ProcessFacts? = ::lookupProcess,
): Boolean = isLockHolder(pid, pidFile, lookup)

internal sealed class DaemonLockCheck {
    data class NotRunning(val message: String) : DaemonLockCheck()
    data class Refused(val message: String) : DaemonLockCheck()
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

internal fun daemonSocketGoneMessage(
    pid: Long,
    socketPath: java.nio.file.Path,
): String =
    "the daemon (pid $pid) is running but its IPC socket $socketPath is gone: it is shutting down, or something deleted the " +
        "file (a cleanup of its folder). A running daemon binds it again within " +
        "${IpcServer.SOCKET_WATCH_INTERVAL_MS / 1000} s: ask again; if it stays gone, restart the daemon " +
        "(`daemon stop`, then start it; a stop does not need the socket)."

internal fun daemonModeMismatchMessage(profileName: String, modeToken: String?, pid: Long): String {
    val rendered = modeToken ?: "legacy (pre-mode-mutex)"
    return "lock for profile '$profileName' is held by mode '$rendered', not 'daemon'. " +
        "Use the appropriate stop mechanism (e.g. `kill $pid` for sync)."
}

internal fun applyPositionalProfile(parent: Main, positional: String?) {
    if (positional != null) {
        parent.provider = positional
        parent.invalidateProfileCaches()
    }
}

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
    val looked = profileDir?.let { ", looked in $it" }.orEmpty()
    return "Error: unidrive daemon: ${AuthRequiredException.REASON}: profile '$profileName' needs a " +
        "sign-in before it can start ($detail$looked); refusing to prompt without an interactive terminal. " +
        "Sign in again: unidrive -p $profileName auth"
}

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
