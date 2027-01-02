package org.krost.unidrive.cli

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.childProcessBuilder
import org.krost.unidrive.io.stripPassphrases
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.SyncEngine
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.TimeUnit

/**
 * Mounts a profile as a FUSE filesystem via the co-daemon.
 * Exit codes: 0 clean, 143 stopped, 64 ([EX_USAGE]) bad args, 78 ([EX_CONFIG]) non-retryable config/auth failure.
 */
@Command(
    name = "mount",
    description = ["Mount a Universal Drive profile as a FUSE filesystem (Linux co-daemon)"],
    mixinStandardHelpOptions = true,
)
class MountCommand : Runnable {
    @ParentCommand
    lateinit var parent: Main

    @Parameters(
        index = "0",
        description = ["Local mount point path (must be an empty directory)"],
    )
    lateinit var mountPath: Path

    @Option(
        names = ["--profile"],
        description = ["Profile name (default: resolved via Main -p / default_profile)"],
    )
    var profileNameOverride: String? = null

    override fun run() {
        if (profileNameOverride != null) {
            parent.provider = profileNameOverride
            parent.invalidateProfileCaches()
        }
        val profile = parent.resolveCurrentProfile()
        parent.requireProfileMode(profile, ProfileMode.MOUNT, "mount")
        parent.refuseIfXtraEncryptionDropped(profile)

        val socketPath = IpcServer.defaultSocketPath(profile.name)
        // Must match the daemon's SyncEngine cacheKey (profile.name).
        val cacheRoot = SyncEngine.hydrationCacheRoot(
            SyncEngine.defaultHydrationCacheRoot(),
            profile.name,
        )
        val envBinary = System.getenv("UNIDRIVE_MOUNT_BIN")
        val locations = searchLocations()
        val binary = chooseBinary(envBinary, locations)

        if (binary == null || checkBinaryExists(binary) != 0) {
            System.err.println(binaryMissingMessage(envBinary, locations))
            System.err.println(
                "Build manually: cd ../unidrive-mount-linux && cargo build --release " +
                    "&& cp target/release/unidrive-mount ~/.local/lib/unidrive/",
            )
            System.exit(EX_CONFIG)
            return
        }

        val daemonExit =
            daemonStepExit(
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = profile.name,
                    configDir = parent.providerConfigDir(),
                    keyringWaitMs = KEYRING_WAIT_BUDGET_MS + KEYRING_WAIT_INTERVAL_MS,
                ),
            )
        if (daemonExit != null) {
            System.exit(daemonExit)
            return
        }

        Files.createDirectories(cacheRoot)
        val tokenFile = IpcAuth.tokenFile(parent.providerConfigDir(), IpcAuth.Scope.FULL)
        val argv = buildArgv(binary, mountPath, socketPath, cacheRoot, tokenFile, profile.name)
        val exit = superviseProcess(argv)
        if (exit == EX_USAGE) {
            System.err.println(
                "unidrive mount: co-daemon at $binary rejected its arguments (exit $EX_USAGE). " +
                    "It is likely older than IPC protocol 2: rebuild unidrive-mount-linux and " +
                    "reinstall it (`unidrive-mount --version` must report ipc-protocol 2).",
            )
        } else if (exit != 0) {
            // Only claim the daemon is not running when the status check says so.
            val daemonStatus =
                resolveDaemonStatus(
                    answers = DaemonAutospawn.daemonAnswers(profile.name, socketPath, parent.providerConfigDir()),
                    socketExists = Files.exists(socketPath),
                )
            val holderPid =
                if (daemonStatus != DaemonStatus.NOT_RUNNING) {
                    null
                } else {
                    (runCatching { DaemonAutospawn.lockCheck(profile.name, parent.providerConfigDir()) }.getOrNull() as? DaemonLockCheck.Running)?.pid
                }
            System.err.println(coDaemonExitMessage(exit, profile.name, daemonStatus, holderPid))
        }
        System.exit(exit)
    }

    /** What the daemon's own status check found after the co-daemon exited. */
    enum class DaemonStatus { ANSWERING, SOCKET_NOT_ANSWERING, NOT_RUNNING }

    @Suppress("TooManyFunctions") // the co-daemon launch helpers, kept together and unit-tested through the companion
    companion object {
        const val EX_CONFIG: Int = 78
        const val EX_USAGE: Int = 64
        const val SIGTERM_GRACE_MS: Long = 10_000

        /** The locations the co-daemon search looks at, in order: per-user first, then the system-wide package path. */
        fun searchLocations(): List<Path> =
            listOf(
                // The per-user location the tarball and `install.sh` write.
                Paths.get(System.getProperty("user.home"), ".local", "lib", FrozenNames.DATA_DIR_NAME, FrozenNames.MOUNT_BINARY_NAME),
                // The system-wide location the deb/rpm/AUR packages write.
                Paths.get(FrozenNames.SYSTEM_LIB_DIR, FrozenNames.MOUNT_BINARY_NAME),
            )

        /**
         * The first executable search location. An explicit `UNIDRIVE_MOUNT_BIN` is returned as given:
         * the caller refuses a missing one without falling back.
         */
        fun chooseBinary(envValue: String?, locations: List<Path>): Path? =
            if (!envValue.isNullOrBlank()) {
                Paths.get(envValue)
            } else {
                locations.firstOrNull { Files.isExecutable(it) }
            }

        fun binaryMissingMessage(envValue: String?, locations: List<Path>): String =
            if (!envValue.isNullOrBlank()) {
                "unidrive mount: co-daemon binary not found at $envValue (UNIDRIVE_MOUNT_BIN; no fallback)"
            } else {
                "unidrive mount: co-daemon binary not found (tried ${locations.joinToString(", ")})"
            }

        fun buildArgv(
            binary: Path,
            mountPath: Path,
            socketPath: Path,
            cacheRoot: Path,
            tokenFile: Path,
            profileName: String,
        ): List<String> =
            listOf(
                binary.toString(),
                "--mount",
                mountPath.toString(),
                "--ipc",
                socketPath.toString(),
                "--cache",
                cacheRoot.toString(),
                "--ipc-token-file",
                tokenFile.toString(),
                // Exactly as in config.toml: the profile name is part of the HMAC message.
                "--profile",
                profileName,
            )

        /** Default co-daemon `RUST_LOG` filter when unset or blank. */
        const val DEFAULT_RUST_LOG: String = "info"

        fun applyDefaultCoDaemonLogLevel(env: MutableMap<String, String>) {
            if (env["RUST_LOG"].isNullOrBlank()) env["RUST_LOG"] = DEFAULT_RUST_LOG
        }

        /** Maps the status check onto the exit hint's wording: only a missing socket claims "not running". */
        internal fun resolveDaemonStatus(
            answers: Boolean,
            socketExists: Boolean,
        ): DaemonStatus =
            when {
                answers -> DaemonStatus.ANSWERING
                socketExists -> DaemonStatus.SOCKET_NOT_ANSWERING
                else -> DaemonStatus.NOT_RUNNING
            }

        /** The operator hint for a non-zero co-daemon exit; claims "not running" only when the status check said so. */
        fun coDaemonExitMessage(
            exit: Int,
            profileName: String,
            daemonStatus: DaemonStatus,
            holderPid: Long? = null,
        ): String {
            val head = "unidrive mount: co-daemon exited with code $exit."
            return when (daemonStatus) {
                DaemonStatus.ANSWERING ->
                    "$head The daemon for profile '$profileName' is running and answering, so the cause is the " +
                        "co-daemon's own (see its output above; run again with RUST_LOG=debug for more)."
                DaemonStatus.SOCKET_NOT_ANSWERING ->
                    "$head The daemon for profile '$profileName' has a socket but did not answer: it may still be " +
                        "starting (run the mount again in a moment) or a killed daemon left a stale socket " +
                        "(check `unidrive -p $profileName daemon status`)."
                DaemonStatus.NOT_RUNNING ->
                    if (holderPid != null) {
                        "$head A daemon (pid $holderPid) holds the profile for '$profileName' and has not bound its socket: " +
                            "it may still be starting or stopping (run the mount again in a moment)."
                    } else {
                        "$head The daemon for profile '$profileName' is not running. " +
                            "Start it with: `unidrive -p $profileName daemon run`."
                    }
            }
        }

        fun checkBinaryExists(binary: Path): Int =
            if (Files.isExecutable(binary) || Files.exists(binary)) 0 else EX_CONFIG

        /**
         * What the mount does with the answer of its daemon step ([DaemonAutospawn.ensureDaemonRunning]): null to go on
         * to its co-daemon — a daemon serves, or none does and the co-daemon's own error speaks, as before. [EX_CONFIG]
         * when the daemon this start ran refused with [DAEMON_REFUSAL_EXIT]: the mount ends with that code and never
         * starts the co-daemon.
         */
        internal fun daemonStepExit(daemonExit: Int?): Int? = if (daemonExit == DAEMON_REFUSAL_EXIT) EX_CONFIG else null

        /** The co-daemon's environment from [parent]: no passphrase variable, the default log level applied. */
        internal fun coDaemonEnv(parent: Map<String, String>): MutableMap<String, String> =
            parent.toMutableMap().also {
                it.stripPassphrases()
                applyDefaultCoDaemonLogLevel(it)
            }

        internal fun coDaemonProcess(argv: List<String>): ProcessBuilder =
            childProcessBuilder(argv).inheritIO().apply {
                val env = coDaemonEnv(environment())
                environment().apply {
                    clear()
                    putAll(env)
                }
            }

        fun superviseProcess(argv: List<String>): Int {
            val proc = coDaemonProcess(argv).start()
            val hook = Thread {
                if (proc.isAlive) {
                    sendSigtermAndWait(proc, SIGTERM_GRACE_MS)
                }
            }
            Runtime.getRuntime().addShutdownHook(hook)
            return try {
                proc.waitFor()
            } finally {
                runCatching { Runtime.getRuntime().removeShutdownHook(hook) }
            }
        }

        fun sendSigtermAndWait(proc: Process, timeoutMillis: Long): Int {
            proc.destroy() // SIGTERM on POSIX per JDK contract
            val exited = proc.waitFor(timeoutMillis, TimeUnit.MILLISECONDS)
            if (!exited) {
                proc.destroyForcibly()
                proc.waitFor(2, TimeUnit.SECONDS)
            }
            return runCatching { proc.exitValue() }.getOrDefault(143)
        }
    }
}
