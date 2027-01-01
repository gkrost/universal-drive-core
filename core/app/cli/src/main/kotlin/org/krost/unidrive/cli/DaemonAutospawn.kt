package org.krost.unidrive.cli

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.Os
import org.krost.unidrive.io.OwnerOnly
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import org.slf4j.LoggerFactory
import java.io.IOException
import java.io.RandomAccessFile
import java.nio.file.Files
import java.nio.file.Path

/** Spawns a detached `unidrive daemon run` when no daemon answers at the socket. */
object DaemonAutospawn {
    private val log = LoggerFactory.getLogger(DaemonAutospawn::class.java)

    private val LOCALE_SHAPE = Regex("^([A-Za-z]{2,3})(?:[_-]([A-Za-z]{2}))?$")

    const val DEFAULT_WAIT_TIMEOUT_MS: Long = 60_000

    // Takes one glob only (comma/repeat rejected; space silently disables redaction); rejected on Java < 27.
    internal const val JFR_REDACT_FLAG = "-XX:FlightRecorderOptions=redact-key=+*pass*"
    internal const val JFR_REDACT_MIN_JAVA = 27

    // Idle G1 GC every 5m to uncommit burst memory; launcher templates carry the same literal.
    internal const val G1_PERIODIC_GC_FLAG = "-XX:G1PeriodicGCInterval=300000"

    // Trims glibc malloc arenas every 60s (Linux only; warns elsewhere).
    internal const val TRIM_NATIVE_HEAP_FLAG = "-XX:TrimNativeHeapInterval=60000"

    @Volatile internal var lockCheck: (String, Path) -> DaemonLockCheck = { name, dir -> checkDaemonLock(name, dir.resolve(".lock.pid")) }

    /**
     * Ensures a daemon serves the profile. Returns null when running, or the exit code of a spawned
     * daemon that exited early (1 on failure). Never throws.
     */
    @Suppress("LongParameterList")
    fun ensureDaemonRunning(
        profileName: String,
        configDir: Path,
        socketPath: Path = IpcServer.defaultSocketPath(profileName),
        waitTimeoutMs: Long = DEFAULT_WAIT_TIMEOUT_MS,
        keyringWaitMs: Long = 0,
        probe: (String, Path) -> Boolean = { name, socket -> daemonAnswers(name, socket, configDir) },
        locateJar: () -> Path? = ::thisJar,
        spawn: (List<String>, Path) -> SpawnedChild? = ::defaultSpawn,
    ): Int? {
        if (probe(profileName, socketPath)) return null
        when (val lock = lockCheck(profileName, configDir)) {
            // No keyring wait: the existing log may hold an earlier daemon's line.
            is DaemonLockCheck.Running -> return waitForDaemon(profileName, socketPath, Wait(waitTimeoutMs), probe, configDir)
            is DaemonLockCheck.Refused -> {
                System.err.println("unidrive: the daemon for profile '$profileName' cannot be started: ${lock.message}")
                return 1
            }
            is DaemonLockCheck.NotRunning -> Unit
        }
        val jar =
            runCatching { locateJar() }.getOrNull().also {
                if (it == null) {
                    System.err.println(
                        "unidrive: the daemon for profile '$profileName' is not running, and this command cannot start it " +
                            "(not running from a jar). Start it, then run this again: `unidrive -p $profileName daemon run`.",
                    )
                }
            } ?: return 1
        val javaHome = Path.of(System.getProperty("java.home"))
        val javaBin = javaHome.resolve("bin").resolve(if (isWindows) "java.exe" else "java")
        val logFile = configDir.resolve("daemon-spawn.log")
        if (!Files.exists(jar.resolveSibling("jvm-flags.txt"))) {
            System.err.println(
                "unidrive: no jvm-flags.txt beside ${jar.fileName}; the spawned daemon starts without the standard static JVM flags (redeploy to restore them).",
            )
        }
        System.err.println(
            "unidrive: the daemon for profile '$profileName' is not running; starting it (output: $logFile) and waiting for it ...",
        )
        val child: SpawnedChild? =
            try {
                spawn(
                    spawnCommand(javaBin, jar, configDir.toAbsolutePath().parent, profileName),
                    logFile,
                )
            } catch (e: Exception) {
                log.warn("auto-spawn of the daemon failed", e)
                System.err.println(
                    "unidrive: the daemon could not be started (${e.javaClass.simpleName}). " +
                        "Start it manually: `unidrive -p $profileName daemon run`.",
                )
                return 1
            }
        return waitForDaemon(profileName, socketPath, Wait(waitTimeoutMs, keyringWaitMs), probe, configDir, child)
    }

    /** Probes the socket with a read-scope `daemon.status` request; locked daemons count as serving. */
    fun daemonAnswers(
        profileName: String,
        socketPath: Path,
        configDir: Path,
        replyTimeoutMs: Long = IpcAuthClient.HANDSHAKE_TIMEOUT_MS,
        err: (String) -> Unit = { System.err.println(it) },
    ): Boolean {
        if (!Files.exists(socketPath)) return false
        return try {
            val endpoint = IpcEndpoint(socketPath, configDir, profileName)
            val line = ipcRequest(endpoint, IpcAuth.Scope.READ, """{"verb":"daemon.status"}""", replyTimeoutMs) as? IpcReply.Line
            val reply = line?.text?.asJsonObjectOrNull()
            if (reply?.isOkReply() == true && reply["locked"] == kotlinx.serialization.json.JsonPrimitive(true)) err("unidrive: ${lockedDaemonMessage(profileName)}")
            reply?.isOkReply() == true && reply.containsKey("protocol_version")
        } catch (_: IOException) {
            false
        }
    }

    internal fun spawnCommand(
        javaBin: Path,
        jar: Path,
        configRoot: Path,
        profileName: String,
        env: (String) -> String? = System::getenv,
        props: (String) -> String? = { System.getProperty(it) },
        windows: Boolean = isWindows,
    ): List<String> =
        buildList {
            add(javaBin.toString())
            add("-Xmx" + (env("UNIDRIVE_XMX")?.takeIf { it.isNotBlank() } ?: "2g"))
            addAll(staticJvmFlags(jar.resolveSibling("jvm-flags.txt")))
            addAll(TrustStorePolicy.flags(windows, env))
            if ((props("java.specification.version")?.toIntOrNull() ?: 0) >= JFR_REDACT_MIN_JAVA) add(JFR_REDACT_FLAG)
            addAll(localeArgs(env, props))
            props("java.io.tmpdir")?.takeIf { it.isNotBlank() }?.let { addAll(listOf("-Djava.io.tmpdir=$it", "-Djdk.net.unixdomain.tmpdir=$it")) }
            val agent = if (CoroutineDebug.enabled(env)) CoroutineDebug.agentJarBeside(jar) else null
            agent?.let { add("-javaagent:$it") }
            addAll(startupCacheFlags(jar, agentArmed = agent != null))
            addAll(diagArgs(diagDir(env, props, windows), profileName, HeapDumpPolicy.askedFor(env)))
            add("-jar")
            add(jar.toString())
            add("--config-dir")
            add(configRoot.toString())
            add("daemon")
            add("run")
            add(profileName)
        }

    private fun staticJvmFlags(flagsFile: Path): List<String> =
        runCatching { Files.readAllLines(flagsFile) }.getOrNull()
            ?.map { it.substringBefore('#').trim() }
            ?.filter { it.isNotEmpty() }
            ?: emptyList()

    private fun localeArgs(
        env: (String) -> String?,
        props: (String) -> String?,
    ): List<String> {
        val parsed = env("UNIDRIVE_LOCALE")?.takeIf { it.isNotBlank() }?.let(LOCALE_SHAPE::matchEntire)
        val language = parsed?.groupValues?.get(1)?.lowercase() ?: props("user.language")
        if (language.isNullOrBlank()) return emptyList()
        val country =
            (
                parsed?.groupValues?.get(2)?.takeIf { it.isNotEmpty() }?.uppercase()
                    ?: props("user.country")
            )?.takeIf { it.isNotBlank() }
        return buildList {
            add("-Duser.language=$language")
            if (country != null) add("-Duser.country=$country")
        }
    }

    // Dumps are multi-GB, so keep them under the OS data root rather than roaming profile data.
    internal fun diagDir(
        env: (String) -> String?,
        props: (String) -> String?,
        windows: Boolean,
    ): Path {
        env("UNIDRIVE_DIAG_DIR")?.takeIf { it.isNotBlank() }?.let { return Path.of(it) }
        return if (windows) {
            val localAppData =
                env("LOCALAPPDATA")?.takeIf { it.isNotBlank() }
                    ?: Path.of(props("user.home"), "AppData", "Local").toString()
            Path.of(localAppData, FrozenNames.DATA_DIR_NAME, "diagnostics")
        } else {
            Path.of(props("user.home"), ".local", "share", FrozenNames.DATA_DIR_NAME, "diagnostics")
        }
    }

    // OOM heap dumps are off by default because they hold decrypted secrets; launcher templates match these flags.
    internal fun diagArgs(
        dir: Path,
        profileName: String,
        heapDump: Boolean = false,
    ): List<String> {
        runCatching { Files.createDirectories(dir) }
        HeapDumpPolicy.prune(dir, java.time.Instant.now())
        val sep = dir.fileSystem.separator
        val diag = dir.toString().removeSuffix(sep) + sep
        val dumpAllowed = heapDump && runCatching { OwnerOnly.requireDirectory(dir) }.isSuccess
        return buildList {
            add("-XX:ErrorFile=${diag}hs_err_pid%p.log")
            if (dumpAllowed) {
                add("-XX:+HeapDumpOnOutOfMemoryError")
                add("-XX:HeapDumpPath=$diag${heapDumpFileName(profileName)}")
            }
            add("-Xlog:gc*:file=$diag${gcLogFileName(profileName)}:time,uptime:filecount=5,filesize=10m")
            add(G1_PERIODIC_GC_FLAG)
            if (Os.isLinux()) add(TRIM_NATIVE_HEAP_FLAG)
        }
    }


    internal fun gcLogFileName(profileName: String): String =
        if (FILE_SAFE_PROFILE.matches(profileName)) "gc-$profileName.log" else "gc-default.log"

    private val isWindows: Boolean
        get() = Os.isWindows()

    /** Returns the running jar path, or null when running from loose classes. */
    fun thisJar(): Path? {
        val location = DaemonAutospawn::class.java.protectionDomain.codeSource.location ?: return null
        val path =
            runCatching { Path.of(location.toURI()) }.getOrNull()
                ?: return null
        return if (path.toString().endsWith(".jar")) path else null
    }

    private fun defaultSpawn(
        command: List<String>,
        logFile: Path,
    ): SpawnedChild {
        val process = startDetached(command, logFile, isWindows)
        return { if (process.isAlive) null else process.exitValue() }
    }
}

internal typealias SpawnedChild = () -> Int?

/** Clean-stop refusal exit code (listed in shipped unit SuccessExitStatus). */
internal const val DAEMON_REFUSAL_EXIT: Int = 78

private const val LOG_TAIL_WINDOW_BYTES = 64 * 1024

private const val KEYRING_LINE_LOOKBACK = 50

private const val LOG_TAIL_LINE_MAX_CHARS = 500

internal fun logTail(
    logFile: Path,
    lines: Int = 5,
): String =
    runCatching {
        RandomAccessFile(logFile.toFile(), "r").use { file ->
            val start = maxOf(0L, file.length() - LOG_TAIL_WINDOW_BYTES)
            val bytes = ByteArray((file.length() - start).toInt())
            file.seek(start)
            file.readFully(bytes)
            val text = String(bytes, Charsets.UTF_8)
            // Drop partial leading line when window starts mid-file.
            val whole = if (start > 0) text.substringAfter('\n', "") else text
            whole.lines().dropLastWhile { it.isEmpty() }.takeLast(lines)
        }
    }.getOrDefault(emptyList())
        .joinToString("") { "\n    ${it.takeLast(LOG_TAIL_LINE_MAX_CHARS)}" }

private val FILE_SAFE_PROFILE = Regex("[A-Za-z0-9_-]+")

// Fixed name because HotSpot never overwrites dumps; prevents OOM loops from filling disk.
internal fun heapDumpFileName(profileName: String): String =
    if (FILE_SAFE_PROFILE.matches(profileName)) "heap-$profileName.hprof" else "heap-default.hprof"

// Prefers bundled AOT cache (unless coroutine agent is armed); else dynamic CDS only if jar dir is writable
// (unwritable archive exits 127 on JDK 27). -Xlog flags keep stdout clean for callers parsing it.
internal fun startupCacheFlags(
    jar: Path,
    agentArmed: Boolean,
): List<String> {
    val aot = jar.resolveSibling(FrozenNames.AOT_CACHE_FILE)
    if (!agentArmed && Files.isRegularFile(aot)) {
        return listOf("-XX:AOTCache=$aot", "-Xlog:aot=off")
    }
    val dir = jar.parent
    if (dir != null && Files.isDirectory(dir) && Files.isWritable(dir)) {
        return listOf(
            "-XX:+AutoCreateSharedArchive",
            "-XX:SharedArchiveFile=${dir.resolve(FrozenNames.CDS_ARCHIVE_FILE)}",
            "-Xlog:cds*=off",
        )
    }
    return emptyList()
}

private class Wait(
    val timeoutMs: Long,
    val keyringMs: Long = 0,
)

private fun waitForDaemon(
    profileName: String,
    socketPath: Path,
    wait: Wait,
    probe: (String, Path) -> Boolean,
    configDir: Path,
    child: SpawnedChild? = null,
): Int? {
    val logFile = configDir.resolve("daemon-spawn.log")
    val started = System.currentTimeMillis()
    var deadline = started + wait.timeoutMs
    var keyringSeen = wait.keyringMs <= 0
    while (System.currentTimeMillis() < deadline) {
        if (probe(profileName, socketPath)) return null
        if (!keyringSeen && daemonKeyringWaitLine(profileName) in logTail(logFile, KEYRING_LINE_LOOKBACK)) {
            keyringSeen = true
            deadline = System.currentTimeMillis() + wait.keyringMs + wait.timeoutMs
            System.err.println(
                "unidrive: the daemon for profile '$profileName' is waiting for the user keyring; " +
                    "waiting up to ${wait.keyringMs / 60_000} min with it ...",
            )
        }
        val exitCode = child?.invoke()
        if (exitCode != null) {
            if (probe(profileName, socketPath)) return null
            System.err.println(daemonEndedMessage(profileName, exitCode, logFile))
            return exitCode
        }
        Thread.sleep(200)
    }
    val tail = logTail(logFile)
    val end = if (tail.isEmpty()) ". " else "\n"
    System.err.println(
        "unidrive: the daemon for profile '$profileName' did not come up within ${(System.currentTimeMillis() - started) / 1000} s. " +
            liveHolderNote(profileName, configDir) + "Its output: $logFile" + tail + end +
            "Start it in a terminal to see the error: `unidrive -p $profileName daemon run`.",
    )
    return 1
}

private fun daemonEndedMessage(
    profileName: String,
    exitCode: Int,
    logFile: Path,
): String {
    val tail = logTail(logFile)
    val advice = "\nStart it in a terminal to see the error: `unidrive -p $profileName daemon run`."
    val name = "unidrive: the daemon for profile '$profileName'"
    if (exitCode != DAEMON_REFUSAL_EXIT) return "$name exited at once (exit code $exitCode). Its output: $logFile" + tail + advice
    val remedyLast = "Sign in again: unidrive -p $profileName auth" in tail.lines().last()
    return "$name refused to start (exit code $exitCode); restarting cannot fix it. Its output: $logFile" + tail + if (remedyLast) "" else advice
}

private fun liveHolderNote(
    profileName: String,
    configDir: Path,
): String =
    runCatching {
        when (val lock = DaemonAutospawn.lockCheck(profileName, configDir)) {
            is DaemonLockCheck.Running ->
                "A daemon (pid ${lock.pid}) holds the profile and has not bound its socket; it may still be starting or stopping. "
            else -> ""
        }
    }.getOrDefault("")
