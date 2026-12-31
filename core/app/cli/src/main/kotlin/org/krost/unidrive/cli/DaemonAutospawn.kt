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

/**
 * Spawns `unidrive daemon run` when a client finds nothing at the socket (either profile mode; the profile lock
 * refuses a double spawn). The child is detached ([startDetached]): it outlives the client and logs to a file in
 * the profile folder. The daemon binds the socket LAST, so the file appearing is the ready signal; after
 * [DEFAULT_WAIT_TIMEOUT_MS] the client's own error path takes over.
 */
object DaemonAutospawn {
    private val log = LoggerFactory.getLogger(DaemonAutospawn::class.java)

    private val LOCALE_SHAPE = Regex("^([A-Za-z]{2,3})(?:[_-]([A-Za-z]{2}))?$")

    const val DEFAULT_WAIT_TIMEOUT_MS: Long = 60_000

    /**
     * Adds `*pass*` to JFR's redaction patterns, so passphrase env vars stay out of recordings. The option takes ONE
     * glob (a comma or a repeat is rejected; a space-separated second pattern silently disables redaction). Java 25
     * and 26 reject `redact-key` and fail to start, hence the version gate.
     */
    internal const val JFR_REDACT_FLAG = "-XX:FlightRecorderOptions=redact-key=+*pass*"
    internal const val JFR_REDACT_MIN_JAVA = 27

    /**
     * Daemon-only: an idle-time G1 collection every 5 minutes, which also uncommits what an upload burst grew (an
     * idle daemon allocates too little to trigger one). No load threshold: a busy machine is the one short of
     * memory. A JVM that picks Serial ignores the flag. The launcher templates carry the same literal.
     */
    internal const val G1_PERIODIC_GC_FLAG = "-XX:G1PeriodicGCInterval=300000"

    /**
     * Daemon-only: trims glibc's malloc arenas every 60 s (~0.9 GB of freed native memory on one daemon). Linux
     * only: elsewhere the JVM warns on every start. The sh launcher carries the same literal.
     */
    internal const val TRIM_NATIVE_HEAP_FLAG = "-XX:TrimNativeHeapInterval=60000"

    /** Test seam for the sidecar and the process table. */
    @Volatile internal var lockCheck: (String, Path) -> DaemonLockCheck = { name, dir -> checkDaemonLock(name, dir.resolve(".lock.pid")) }

    /**
     * Makes sure a daemon serves the profile. null = one does. Else the exit code of the daemon this call started
     * and saw end ([DAEMON_REFUSAL_EXIT] for good), or 1 without one; the caller falls through to its own error.
     * Never throws.
     *
     * [keyringWaitMs] > 0 waits out a locked user keyring: once the started daemon's log says it waits
     * ([daemonKeyringWaitLine]), the deadline becomes that plus [waitTimeoutMs]. Only the daemon knows what its
     * start reads. [probe], [spawn] and [locateJar] are test seams.
     */
    @Suppress("LongParameterList") // the last three are the tests' seams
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
        // A live holder of the profile lock is not "no daemon": a second JVM would only lose the lock. A daemon holding
        // it is busy or starting: wait. Any other holder (a `sync --watch`) is named; nothing is spawned over it.
        when (val lock = lockCheck(profileName, configDir)) {
            // No keyring wait: only the log of a daemon this call started is read, and this file may hold an earlier line.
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

    /**
     * The socket file alone lies (a killed daemon leaves it), so one authenticated read-scope round trip decides: a
     * whole line with `ok:true` and a `protocol_version` (a `sync --watch` answers `unknown_verb`). A locked daemon
     * is serving; [err] gets how to unlock it. Any failure reads as not serving.
     */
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
            // A locked daemon answers vault_locked until unlocked: say so where every client that starts it passes.
            if (reply?.isOkReply() == true && reply["locked"] == kotlinx.serialization.json.JsonPrimitive(true)) err("unidrive: ${lockedDaemonMessage(profileName)}")
            reply?.isOkReply() == true && reply.containsKey("protocol_version")
        } catch (_: IOException) {
            false
        }
    }

    /**
     * The command of the daemon child, with the flags every launcher passes (heap cap, `jvm-flags.txt`, locale,
     * Windows trust store, the parent's temp dir the socket name is measured against, coroutine agent, startup
     * cache, diagnostics). [env], [props] and [windows] are test seams.
     */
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
            // JFR redaction of the vault passphrase.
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

    /** The launchers' static flags from beside the jar; a missing or unreadable file means none. */
    private fun staticJvmFlags(flagsFile: Path): List<String> =
        runCatching { Files.readAllLines(flagsFile) }.getOrNull()
            ?.map { it.substringBefore('#').trim() }
            ?.filter { it.isNotEmpty() }
            ?: emptyList()

    /** UNIDRIVE_LOCALE wins, else the parent's own user.language/user.country. */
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

    /** UNIDRIVE_DIAG_DIR, else under the OS data root: dumps are multi-GB, never roaming profile data. */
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

    /**
     * The child's post-mortem flags into [dir] (hs_err, bounded GC log); an uncreatable dir never fails the spawn.
     * The OOM heap dump is OFF unless [heapDump]: it holds decrypted tokens, the vault passphrase and the X-tra
     * master key. Asked for, [dir] must pass [OwnerOnly.requireDirectory] and the dump goes to one fixed file per
     * profile; dumps older than seven days are pruned at every spawn. The launcher templates do the same.
     */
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


    /**
     * `gc-<profile>.log`: two daemons sharing one file cannot rotate it. A name outside letters, digits, `-` and
     * `_` gives `gc-default.log`, as in the launcher templates, which build the same name.
     */
    internal fun gcLogFileName(profileName: String): String =
        if (FILE_SAFE_PROFILE.matches(profileName)) "gc-$profileName.log" else "gc-default.log"

    private val isWindows: Boolean
        get() = Os.isWindows()

    /** null when running from loose classes (tests, IDE). */
    fun thisJar(): Path? {
        val location = DaemonAutospawn::class.java.protectionDomain.codeSource.location ?: return null
        val path =
            runCatching { Path.of(location.toURI()) }.getOrNull()
                ?: return null
        return if (path.toString().endsWith(".jar")) path else null
    }

    /** Detached: the child outlives this client; output goes to [logFile]. */
    private fun defaultSpawn(
        command: List<String>,
        logFile: Path,
    ): SpawnedChild {
        val process = startDetached(command, logFile, isWindows)
        return { if (process.isAlive) null else process.exitValue() }
    }
}

/** Exit code once ended, null while running. */
internal typealias SpawnedChild = () -> Int?

/**
 * A start refused for good (credentials, IPC setup, vault). The shipped units list the code under
 * SuccessExitStatus: a clean stop, no restart.
 */
internal const val DAEMON_REFUSAL_EXIT: Int = 78

// Each spawn begins a fresh log, but one start's output can be long: read the end of the file only.
private const val LOG_TAIL_WINDOW_BYTES = 64 * 1024

// The keyring line is among a start's first; lines searched.
private const val KEYRING_LINE_LOOKBACK = 50

// A longer line keeps its end.
private const val LOG_TAIL_LINE_MAX_CHARS = 500

/** The last [lines] lines of [logFile], indented; empty when unreadable. Reads at most [LOG_TAIL_WINDOW_BYTES]. */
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
            // A window starting mid-file begins inside a line: drop it.
            val whole = if (start > 0) text.substringAfter('\n', "") else text
            whole.lines().dropLastWhile { it.isEmpty() }.takeLast(lines)
        }
    }.getOrDefault(emptyList())
        .joinToString("") { "\n    ${it.takeLast(LOG_TAIL_LINE_MAX_CHARS)}" }

// Profile names that are file-safe.
private val FILE_SAFE_PROFILE = Regex("[A-Za-z0-9_-]+")

/**
 * One fixed `heap-<profile>.hprof`: HotSpot never overwrites a dump, so an OOM restart loop cannot stack ~2 GB
 * files with decrypted tokens. The launcher templates build the same name. Outside [DaemonAutospawn] for
 * detekt's TooManyFunctions.
 */
internal fun heapDumpFileName(profileName: String): String =
    if (FILE_SAFE_PROFILE.matches(profileName)) "heap-$profileName.hprof" else "heap-default.hprof"

/**
 * The launcher templates' choice: the bundled AOT cache when it lies beside the jar and no coroutine agent is
 * armed (the agent disables it with an error), else dynamic CDS, only when the jar's folder is writable (an
 * unwritable archive path makes the JVM exit 127, seen on JDK 27). The -Xlog switches keep cache messages off
 * the stdout the client parses; the cds one needs the wildcard to cover `cds,dynamic`. A deploy deletes stale
 * caches (the JVM never regenerates a rejected one). JDK 27 refuses both caches in one JVM. Outside
 * [DaemonAutospawn] for TooManyFunctions.
 */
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

// null once a daemon serves; else the ended daemon's exit code, or 1.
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
        // A daemon that exited at once will never bind: report its code and log tail now.
        val exitCode = child?.invoke()
        if (exitCode != null) {
            // It may have bound just before ending: look once more.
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

// A refusal for good ends with the daemon's own lines; only a missing sign-in names a remedy there, which must
// stay the last line a unit's journal keeps. After other refusals and exit codes the advice follows the tail.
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

// Read once more: a daemon alive but not serving is still starting or stopping, not absent.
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
