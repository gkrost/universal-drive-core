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
 * archive#142: auto-spawn `unidrive daemon run` on the first client connection. The daemon-design spec used to
 * require the operator to start the daemon explicitly; a client that finds nothing at the socket now
 * starts it (mode-agnostic: whichever mode the profile has, that profile's daemon starts — one process
 * lock per profile stays, so a double spawn is refused by the lock, never doubled).
 *
 * The daemon must outlive the client that started it (mount exits, daemon stays), so the child is
 * detached ([startDetached]): its output goes to a file under the profile's config folder, never to the client's
 * terminal, it runs in a session of its own, and nobody waits for it. The spawner polls for the socket file (the daemon binds it LAST,
 * after authentication and every handler are registered — its appearance is the ready signal) and
 * gives up after [DEFAULT_WAIT_TIMEOUT_MS], leaving the client's own error path to speak.
 *
 * Nothing here is mount- or mirror-specific: the daemon reads the profile's mode and serves it.
 */
object DaemonAutospawn {
    private val log = LoggerFactory.getLogger(DaemonAutospawn::class.java)

    private val LOCALE_SHAPE = Regex("^([A-Za-z]{2,3})(?:[_-]([A-Za-z]{2}))?$")

    const val DEFAULT_WAIT_TIMEOUT_MS: Long = 60_000

    /**
     * JEP 536 JFR redaction: adds `*pass*` to the default patterns so a passphrase env var (UNIDRIVE_VAULT_PASS,
     * UNIDRIVE_XTRA_PASS, #785) stays out of recordings; the default patterns (*password*, *pwd*, *token*, ...)
     * do not match plain PASS. The option takes ONE glob — a comma is a parse error, a repeat is rejected, and a
     * space-separated second pattern silently disables redaction altogether (probed on a JDK 27 recording) — so
     * the family name covers the set instead of enumerating it. Java 25 and 26 reject the `redact-key` option
     * and fail to start, hence the version gate.
     */
    internal const val JFR_REDACT_FLAG = "-XX:FlightRecorderOptions=redact-key=+*pass*"
    internal const val JFR_REDACT_MIN_JAVA = 27

    /**
     * Daemon-only (gkrost/unidrive-cli#1028 item 8): G1 runs an idle-time collection every 5 minutes, which
     * also uncommits the Eden and old regions an upload burst grew. A real daemon sat at 649 MB RSS with
     * 28.7 MB of heap in use 39 minutes after a burst; G1 otherwise gives memory back only at a GC, and an idle
     * daemon allocates too little to trigger one. G1PeriodicGCSystemLoadThreshold stays at its default (0, no
     * load check): the cycle over a ~30 MB live set is cheap, and a load check would skip it exactly when a
     * busy machine is the one short of memory. G1 is the default collector on a 2+ CPU, 1.8+ GB machine; on a
     * smaller one the JVM picks Serial and ignores the flag. One-shot commands do not get it. The launchers
     * (the two dist/launcher templates) carry the same literal.
     */
    internal const val G1_PERIODIC_GC_FLAG = "-XX:G1PeriodicGCInterval=300000"

    /**
     * Daemon-only (#1441): trims glibc's malloc arenas every 60 s. On Linux a daemon held ~0.9 GB of freed native
     * memory in 64 arenas; the trim returns it. Linux only: elsewhere the JVM ignores it but warns on every start.
     * One-shot commands do not get it. The sh launcher carries the same literal.
     */
    internal const val TRIM_NATIVE_HEAP_FLAG = "-XX:TrimNativeHeapInterval=60000"

    /** Who holds the profile lock; the tests' seam for the sidecar and the process table. */
    @Volatile internal var lockCheck: (String, Path) -> DaemonLockCheck = { name, dir -> checkDaemonLock(name, dir.resolve(".lock.pid")) }

    /**
     * Makes sure the profile's daemon is running: probes the socket, spawns the daemon when nothing
     * answers, and waits for the socket to appear. Returns null when a daemon is serving (pre-existing
     * or freshly spawned). Otherwise no daemon serves, and the value is what the caller can act on: the
     * exit code of the daemon this call started and saw end — [DAEMON_REFUSAL_EXIT] for a start refused
     * for good — or 1 when there is no such code (the profile lock is refused, there is no jar to run
     * from, the spawn failed, or the wait ran out while the daemon was still starting). The caller then
     * falls through to its own operator-facing error. Never throws.
     *
     * [keyringWaitMs] above 0 is a caller that waits out a locked user keyring (gkrost/unidrive-cli#1449): when the
     * daemon this call started says in its start log that it waits for the keyring ([daemonKeyringWaitLine]), one line
     * says so and the wait becomes [keyringWaitMs] from then plus [waitTimeoutMs] for the start after it. The daemon's
     * own word decides, not a reading of the credentials here: only the daemon knows what its start reads.
     *
     * [probe] and [spawn] are the tests' seams; [locateJar] stands in for "the jar this CLI runs from",
     * which does not exist when running from loose classes (tests, IDE).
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
        // Nothing valid answered. A live holder of the profile lock is not "no daemon": a second JVM would only lose the
        // lock and exit (gkrost/unidrive-cli#442). A daemon that holds it is busy or still starting: wait for it. Any
        // other live holder (a `sync --watch`, say) is named, and nothing is spawned over it.
        when (val lock = lockCheck(profileName, configDir)) {
            // No keyring wait here: only the log of a daemon this call started is read (the spawn began it fresh). This
            // one's output may be elsewhere (a unit's journal), and the file can hold an earlier start's line.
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
     * Whether a daemon is actually serving the socket: the file alone lies (a kill -9'd daemon leaves
     * it behind), so one real authenticated round-trip decides. The reply must be a whole line that says
     * `ok:true` and carries a `protocol_version`: a host that answers `unknown_verb` (a `sync --watch` serves only
     * `sync.subscribe`) is not a daemon. `daemon.status` is a read verb, so the probe asks with read scope. Anything
     * that fails to connect, authenticate or reply in time reads as "not serving"; the caller then looks at the
     * profile lock before it believes the daemon is absent. A locked daemon (`locked: true`) is serving; [err] gets the
     * line that says it is locked and how to unlock it (gkrost/unidrive-cli#1329).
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
            // gkrost/unidrive-cli#1329: a locked daemon serves (a second one would only lose the lock), but its verbs answer
            // vault_locked until it is unlocked: say so here, where every client that starts the daemon passes.
            if (reply?.isOkReply() == true && reply["locked"] == kotlinx.serialization.json.JsonPrimitive(true)) err("unidrive: ${lockedDaemonMessage(profileName)}")
            reply?.isOkReply() == true && reply.containsKey("protocol_version")
        } catch (_: IOException) {
            false
        }
    }

    /**
     * The command that starts the profile's daemon child, carrying the same flag set every launcher
     * passes: the heap cap (UNIDRIVE_XMX, default 2g), the static flags from `jvm-flags.txt` beside
     * the jar (the launchers' single source; a missing file degrades to no static flags, never to a
     * failed spawn), the locale (UNIDRIVE_LOCALE, else the parent's own user.language/user.country),
     * the Windows trust store pair on Windows ([TrustStorePolicy]), the parent's temp dir (the socket name is measured against it, #1667), the coroutine-debug agent when armed, the per-install
     * startup cache beside the jar ([startupCacheFlags]), and the post-mortem
     * diagnostics flags into the diagnostics dir — always daemon work here, so the bounded GC log
     * (the profile's own `gc-<profile>.log`) rides unconditioned.
     *
     * [env], [props] and [windows] are the tests' seams for the process environment, the system
     * properties (java.specification.version is the Java feature version the child runs on) and the OS family.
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
            // JFR redaction of the vault passphrase (gkrost/unidrive-cli#522); the child runs on the parent's java,
            // and Java 25/26 reject the option, so only 27+ gets it.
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

    /** The static flags from the launchers' single source beside the jar; a missing or unreadable
     *  file means no static flags (the deploy ships the file, jvm-flags.txt names this reader). */
    private fun staticJvmFlags(flagsFile: Path): List<String> =
        runCatching { Files.readAllLines(flagsFile) }.getOrNull()
            ?.map { it.substringBefore('#').trim() }
            ?.filter { it.isNotEmpty() }
            ?: emptyList()

    /** The child inherits the parent's locale: UNIDRIVE_LOCALE (xx / xx_YY) wins, else the parent
     *  JVM's own user.language/user.country — which its launcher derived from --locale/UNIDRIVE_LOCALE. */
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

    /** The diagnostics dir: UNIDRIVE_DIAG_DIR overrides; the default sits under the OS data root
     *  (%LOCALAPPDATA%\unidrive\diagnostics, ~/.local/share/unidrive/diagnostics) — dumps are
     *  multi-GB transients, so never the roaming profile data. */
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

    /** The child daemon's post-mortem flags into [dir]: where fatal-crash hs_err logs and the bounded GC log
     *  land, one per profile ([gcLogFileName]). The paths are FILE names (no trailing separator); a directory
     *  that cannot be created degrades to the JVM's silent skip — the spawn itself never fails on diagnostics.
     *
     *  The OOM heap dump is OFF unless [heapDump] (UNIDRIVE_HEAP_DUMP=1, [HeapDumpPolicy.askedFor]): a dump holds the
     *  decrypted tokens, the vault passphrase and the X-tra master key. Asked for, the directory must pass
     *  [OwnerOnly.requireDirectory] (else no dump at all), and the dump goes to the profile's one fixed file
     *  ([heapDumpFileName]), which HotSpot never overwrites. Dumps older than seven days are deleted at every
     *  spawn ([HeapDumpPolicy.prune]). The launcher templates do the same. */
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


    /** The profile's own GC log file, `gc-<profile>.log`: two daemons (one per profile) sharing one file
     *  cannot rotate it (the second JVM's rename of a file the first holds open fails with "Permission
     *  denied"); one daemon per profile (the profile lock) leaves no collision. The launchers build the same
     *  name (dist/launcher/unidrive.ps1.tmpl, unidrive.sh.tmpl). The profile-name rule already limits a name
     *  to letters, digits, `-` and `_`, which is file-safe. A name outside it is never escaped: it gives
     *  `gc-default.log`, as in the launchers, because the spawn never fails on diagnostics. */
    internal fun gcLogFileName(profileName: String): String =
        if (FILE_SAFE_PROFILE.matches(profileName)) "gc-$profileName.log" else "gc-default.log"

    private val isWindows: Boolean
        get() = Os.isWindows()

    /** The jar this CLI class was loaded from; null when running from loose classes (tests, IDE). */
    fun thisJar(): Path? {
        val location = DaemonAutospawn::class.java.protectionDomain.codeSource.location ?: return null
        val path =
            runCatching { Path.of(location.toURI()) }.getOrNull()
                ?: return null
        return if (path.toString().endsWith(".jar")) path else null
    }

    /** Detached start: the child outlives this client; its output goes to [logFile], not the terminal. */
    private fun defaultSpawn(
        command: List<String>,
        logFile: Path,
    ): SpawnedChild {
        // Deliberately not waited for: the daemon outlives the client that started it.
        val process = startDetached(command, logFile, isWindows)
        return { if (process.isAlive) null else process.exitValue() }
    }
}

/** A started daemon process: answers its exit code once it has ended, null while it runs (gkrost/unidrive-cli#455). */
internal typealias SpawnedChild = () -> Int?

/**
 * The exit code of a daemon start refused for good: credentials it cannot sign in with, an IPC setup it could not
 * make owner-only, a vault that refuses to run locked. Restarting cannot change it, and the shipped units list the
 * code under SuccessExitStatus: a clean stop, not a restart.
 */
internal const val DAEMON_REFUSAL_EXIT: Int = 78

// How far back from the end of the spawn log logTail looks. Each spawn begins a fresh log and keeps the last one
// as `.previous` (DetachedSpawn.kt); only a failed rename has the child append to the older file. One start's
// output can still be long, so the error path reads the end of the file, not all of it.
private const val LOG_TAIL_WINDOW_BYTES = 64 * 1024

// How many of the start log's last lines are searched for the daemon's keyring line: it is among a start's first.
private const val KEYRING_LINE_LOOKBACK = 50

/** The longest line [logTail] shows; a longer one (a minified stack, a binary dump) keeps its end. */
private const val LOG_TAIL_LINE_MAX_CHARS = 500

/** The last [lines] lines of [logFile] for an error message, each indented; empty when the file cannot be read.
 *  Reads at most [LOG_TAIL_WINDOW_BYTES] from the end of the file, so the work and memory do not grow with the log. */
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
            // A window that starts mid-file begins inside a line: drop that fragment.
            val whole = if (start > 0) text.substringAfter('\n', "") else text
            whole.lines().dropLastWhile { it.isEmpty() }.takeLast(lines)
        }
    }.getOrDefault(emptyList())
        .joinToString("") { "\n    ${it.takeLast(LOG_TAIL_LINE_MAX_CHARS)}" }

/** The profile-name rule of the diagnostics file names: letters, digits, `-` and `_`, which is file-safe. */
private val FILE_SAFE_PROFILE = Regex("[A-Za-z0-9_-]+")

/** The profile's own OOM heap dump, `heap-<profile>.hprof`, under the profile-name rule of
 *  [DaemonAutospawn.gcLogFileName]. One FIXED file per profile: HotSpot does not overwrite an existing dump, so
 *  an OOM restart loop cannot stack a fresh ~2 GB hprof — which holds decrypted tokens — on every restart; the
 *  first dump stays for the operator to prune, and deleting it lets the next OOM dump again. The launchers build
 *  the same name (dist/launcher/unidrive.ps1.tmpl, unidrive.sh.tmpl). A pure name rule, so it sits beside
 *  [DaemonAutospawn] rather than in it: one function more in the object trips detekt's TooManyFunctions limit
 *  for objects (11). */
internal fun heapDumpFileName(profileName: String): String =
    if (FILE_SAFE_PROFILE.matches(profileName)) "heap-$profileName.hprof" else "heap-default.hprof"

/** The startup-cache flags for a JVM launched from [jar], the same choice the launcher templates make
 *  (dist/launcher/unidrive.ps1.tmpl, unidrive.sh.tmpl): the AOT cache of a bundled image wins when one
 *  lies beside the jar — and no coroutine-debug agent is armed, because the agent disables the cache and
 *  errors; else the dynamic CDS archive, and only when the jar's folder is writable, because an
 *  unwritable archive path makes the JVM exit 127 after an otherwise successful run (verified on JDK
 *  27). The -Xlog switches keep the first run's and a jar change's cache messages off stdout, which the
 *  client parses; the cds one carries the wildcard because a selector without it matches the exact tag
 *  set cds only, so the mismatch warning after a jar change (tag set cds,dynamic) escaped as "Unable to
 *  use shared archive" (verified on JDK 27). The deploy that replaces the jar deletes the stale caches
 *  beside it (dist/install.sh does): the JVM never regenerates an archive the changed jar rejected. A
 *  failed dump or map degrades to a run without a cache, never to a failed command.
 *  JDK 27 refuses the two caches in one JVM ("Option AOTCache cannot be used at the same time with ...
 *  SharedArchiveFile"), so exactly one of the two applies. Beside [DaemonAutospawn] for the same reason
 *  as [heapDumpFileName]: one function more in the object trips detekt's TooManyFunctions limit. */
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

// How long waitForDaemon waits: timeoutMs, or keyringMs and then timeoutMs once the started daemon waits for the keyring.
private class Wait(
    val timeoutMs: Long,
    val keyringMs: Long = 0,
)

// Null once a daemon serves; else the ended daemon's own exit code, or 1 when the wait ran out or none was started.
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
        // gkrost/unidrive-cli#455: a daemon that exits at once (credentials refused, profile lock held, IPC token files not writable)
        // will never bind: say so now, with its exit code and the log's tail, instead of waiting out the deadline.
        val exitCode = child?.invoke()
        if (exitCode != null) {
            // The daemon may have bound in its last moments before it ended: one more look settles that.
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

// The message of a daemon that ended before it served. A refusal for good ends with the daemon's own lines. They name
// a remedy only where a sign-in is missing: the last line then carries the sign-in hint, nothing follows it, and that
// remedy is the last line a unit's journal keeps. Every other refusal prints its reason alone, and there the
// front-end's advice follows the tail, as it does under any other exit code.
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

// The sidecar and the process table, read once more now that the wait is over. A daemon alive on the profile without
// serving is still starting or stopping; the timeout says so instead of reading as an absent daemon.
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
