package org.krost.unidrive.cli

import org.junit.Assume.assumeTrue
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * archive#142: auto-spawn of the daemon on the first client connection. The spawner probes before it
 * believes (a kill -9'd daemon leaves a stale socket file), builds `daemon run <profile>` for the
 * running java and jar, detaches, and waits for the socket; every failure degrades to the client's
 * own operator-facing error, never an exception out of [DaemonAutospawn.ensureDaemonRunning].
 */
class DaemonAutospawnTest {
    @Test
    fun `an authenticated daemon that never answers status is not ready`() =
        kotlinx.coroutines.runBlocking(kotlinx.coroutines.Dispatchers.IO) {
            val dir = TestScratch.directory("autospawn-silent")
            val socket = dir.resolve("daemon.sock")
            val auth = org.krost.unidrive.sync.IpcAuth.issue(dir, "p", "test")
            val server = org.krost.unidrive.sync.IpcServer(socketPath = socket, auth = auth)
            val serverJob = kotlinx.coroutines.Job()
            val serverScope = kotlinx.coroutines.CoroutineScope(coroutineContext + serverJob)
            server.registerHandler("daemon.status") { _, _ ->
                kotlinx.coroutines.delay(60_000)
                """{"ok":true}"""
            }
            try {
                server.start(serverScope)
                assertFalse(DaemonAutospawn.daemonAnswers("p", socket, dir, replyTimeoutMs = 100))
            } finally {
                server.close()
                serverJob.cancel()
                dir.toFile().deleteRecursively()
            }
        }

    @Test
    fun `a daemon that already answers is not spawned again`() {
        val spawnedCommands = mutableListOf<List<String>>()
        val ok =
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "p",
                configDir = TestScratch.directory("autospawn-alive"),
                probe = { _, _ -> true },
                locateJar = { error("a live daemon must not need the jar") },
                spawn = { command, _ ->
                    spawnedCommands.add(command)
                    null
                },
            )
        assertNull(ok)
        assertTrue(spawnedCommands.isEmpty(), "nothing is spawned over a live daemon")
    }

    @Test
    fun `a stopped daemon is spawned as java -jar daemon run profile and waited for`() {
        val tempDir = TestScratch.directory("autospawn-stopped")
        var spawnCalls = 0
        var seenCommand: List<String>? = null
        val ok =
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "work_mount",
                configDir = tempDir,
                probe = { name, _ ->
                    // Answers only after the first spawn: the probe is what the spawner waits on.
                    spawnCalls > 0 && name == "work_mount"
                },
                locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                spawn = { command, logFile ->
                    spawnCalls++
                    seenCommand = command
                    assertEquals(tempDir.resolve("daemon-spawn.log"), logFile, "the child's output goes under the profile's config folder")
                    null
                },
            )
        assertNull(ok, "the spawner reports a serving daemon once the probe turns true")
        assertEquals(1, spawnCalls)
        val command = seenCommand!!
        assertTrue(command[0].endsWith("java") || command[0].endsWith("java.exe"), "the child runs this JVM's java")
        assertEquals(
            Path.of("/opt/unidrive/unidrive.jar").toString(),
            command[command.indexOf("-jar") + 1],
            "the child runs this jar",
        )
        assertEquals(
            listOf("--config-dir", tempDir.toAbsolutePath().parent.toString(), "daemon", "run", "work_mount"),
            command.takeLast(5),
            "the daemon uses the client's configuration root",
        )
        assertTrue(command.contains("-Xmx2g"), "the child carries the heap cap (no UNIDRIVE_XMX in the test environment)")
        assertTrue(command.any { it.startsWith("-Xlog:gc*:file=") }, "the spawned child is always a daemon: the bounded GC log rides")
    }

    @Test
    fun `the spawned daemon carries the launchers' flag set from the single source`() {
        val jarDir = TestScratch.directory("autospawn-flags")
        val diag = TestScratch.directory("autospawn-flags-diag")
        Files.write(
            jarDir.resolve("jvm-flags.txt"),
            listOf(
                "# comment lines and blanks are skipped",
                "-Dstdout.encoding=UTF-8",
                "",
                "-XX:+ExitOnOutOfMemoryError # a trailing comment too",
            ),
        )
        val command =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = jarDir.resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-flags-config"),
                profileName = "p",
                env = { name -> if (name == "UNIDRIVE_DIAG_DIR") diag.toString() else null },
                props = { name ->
                    mapOf("user.language" to "de", "user.country" to "LU", "java.io.tmpdir" to "/tmp/x")[name]
                },
            )
        val sep = diag.fileSystem.separator
        val diagPath = diag.toString().removeSuffix(sep) + sep
        assertTrue(command.containsAll(listOf("-Dstdout.encoding=UTF-8", "-XX:+ExitOnOutOfMemoryError")), "the static flags come from jvm-flags.txt beside the jar")
        assertTrue(command.contains("-Duser.language=de"))
        assertTrue(command.contains("-Duser.country=LU"))
        assertTrue(command.contains("-Djdk.net.unixdomain.tmpdir=/tmp/x"))
        assertTrue(command.contains("-Djava.io.tmpdir=/tmp/x"), "#1667: the child measures its socket name against the parent's temp dir")
        assertTrue(command.contains("-XX:ErrorFile=${diagPath}hs_err_pid%p.log"), "fatal-crash logs are pinned into the diagnostics dir")
        assertTrue(command.none { it == "-XX:+HeapDumpOnOutOfMemoryError" || it.startsWith("-XX:HeapDumpPath=") }, "GHSA-2gr6: no heap dump unless asked for")
        assertTrue(command.contains("-Xlog:gc*:file=${diagPath}gc-p.log:time,uptime:filecount=5,filesize=10m"), "the GC log is the profile's own")
        assertTrue(command.contains("-XX:G1PeriodicGCInterval=300000"), "the spawned daemon returns idle heap after a burst (#1028 item 8)")
        assertEquals(
            org.krost.unidrive.io.Os.isLinux(),
            command.contains("-XX:TrimNativeHeapInterval=60000"),
            "the spawned daemon trims glibc's malloc arenas on Linux only (#1441)",
        )
        assertTrue(Files.isDirectory(diag), "the diagnostics dir exists before the child starts")
    }

    // GHSA-2gr6 (owner decision 2026-11-27): a dump holds the decrypted tokens, the vault passphrase and the X-tra master
    // key. UNIDRIVE_HEAP_DUMP=1 asks for it; then the dir is made owner-only and the dump is the profile's one fixed file.
    @Test
    fun `asked for, the spawned daemon dumps into its profile's fixed file in an owner-only dir`() {
        val diag = TestScratch.directory("autospawn-dump-diag")
        val sep = diag.fileSystem.separator
        val diagPath = diag.toString().removeSuffix(sep) + sep
        fun spawn(dump: String?) =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = TestScratch.directory("autospawn-dump-jar").resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-dump-config"),
                profileName = "p",
                env = { name -> mapOf("UNIDRIVE_DIAG_DIR" to diag.toString(), "UNIDRIVE_HEAP_DUMP" to dump)[name] },
                props = { null },
            )
        val asked = spawn("1")
        assertTrue(asked.contains("-XX:+HeapDumpOnOutOfMemoryError"), "$asked")
        assertTrue(asked.contains("-XX:HeapDumpPath=${diagPath}heap-p.hprof"), "the profile's own fixed file: HotSpot does not overwrite it")
        assertTrue(spawn("yes").none { it == "-XX:+HeapDumpOnOutOfMemoryError" }, "only \"1\" asks")
    }

    @Test
    fun `heap dumps older than seven days are deleted at the next spawn`() {
        val diag = TestScratch.directory("autospawn-prune")
        val now = java.time.Instant.parse("2026-12-03T12:00:00Z")
        fun file(name: String, daysOld: Long) =
            Files.writeString(diag.resolve(name), "x").also {
                Files.setLastModifiedTime(it, java.nio.file.attribute.FileTime.from(now.minus(java.time.Duration.ofDays(daysOld))))
            }
        val old = file("heap-p.hprof", 8)
        val legacy = file("java_pid4711.hprof", 30)
        val recent = file("heap-q.hprof", 2)
        val gc = file("gc-p.log", 30)
        HeapDumpPolicy.prune(diag, now)
        assertFalse(Files.exists(old))
        assertFalse(Files.exists(legacy))
        assertTrue(Files.exists(recent))
        assertTrue(Files.exists(gc), "only .hprof files")
    }

    // gkrost/unidrive-cli#522: the spawned daemon gets the JFR vault redaction like the launcher's JVM, but
    // only on Java 27+: Java 25 and 26 reject the redact-key option and the daemon would not start.
    @Test
    fun `the daemon child gets the JFR vault redact key only on Java 27 or newer`() {
        val diag = TestScratch.directory("autospawn-jfr-diag")

        fun command(javaFeature: Int): List<String> =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = TestScratch.directory("autospawn-jfr").resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-jfr-config"),
                profileName = "p",
                env = { name -> if (name == "UNIDRIVE_DIAG_DIR") diag.toString() else null },
                props = { name -> if (name == "java.specification.version") javaFeature.toString() else null },
                windows = false,
            )
        val flag = "-XX:FlightRecorderOptions=redact-key=+*pass*"
        for (feature in listOf(25, 26)) assertTrue(flag !in command(feature), "Java $feature rejects the option")
        for (feature in listOf(27, 28)) {
            val args = command(feature)
            assertTrue(flag in args, "Java $feature supports it")
            assertTrue(args.indexOf(flag) < args.indexOf("-jar"), "a JVM option goes before -jar")
        }
    }

    // Two daemons (one per profile) on one machine must not share a GC log: the second JVM cannot
    // rotate a file the first one holds open ("Could not rename log file ... Permission denied").
    @Test
    fun `two profiles give two different GC log paths`() {
        val diag = TestScratch.directory("autospawn-gc-diag")
        fun gcFlag(profile: String): String =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = TestScratch.directory("autospawn-gc").resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-gc-config"),
                profileName = profile,
                env = { name -> if (name == "UNIDRIVE_DIAG_DIR") diag.toString() else null },
                props = { null },
            ).single { it.startsWith("-Xlog:gc*:file=") }
        val sep = diag.fileSystem.separator
        val diagPath = diag.toString().removeSuffix(sep) + sep
        assertEquals("-Xlog:gc*:file=${diagPath}gc-a.log:time,uptime:filecount=5,filesize=10m", gcFlag("a"))
        assertEquals("-Xlog:gc*:file=${diagPath}gc-b.log:time,uptime:filecount=5,filesize=10m", gcFlag("b"))
    }

    @Test
    fun `the GC log file name is the profile's, and a name that is not file-safe gives the default one`() {
        assertEquals("gc-work_mount-2.log", DaemonAutospawn.gcLogFileName("work_mount-2"))
        for (bad in listOf("", "a b", "../x", "a:b", "a\\b")) {
            assertEquals("gc-default.log", DaemonAutospawn.gcLogFileName(bad), "'$bad' is never put into the file name")
        }
    }

    // One FIXED dump file per profile: HotSpot does not overwrite an existing dump, so an OOM restart
    // loop cannot stack a fresh ~2 GB hprof on every restart. A name that is not file-safe gives the
    // default one, as with the GC log.
    @Test
    fun `the heap dump file name is the profile's, and a name that is not file-safe gives the default one`() {
        assertEquals("heap-work_mount-2.hprof", heapDumpFileName("work_mount-2"))
        for (bad in listOf("", "a b", "../x", "a:b", "a\\b")) {
            assertEquals("heap-default.hprof", heapDumpFileName(bad), "'$bad' is never put into the file name")
        }
    }

    @Test
    fun `UNIDRIVE_XMX and UNIDRIVE_LOCALE steer the spawned daemon`() {
        val diag = TestScratch.directory("autospawn-env-diag")
        val command =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = TestScratch.directory("autospawn-env").resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-env-config"),
                profileName = "p",
                env = { name ->
                    mapOf("UNIDRIVE_XMX" to "4g", "UNIDRIVE_LOCALE" to "de_lu", "UNIDRIVE_DIAG_DIR" to diag.toString())[name]
                },
                props = { name -> if (name == "java.io.tmpdir") "/t" else null },
            )
        assertTrue(command.contains("-Xmx4g"))
        assertTrue(command.contains("-Duser.language=de"))
        assertTrue(command.contains("-Duser.country=LU"), "UNIDRIVE_LOCALE's country part lands upper-cased")
        assertTrue(command.contains("-Djdk.net.unixdomain.tmpdir=/t"))
    }

    @Test
    fun `the spawned daemon passes the coroutine debug agent with a colon`() {
        val jarDir = TestScratch.directory("autospawn-agent")
        val diagDir = TestScratch.directory("autospawn-agent-diag")
        val agentJar = jarDir.resolve("${CoroutineDebug.AGENT_JAR_PREFIX}test.jar")
        Files.createFile(agentJar)
        val command =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = jarDir.resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-agent-config"),
                profileName = "p",
                env = { name ->
                    when (name) {
                        CoroutineDebug.ENV_FLAG -> "1"
                        "UNIDRIVE_DIAG_DIR" -> diagDir.toString()
                        else -> null
                    }
                },
                props = { null },
            )

        assertTrue(command.contains("-javaagent:$agentJar"))
        assertFalse(command.any { it.startsWith("-javaagent=") })
    }

    @Test
    fun `a jar without a sibling jvm-flags txt still spawns the heap and diagnostics flags`() {
        val diag = TestScratch.directory("autospawn-nostatic-diag")
        val command =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = TestScratch.directory("autospawn-nostatic").resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-nostatic-config"),
                profileName = "p",
                env = { name -> if (name == "UNIDRIVE_DIAG_DIR") diag.toString() else null },
                props = { null },
            )
        assertFalse(command.any { it.startsWith("-Dstdout.encoding") }, "no static flags without the file")
        assertTrue(command.contains("-Xmx2g"))
        assertTrue(command.any { it.startsWith("-XX:ErrorFile=") })
        assertTrue(command.none { it.startsWith("-XX:HeapDumpPath=") }, "no heap dump unless asked for (GHSA-2gr6)")
        assertTrue(command.any { it.startsWith("-Xlog:gc*:file=") })
    }

    // gkrost/unidrive-cli#572: the spawned daemon carries the startup cache like the launcher's JVM does.
    // The AOT cache of a bundled image wins when one lies beside the jar; JDK 27 refuses the AOT cache and
    // the dynamic CDS archive in one JVM, so exactly one of the two may be on the command line.
    @Test
    fun `the spawned daemon gets the AOT cache when one lies beside the jar`() {
        val jarDir = TestScratch.directory("autospawn-aot")
        Files.createFile(jarDir.resolve("unidrive.aot"))
        val diag = TestScratch.directory("autospawn-aot-diag")
        val command =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = jarDir.resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-aot-config"),
                profileName = "p",
                env = { name -> if (name == "UNIDRIVE_DIAG_DIR") diag.toString() else null },
                props = { null },
            )
        assertTrue(command.contains("-XX:AOTCache=${jarDir.resolve("unidrive.aot")}"), "the cache beside the jar: $command")
        assertTrue(command.contains("-Xlog:aot=off"), "a stale cache prints to stdout, which the client parses: $command")
        assertTrue(
            command.none { it.startsWith("-XX:+AutoCreateSharedArchive") || it.startsWith("-XX:SharedArchiveFile=") },
            "no CDS archive beside the AOT cache: $command",
        )
        assertTrue(command.indexOf("-XX:AOTCache=${jarDir.resolve("unidrive.aot")}") < command.indexOf("-jar"), "a JVM option goes before -jar: $command")
    }

    @Test
    fun `the spawned daemon falls back to the dynamic CDS archive when the jar's folder is writable`() {
        val jarDir = TestScratch.directory("autospawn-cds")
        val diag = TestScratch.directory("autospawn-cds-diag")
        val command =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = jarDir.resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-cds-config"),
                profileName = "p",
                env = { name -> if (name == "UNIDRIVE_DIAG_DIR") diag.toString() else null },
                props = { null },
            )
        assertTrue(command.contains("-XX:+AutoCreateSharedArchive"), "the dump-and-map archive: $command")
        assertTrue(command.contains("-XX:SharedArchiveFile=${jarDir.resolve("unidrive.jsa")}"), "a per-install stable path: $command")
        assertTrue(command.contains("-Xlog:cds*=off"), "the first run's CDS messages stay off stdout: $command")
    }

    @Test
    fun `the armed coroutine agent keeps the daemon off the AOT cache but not off the CDS archive`() {
        val jarDir = TestScratch.directory("autospawn-agent-aot")
        Files.createFile(jarDir.resolve("unidrive.aot"))
        Files.createFile(jarDir.resolve("${CoroutineDebug.AGENT_JAR_PREFIX}test.jar"))
        val diag = TestScratch.directory("autospawn-agent-aot-diag")
        val command =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = jarDir.resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-agent-aot-config"),
                profileName = "p",
                env = { name ->
                    when (name) {
                        CoroutineDebug.ENV_FLAG -> "1"
                        "UNIDRIVE_DIAG_DIR" -> diag.toString()
                        else -> null
                    }
                },
                props = { null },
            )
        assertTrue(command.any { it.startsWith("-javaagent:") }, "the agent is armed: $command")
        assertTrue(command.none { it.startsWith("-XX:AOTCache=") }, "the agent disables the cache and errors: $command")
        assertTrue(command.contains("-XX:+AutoCreateSharedArchive"), "the CDS archive still applies: $command")
    }

    @Test
    fun `a jar whose folder does not exist gets no startup cache flags`() {
        val diag = TestScratch.directory("autospawn-nodir-diag")
        val command =
            DaemonAutospawn.spawnCommand(
                javaBin = Path.of("java"),
                jar = TestScratch.directory("autospawn-nodir").resolve("gone").resolve("unidrive.jar"),
                configRoot = TestScratch.directory("autospawn-nodir-config"),
                profileName = "p",
                env = { name -> if (name == "UNIDRIVE_DIAG_DIR") diag.toString() else null },
                props = { null },
            )
        assertTrue(
            command.none {
                it.startsWith("-XX:AOTCache=") || it.startsWith("-XX:+AutoCreateSharedArchive") ||
                    it.startsWith("-XX:SharedArchiveFile=")
            },
            "an unwritable archive path makes the JVM exit 127 after a successful run: $command",
        )
    }

    @Test
    fun `the default diagnostics dir sits under the OS data root`() {
        val home = TestScratch.directory("autospawn-diaghome")
        val nothing: (String) -> String? = { null }
        val homeProps: (String) -> String? = { name -> if (name == "user.home") home.toString() else null }
        assertEquals(
            home.resolve(".local/share/unidrive/diagnostics"),
            DaemonAutospawn.diagDir(nothing, homeProps, windows = false),
            "Linux: under ~/.local/share/unidrive, the daemon's own data root",
        )
        assertEquals(
            home.resolve("unidrive/diagnostics"),
            DaemonAutospawn.diagDir({ name -> if (name == "LOCALAPPDATA") home.toString() else null }, homeProps, windows = true),
            "Windows: under %LOCALAPPDATA%\\unidrive — Local, never the Roaming data root",
        )
        assertEquals(
            home.resolve("AppData/Local/unidrive/diagnostics"),
            DaemonAutospawn.diagDir(nothing, homeProps, windows = true),
            "Windows without LOCALAPPDATA falls back to the profile's own AppData\\Local",
        )
    }

    @Test
    fun `a daemon that never comes up reports failure without throwing`() {
        val ok =
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "p",
                configDir = TestScratch.directory("autospawn-never"),
                waitTimeoutMs = 400,
                probe = { _, _ -> false },
                locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                spawn = { _, _ -> null /* a daemon that starts but never binds */ },
            )
        assertEquals(1, ok, "the timeout is reported as a failure, to the caller's own error path")
    }

    @Test
    fun `a failed spawn degrades to the spawner's failure code`() {
        val exit =
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "p",
                configDir = TestScratch.directory("autospawn-fail"),
                probe = { _, _ -> false },
                locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                spawn = { _, _ -> throw IOException("disk full") },
            )
        assertEquals(1, exit, "a spawn that throws hands back 1, the code of no daemon")
    }

    @Test
    fun `without a jar nothing is spawned and the failure is reported`() {
        val ok =
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "p",
                configDir = TestScratch.directory("autospawn-nojar"),
                probe = { _, _ -> false },
                locateJar = { null },
                spawn = { _, _ -> error("nothing can be spawned without a jar") },
            )
        assertEquals(1, ok)
    }

    // gkrost/unidrive-cli#455: a daemon that exits at once is reported with its exit code and the log's tail, not after the full wait.
    @Test
    fun `a daemon that exits at once is reported at once with its exit code and the log tail`() {
        val dir = TestScratch.directory("autospawn-exits")
        Files.writeString(dir.resolve("daemon-spawn.log"), "line one\nrefused: no credentials\n")
        val started = System.currentTimeMillis()
        val ok =
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "p",
                configDir = dir,
                waitTimeoutMs = 30_000,
                probe = { _, _ -> false },
                locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                spawn = { _, _ -> { 78 } },
            )
        assertEquals(78, ok, "the caller gets the daemon's own exit code")
        assertTrue(System.currentTimeMillis() - started < 10_000, "the wait does not run to its deadline")
        assertEquals("\n    line one\n    refused: no credentials", logTail(dir.resolve("daemon-spawn.log")))
    }

    // The caller acts on the code: 78 is the refusal for good that the mount unit counts as a clean stop, 75 the one
    // it restarts, 65 a corrupt state database. Each comes back as itself.
    @Test
    fun `a daemon that ended is handed back with its own exit code`() {
        for (code in listOf(78, 75, 65)) {
            val exit =
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = "p",
                    configDir = TestScratch.directory("autospawn-exit-$code"),
                    probe = { _, _ -> false },
                    locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                    spawn = { _, _ -> { code } },
                )
            assertEquals(code, exit)
        }
    }

    // The spawner's messages go to stderr; these tests read them back.
    private fun capturingErr(body: () -> Unit): String {
        val buffer = java.io.ByteArrayOutputStream()
        val previous = System.err
        System.setErr(java.io.PrintStream(buffer, true))
        try {
            body()
        } finally {
            System.setErr(previous)
        }
        return buffer.toString()
    }

    // A start that ends with a refusal for good (exit 78) cannot be fixed by a restart: the daemon's own line names
    // the remedy, so it is the last line a unit's journal keeps — not the generic advice that sat below it.
    @Test
    fun `a daemon refused with exit 78 has its remedy line last, not the generic restart advice`() {
        val dir = TestScratch.directory("autospawn-refusal-78")
        Files.writeString(
            dir.resolve("daemon-spawn.log"),
            "Error: unidrive daemon: auth_required: profile 'p' needs a sign-in. Sign in again: unidrive -p p auth\n",
        )
        val message =
            capturingErr {
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = "p",
                    configDir = dir,
                    waitTimeoutMs = 30_000,
                    probe = { _, _ -> false },
                    locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                    spawn = { _, _ -> { 78 } },
                )
            }
        val lastLine = message.trim().lines().last()
        assertTrue("Sign in again" in lastLine, "the daemon's own remedy must end the message: $message")
    }

    // The same code, another shape: an IPC startup refusal prints its reason alone, with no remedy, so the front-end's
    // advice must not be dropped below it.
    @Test
    fun `a daemon refused by its IPC startup keeps a remedy after its reason`() {
        val dir = TestScratch.directory("autospawn-refusal-ipc")
        Files.writeString(
            dir.resolve("daemon-spawn.log"),
            "IPC startup refused: the profile folder cannot be restricted to the current user (…): /cfg/p\n",
        )
        val message =
            capturingErr {
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = "p",
                    configDir = dir,
                    waitTimeoutMs = 30_000,
                    probe = { _, _ -> false },
                    locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                    spawn = { _, _ -> { 78 } },
                )
            }
        val lines = message.trim().lines()
        assertTrue(lines.any { it.trim().startsWith("IPC startup refused:") }, "the reason is shown: $message")
        assertTrue(lines.last().contains("unidrive -p p daemon run"), "a reason with no remedy keeps the front-end's advice: $message")
    }

    // The other shapes of a 78 print their reason alone: a vault that will not run locked, an authentication that
    // failed, a setting the start rejects. None names a remedy, so the front-end's advice stays under each of them.
    @Test
    fun `a refused daemon whose last line is no sign-in refusal keeps the advice`() {
        val tails =
            listOf(
                "Error: vault.enc exists but no passphrase is available (no source answers).\n" +
                    "[general] require_vault is set: refusing to run locked (exit 78).\n",
                "unidrive daemon: authentication failed for profile 'p': the refresh token was revoked\n",
                "Error: [general] require_presence takes off, on or strict (got 'maybe')\n",
                // The reason token alone is no remedy: a provider's auth_required message that names no sign-in.
                "unidrive daemon: authentication failed for profile 'p': auth_required: the session was revoked\n",
            )
        for (tail in tails) {
            val dir = TestScratch.directory("autospawn-refusal-noremedy")
            Files.writeString(dir.resolve("daemon-spawn.log"), tail)
            val message =
                capturingErr {
                    DaemonAutospawn.ensureDaemonRunning(
                        profileName = "p",
                        configDir = dir,
                        waitTimeoutMs = 30_000,
                        probe = { _, _ -> false },
                        locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                        spawn = { _, _ -> { 78 } },
                    )
                }
            assertTrue("refused to start (exit code 78)" in message, message)
            assertTrue(
                message.trim().lines().last().contains("unidrive -p p daemon run"),
                "a reason with no remedy keeps the front-end's advice: $message",
            )
        }
    }

    // The other case with no remedy of the daemon's own: its output cannot be read.
    @Test
    fun `a refused daemon whose output cannot be read keeps the advice`() {
        val message =
            capturingErr {
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = "p",
                    configDir = TestScratch.directory("autospawn-refusal-nolog"),
                    waitTimeoutMs = 30_000,
                    probe = { _, _ -> false },
                    locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                    spawn = { _, _ -> { 78 } },
                )
            }
        assertTrue("refused to start (exit code 78)" in message, message)
        assertTrue(message.trim().lines().last().contains("unidrive -p p daemon run"), "nothing names a remedy: the advice stays: $message")
    }

    // A slow start's timeout is what the operator reads: without the spawn log's tail it names the file but not the
    // reason sitting in it.
    @Test
    fun `a daemon that does not come up in time is reported with the tail of its output`() {
        val dir = TestScratch.directory("autospawn-timeout-tail")
        Files.writeString(dir.resolve("daemon-spawn.log"), "boot line\nError: unidrive daemon: auth_required: needs a sign-in\n")
        val message =
            capturingErr {
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = "p",
                    configDir = dir,
                    waitTimeoutMs = 400,
                    probe = { _, _ -> false },
                    locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                    spawn = { _, _ -> null },
                )
            }
        assertTrue("did not come up within" in message, message)
        assertTrue("needs a sign-in" in message, "the timeout must carry the log's tail: $message")
    }

    // A daemon that holds the profile without serving is still starting or stopping: the timeout must not read as
    // an absent daemon, which is what the co-daemon's exit message claims below it.
    @Test
    fun `a timeout while a live holder keeps the profile says so instead of claiming nothing runs`() {
        val message =
            withLock(DaemonLockCheck.Running(4242)) {
                capturingErr {
                    DaemonAutospawn.ensureDaemonRunning(
                        profileName = "p",
                        configDir = TestScratch.directory("autospawn-timeout-holder"),
                        waitTimeoutMs = 400,
                        probe = { _, _ -> false },
                        locateJar = { error("nothing is spawned over a live holder") },
                        spawn = { _, _ -> error("nothing is spawned over a live holder") },
                    )
                }
            }
        assertTrue("did not come up within" in message, message)
        assertTrue("pid 4242" in message, "the timeout must name the holder: $message")
        assertTrue("holds the profile" in message, message)
    }

    // The other side: with nobody holding the profile the timeout names nobody.
    @Test
    fun `a timeout with no live holder names none`() {
        val message =
            capturingErr {
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = "p",
                    configDir = TestScratch.directory("autospawn-timeout-noholder"),
                    waitTimeoutMs = 400,
                    probe = { _, _ -> false },
                    locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                    spawn = { _, _ -> null },
                )
            }
        assertTrue("did not come up within" in message, message)
        assertFalse("holds the profile" in message, "no holder, no holder line: $message")
    }

    @Test
    fun `a child that is still running does not end the wait early`() {
        var polls = 0
        val ok =
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "p",
                configDir = TestScratch.directory("autospawn-slow"),
                waitTimeoutMs = 5_000,
                probe = { _, _ -> ++polls > 3 },
                locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                spawn = { _, _ -> { null } },
            )
        assertNull(ok)
    }

    // gkrost/unidrive-cli#1449: a daemon start that cannot reach the user keyring waits for it, up to 10 min, and says
    // so in its start log. A caller that asked for the keyring wait believes that line and waits with it, past its own
    // timeout; before, the mount gave up after 60 s and its unit killed the waiting daemon. Here the usual timeout is
    // 300 ms and the daemon serves after about 1.4 s.
    @Test
    fun `a spawned daemon that says it waits for the keyring is waited for past the usual timeout`() {
        var probes = 0
        val exit =
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "p",
                configDir = TestScratch.directory("autospawn-keyring-wait"),
                waitTimeoutMs = 300,
                keyringWaitMs = 10_000,
                probe = { _, _ -> ++probes > 8 },
                locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                spawn = keyringWaitingDaemon("p"),
            )
        assertNull(exit, "the daemon came up after its keyring wait and is mounted")
    }

    // The wait is silent for minutes: one line says what it is for, once, and how long it may last.
    @Test
    fun `the keyring wait is announced once with its length`() {
        var probes = 0
        val message =
            capturingErr {
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = "p",
                    configDir = TestScratch.directory("autospawn-keyring-line"),
                    waitTimeoutMs = 300,
                    keyringWaitMs = 10 * 60_000L,
                    probe = { _, _ -> ++probes > 8 },
                    locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                    spawn = keyringWaitingDaemon("p"),
                )
            }
        val line = "unidrive: the daemon for profile 'p' is waiting for the user keyring; waiting up to 10 min with it ..."
        assertEquals(1, message.lines().count { it == line }, message)
    }

    // A keyring that stays locked runs the wait out. The timeout then names the time the caller waited, not the usual
    // timeout it began with.
    @Test
    fun `a keyring wait that runs out is reported with the time it took`() {
        val message =
            capturingErr {
                val exit =
                    DaemonAutospawn.ensureDaemonRunning(
                        profileName = "p",
                        configDir = TestScratch.directory("autospawn-keyring-runs-out"),
                        waitTimeoutMs = 300,
                        keyringWaitMs = 2_000,
                        probe = { _, _ -> false },
                        locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                        spawn = keyringWaitingDaemon("p"),
                    )
                assertEquals(1, exit)
            }
        assertTrue("did not come up within 2 s" in message, message)
    }

    // The longer wait is the keyring's alone: a daemon that is slow for any other reason keeps the usual timeout, and
    // no line claims a keyring wait that is not going on.
    @Test
    fun `a slow daemon that does not wait for the keyring keeps the usual timeout`() {
        val message =
            capturingErr {
                val exit =
                    DaemonAutospawn.ensureDaemonRunning(
                        profileName = "p",
                        configDir = TestScratch.directory("autospawn-slow-other"),
                        waitTimeoutMs = 300,
                        keyringWaitMs = 10_000,
                        probe = { _, _ -> false },
                        locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                        spawn = { _, log ->
                            Files.writeString(log, "unidrive daemon: compacting state.db\n")
                            ({ null })
                        },
                    )
                assertEquals(1, exit)
            }
        assertTrue("did not come up within 0 s" in message, message)
        assertFalse("keyring" in message, message)
    }

    // A caller that did not ask for the keyring wait (refresh) keeps its own timeout, whatever the daemon says.
    @Test
    fun `a caller that asks for no keyring wait keeps its timeout while the daemon waits for the keyring`() {
        val message =
            capturingErr {
                val exit =
                    DaemonAutospawn.ensureDaemonRunning(
                        profileName = "p",
                        configDir = TestScratch.directory("autospawn-no-wait"),
                        waitTimeoutMs = 300,
                        probe = { _, _ -> false },
                        locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                        spawn = keyringWaitingDaemon("p"),
                    )
                assertEquals(1, exit)
            }
        assertTrue("did not come up within 0 s" in message, message)
        assertFalse("is waiting for the user keyring" in message, message)
    }

    // Only the log of the daemon this call started is read: it was begun fresh at the spawn. A live holder this call
    // did not start may have its output elsewhere (a unit's journal), and the file can hold an earlier start's line.
    @Test
    fun `a keyring line this call's own daemon did not print is not believed`() {
        val dir = TestScratch.directory("autospawn-stale-line")
        Files.writeString(dir.resolve("daemon-spawn.log"), daemonKeyringWaitLine("p") + "\n")
        val message =
            withLock(DaemonLockCheck.Running(4242)) {
                capturingErr {
                    val exit =
                        DaemonAutospawn.ensureDaemonRunning(
                            profileName = "p",
                            configDir = dir,
                            waitTimeoutMs = 300,
                            keyringWaitMs = 10_000,
                            probe = { _, _ -> false },
                            locateJar = { error("nothing is spawned over a live holder") },
                            spawn = { _, _ -> error("nothing is spawned over a live holder") },
                        )
                    assertEquals(1, exit)
                }
            }
        assertTrue("did not come up within 0 s" in message, message)
        assertFalse("is waiting for the user keyring" in message, message)
    }

    // A started daemon that prints its keyring line into the start log, as the daemon's credential gate does, and runs on.
    private fun keyringWaitingDaemon(profileName: String): (List<String>, Path) -> SpawnedChild? =
        { _, log ->
            Files.writeString(log, "boot\n" + daemonKeyringWaitLine(profileName) + "\n")
            ({ null })
        }

    // gkrost/unidrive-cli#455: the spawned daemon does not die with the client's terminal.
    @Test
    fun `off Windows the daemon starts under setsid when there is one, otherwise as before`() {
        val command = listOf("java", "-jar", "unidrive.jar", "daemon", "run", "p")
        assertEquals(
            listOf(Path.of("/usr/bin/setsid").toString()) + command,
            detachedCommand(command, windows = false) { Path.of("/usr/bin/setsid") },
        )
        assertEquals(command, detachedCommand(command, windows = false) { null }, "no setsid: unchanged")
        assertEquals(command, detachedCommand(command, windows = true) { error("not asked on Windows") })
    }

    @Test
    fun `the detached child's stdin is the null device on every platform`() {
        assertEquals(java.io.File("NUL"), nullDevice(windows = true))
        assertEquals(java.io.File("/dev/null"), nullDevice(windows = false))
    }

    @Test
    fun `on Windows a detached child that reads stdin sees the end of input at once`() {
        assumeTrue("Windows only", System.getProperty("os.name").orEmpty().startsWith("Windows"))
        val dir = TestScratch.directory("autospawn-detach-win")
        // `sort` reads stdin to its end: with a pipe or an inherited console it would wait for input and never exit.
        val child = startDetached(listOf("cmd", "/c", "sort"), dir.resolve("spawn.log"))
        try {
            assertTrue(child.waitFor(10, java.util.concurrent.TimeUnit.SECONDS), "stdin is the null device: the read ends at once")
        } finally {
            child.destroyForcibly()
        }
    }

    @Test
    fun `a detached child runs in a session of its own, is the started process itself and reads no terminal`() {
        assumeTrue("Linux: the session id is read from /proc", Files.isReadable(Path.of("/proc/self/stat")))
        assumeTrue("setsid (util-linux) is installed", listOf("/usr/bin/setsid", "/bin/setsid").any { Files.isExecutable(Path.of(it)) })
        val dir = TestScratch.directory("autospawn-detach")
        val child = startDetached(listOf("sh", "-c", "read x; echo read=\$x; exec sleep 30"), dir.resolve("spawn.log"))
        try {
            // setsid execs the command in the started process: the pid becomes the shell, then sleep.
            val stat = Path.of("/proc/${child.pid()}/stat")
            val deadline = System.currentTimeMillis() + 10_000
            while (!Files.readString(Path.of("/proc/${child.pid()}/cmdline")).startsWith("sleep")) {
                check(child.isAlive && System.currentTimeMillis() < deadline) { "the child did not reach sleep: ${Files.readString(dir.resolve("spawn.log"))}" }
                Thread.sleep(20)
            }
            assertTrue(child.isAlive, "the started process is the command, not a setsid that forked and left")
            assertTrue(sessionOf(stat) != sessionOf(Path.of("/proc/self/stat")), "a session of its own")
            assertEquals(child.pid(), sessionOf(stat), "the child leads its session")
            assertEquals("read=\n", Files.readString(dir.resolve("spawn.log")), "stdin is the null device")
        } finally {
            child.destroyForcibly()
        }
    }

    // Field 6 of /proc/<pid>/stat; the command name (field 2) is in parentheses and may hold spaces.
    private fun sessionOf(stat: Path): Long =
        Files.readString(stat).substringAfterLast(')').trim().split(' ')[3].toLong()

    @Test
    fun `a detached start preserves the previous console log and puts the new one in its place`() {
        assumeTrue("the shell this test drives is installed", Files.isExecutable(Path.of("/bin/sh")))
        val dir = TestScratch.directory("autospawn-console-rotate")
        val log = dir.resolve("spawn.log")
        Files.writeString(log, "the previous run's output\n")
        val first = startDetached(listOf("sh", "-c", "echo new-run"), log)
        assertTrue(first.waitFor(10, java.util.concurrent.TimeUnit.SECONDS), "the first child ended")
        assertEquals("the previous run's output\n", Files.readString(dir.resolve("spawn.log.previous")), "the previous console log survives")
        assertEquals("new-run\n", Files.readString(log), "the new log is where the old code put it")
        // A second start: two generations of previous console log are kept.
        val second = startDetached(listOf("sh", "-c", "echo second-run"), log)
        assertTrue(second.waitFor(10, java.util.concurrent.TimeUnit.SECONDS), "the second child ended")
        assertEquals("new-run\n", Files.readString(dir.resolve("spawn.log.previous")))
        assertEquals("the previous run's output\n", Files.readString(dir.resolve("spawn.log.previous.2")), "a second generation is kept (#1455)")
        assertEquals("second-run\n", Files.readString(log))
    }

    @Test
    fun `a detached start with no console log yet creates no previous one`() {
        assumeTrue("the shell this test drives is installed", Files.isExecutable(Path.of("/bin/sh")))
        val dir = TestScratch.directory("autospawn-console-first")
        val log = dir.resolve("spawn.log")
        val child = startDetached(listOf("sh", "-c", "echo first-run"), log)
        assertTrue(child.waitFor(10, java.util.concurrent.TimeUnit.SECONDS), "the child ended")
        assertFalse(Files.exists(dir.resolve("spawn.log.previous")))
        assertEquals("first-run\n", Files.readString(log))
    }

    @Test
    fun `logTail of a missing file is empty`() {
        assertEquals("", logTail(Path.of("no-such-dir", "no.log")))
    }

    @Test
    fun `logTail of a large log returns the last lines from a bounded read`() {
        val log = TestScratch.directory("autospawn-tail").resolve("daemon-spawn.log")
        // 48 MB of history before the lines that matter (the review's reproduction: it exhausted a 64 MB heap).
        Files.newOutputStream(log).use { out ->
            val filler = ("x".repeat(99) + "\n").toByteArray()
            repeat(500_000) { out.write(filler) }
            out.write("one\ntwo\nthree\nfour\nfive\nsix\nseven\n".toByteArray())
        }
        assertEquals("\n    three\n    four\n    five\n    six\n    seven", logTail(log))
    }

    @Test
    fun `logTail handles CRLF and a single line longer than the window`() {
        val dir = TestScratch.directory("autospawn-tail-short")
        val short = dir.resolve("short.log")
        Files.writeString(short, "a\r\nb\r\n")
        assertEquals("\n    a\n    b", logTail(short))
        val longLine = dir.resolve("long.log")
        // A single huge line: the window starts inside it, so there is no whole line to show.
        Files.writeString(longLine, "y".repeat(200_000))
        assertEquals("", logTail(longLine))
    }

    @Test
    fun `logTail caps a very long line to its end`() {
        val log = TestScratch.directory("autospawn-tail-cap").resolve("daemon-spawn.log")
        Files.writeString(log, "z".repeat(5_000) + "END\n")
        assertEquals("\n    " + "z".repeat(497) + "END", logTail(log))
    }

    @Test
    fun `thisJar names a jar or nothing`() {
        // In the test suite the classes are loose, so both outcomes are legal; the pinned contract is
        // that a non-null answer is always a .jar (the spawner's -jar argument needs exactly that).
        DaemonAutospawn.thisJar()?.let { assertTrue(it.toString().endsWith(".jar")) }
    }

    // An antivirus that scans HTTPS signs with a root only the Windows store trusts, which the JVM's
    // own cacerts does not hold (PKIX path building failed). The daemon a command autospawns takes the Windows store, exactly
    // as the PowerShell launcher does; the Linux and macOS launchers read jvm-flags.txt, where Windows-ROOT does not exist.
    private fun spawn(
        windows: Boolean,
        env: Map<String, String> = emptyMap(),
    ): List<String> {
        val diag = TestScratch.directory("autospawn-trust-diag")
        return DaemonAutospawn.spawnCommand(
            javaBin = Path.of("java"),
            jar = TestScratch.directory("autospawn-trust-jar").resolve("unidrive.jar"),
            configRoot = TestScratch.directory("autospawn-trust-config"),
            profileName = "p",
            env = { name -> (env + ("UNIDRIVE_DIAG_DIR" to diag.toString()))[name] },
            props = { null },
            windows = windows,
        )
    }

    @Test
    fun `on Windows the spawned daemon trusts the Windows certificate store, as one pair before the jar`() {
        val command = spawn(windows = true)
        val pair = listOf("-Djavax.net.ssl.trustStoreType=Windows-ROOT", "-Djavax.net.ssl.trustStore=NONE")
        assertEquals(1, command.count { it == pair[0] }, command.toString())
        assertEquals(1, command.count { it == pair[1] }, command.toString())
        assertTrue(command.indexOf(pair[0]) < command.indexOf("-jar") && command.indexOf(pair[1]) < command.indexOf("-jar"), command.toString())
    }

    @Test
    fun `off Windows the spawned daemon gets no trust store flag`() {
        assertTrue(spawn(windows = false).none { it.contains("javax.net.ssl.trustStore") })
    }

    @Test
    fun `a trust store the user set in the JVM option variables replaces the whole Windows default`() {
        for (variable in listOf("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS")) {
            val command = spawn(windows = true, env = mapOf(variable to "-Xshare:auto -Djavax.net.ssl.trustStore=C:/corp/roots.jks"))
            assertTrue(command.none { it.contains("javax.net.ssl.trustStore") }, "$variable: $command")
        }
        val unrelated = spawn(windows = true, env = mapOf("JAVA_TOOL_OPTIONS" to "-Xshare:auto"))
        assertTrue("-Djavax.net.ssl.trustStoreType=Windows-ROOT" in unrelated, unrelated.toString())
    }

    // gkrost/unidrive-cli#442: the probe reads the reply; a host that answers an error is not a daemon.
    @Test
    fun `a host that answers unknown_verb is not a daemon`() {
        FakeIpcDaemon().on("daemon.status") { _, _ -> """{"ok":false,"error":"unknown_verb"}""" }.start().use { daemon ->
            assertFalse(DaemonAutospawn.daemonAnswers("fake_profile", daemon.endpoint.socketPath, daemon.endpoint.tokenDir))
        }
    }

    @Test
    fun `an ok reply without a protocol version is not a daemon`() {
        FakeIpcDaemon().on("daemon.status") { _, _ -> """{"ok":true}""" }.start().use { daemon ->
            assertFalse(DaemonAutospawn.daemonAnswers("fake_profile", daemon.endpoint.socketPath, daemon.endpoint.tokenDir))
        }
    }

    @Test
    fun `an ok status reply with a protocol version is a daemon`() {
        FakeIpcDaemon().on("daemon.status") { _, _ -> """{"ok":true,"protocol_version":1}""" }.start().use { daemon ->
            assertTrue(DaemonAutospawn.daemonAnswers("fake_profile", daemon.endpoint.socketPath, daemon.endpoint.tokenDir))
        }
    }

    @Test
    fun `a busy daemon that holds the lock is waited for, not spawned over`() {
        var probes = 0
        var spawned = false
        val ok =
            withLock(DaemonLockCheck.Running(4242)) {
            DaemonAutospawn.ensureDaemonRunning(
                profileName = "p",
                configDir = TestScratch.directory("autospawn-busy"),
                probe = { _, _ -> ++probes > 3 },
                locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                spawn = { _, _ ->
                    spawned = true
                    null
                },
            )
            }
        assertNull(ok, "it answered once it was not busy")
        assertFalse(spawned, "a second daemon would only lose the lock")
    }

    @Test
    fun `a profile held by something that is not a daemon is not spawned over`() {
        var spawned = false
        val ok =
            withLock(DaemonLockCheck.Refused("lock for profile 'p' is held by mode 'sync'")) {
                DaemonAutospawn.ensureDaemonRunning(
                    profileName = "p",
                    configDir = TestScratch.directory("autospawn-sync-holder"),
                    probe = { _, _ -> false },
                    locateJar = { Path.of("/opt/unidrive/unidrive.jar") },
                    spawn = { _, _ ->
                    spawned = true
                    null
                },
                )
            }
        assertEquals(1, ok)
        assertFalse(spawned)
    }

    private fun <T> withLock(
        lock: DaemonLockCheck,
        body: () -> T,
    ): T {
        val saved = DaemonAutospawn.lockCheck
        DaemonAutospawn.lockCheck = { _, _ -> lock }
        try {
            return body()
        } finally {
            DaemonAutospawn.lockCheck = saved
        }
    }
}
