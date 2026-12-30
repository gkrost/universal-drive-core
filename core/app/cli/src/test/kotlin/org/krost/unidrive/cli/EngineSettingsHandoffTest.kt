package org.krost.unidrive.cli

import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * #1495 (follow-up of #1429, #1323 row 3): `profile set` stores `verify_integrity`, `max_pending_attempts`,
 * `max_concurrent_large_downloads` and the two byte-rate caps (#1445), and the commands that build an engine must hand them over. The engine writes one
 * INFO line with the values it was built with (`engine settings: ...`), so these tests start the real commands in a
 * forked JVM, over a local-folder profile with all of them set to non-default values, and read that line from the log:
 * a command that stops passing one of them shows the default there and fails here.
 *
 * - `sync`: SyncCommand builds the engine from the configuration. It takes no cap on large downloads (the cap bounds the
 *   hydration downloads of a daemon, which a one-shot sync does not run), so that value reads `default` there.
 * - `daemon run`: DaemonCommand hands the values to DaemonRuntime, which builds the engine.
 *
 * The forks log to their standard output through a logback file of this test (the shipped one writes to the operator's
 * own log folder); HOME, LOCALAPPDATA and the temp folder are scratch folders too, so nothing of the developer's own
 * profiles is touched, and no account or network is involved.
 */
class EngineSettingsHandoffTest {
    private lateinit var base: Path
    private val live = mutableListOf<Process>()
    private val output = java.util.Collections.synchronizedList(mutableListOf<String>())

    @BeforeTest
    fun setUp() {
        base = TestScratch.directory("engset")
        val remote = Files.createDirectories(base.resolve("remote"))
        Files.writeString(remote.resolve("a.txt"), "a bytes")
        val syncRoot = Files.createDirectories(base.resolve("root"))
        Files.writeString(
            base.resolve("logback.xml"),
            """
            <configuration>
                <appender name="OUT" class="ch.qos.logback.core.ConsoleAppender">
                    <target>System.out</target>
                    <encoder><pattern>%-5level %logger{20} - %msg%n</pattern></encoder>
                </appender>
                <logger name="org.krost.unidrive" level="INFO"/>
                <root level="WARN"><appender-ref ref="OUT"/></root>
            </configuration>
            """.trimIndent(),
        )
        Files.writeString(
            Files.createDirectories(base.resolve("cfg")).resolve("config.toml"),
            """
            [providers.first]
            type = "localfs"
            mode = "mirror"
            sync_root = "${syncRoot.toString().replace('\\', '/')}"
            root_path = "${remote.toString().replace('\\', '/')}"
            verify_integrity = true
            max_pending_attempts = 7
            max_concurrent_large_downloads = 2
            max_download_kbps = 300000
            max_upload_kbps = 200000
            """.trimIndent() + "\n",
        )
    }

    @AfterTest
    fun tearDown() {
        live.forEach { if (it.isAlive) it.destroyForcibly().waitFor(10, TimeUnit.SECONDS) }
        runCatching { base.toFile().deleteRecursively() }
    }

    private fun start(vararg command: String): Process {
        val javaBin = Path.of(System.getProperty("java.home"), "bin", "java")
        val home = Files.createDirectories(base.resolve("home"))
        val local = Files.createDirectories(base.resolve("local"))
        val tmp = Files.createDirectories(base.resolve("tmp"))
        val pb =
            ProcessBuilder(
                javaBin.toString(),
                "-Duser.home=$home",
                "-Djava.io.tmpdir=$tmp",
                "-Dlogback.configurationFile=${base.resolve("logback.xml")}",
                "-cp",
                System.getProperty("java.class.path"),
                "org.krost.unidrive.cli.MainKt",
                "-c",
                base.resolve("cfg").toString(),
                "-p",
                "first",
                *command,
            ).redirectErrorStream(true)
        pb.environment()["HOME"] = home.toString()
        pb.environment()["LOCALAPPDATA"] = local.toString()
        pb.environment()["XDG_RUNTIME_DIR"] = Files.createDirectories(base.resolve("run")).toString()
        val process = pb.start().also { live += it }
        // Read the fork's output as it comes: the daemon never ends by itself, and a full pipe would stall it.
        Thread {
            process.inputStream.bufferedReader().useLines { lines -> lines.forEach { output += it } }
        }.apply { isDaemon = true }.start()
        return process
    }

    /** The `engine settings:` lines the fork has written so far. */
    private fun settingsLines(): List<String> =
        synchronized(output) { output.toList() }
            .filter { "engine settings:" in it }
            .map { it.substringAfter("engine settings:").trim() }

    private fun everything(): String = synchronized(output) { output.toList() }.joinToString("\n")

    @Test
    fun `sync builds its engine with the stored verify_integrity and max_pending_attempts`() {
        val process = start("sync")
        assertTrue(process.waitFor(120, TimeUnit.SECONDS), "the sync ended")
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (settingsLines().isEmpty() && System.nanoTime() < deadline) Thread.sleep(50) // the reader thread drains the pipe
        assertEquals(0, process.exitValue(), "the sync ran; output:\n${everything()}")
        assertEquals(
            listOf("verify_integrity=true max_pending_attempts=7 max_concurrent_large_downloads=default download_limit_kib=300000 upload_limit_kib=200000"),
            settingsLines().distinct(),
            "the engine of `sync` carries the profile's settings; output:\n${everything()}",
        )
    }

    @Test
    fun `daemon run builds its engine with all stored settings`() {
        val process = start("daemon", "run")
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
        while (settingsLines().isEmpty() && process.isAlive && System.nanoTime() < deadline) Thread.sleep(250)
        assertNotNull(settingsLines().firstOrNull(), "the daemon built its engine and logged the settings line; output:\n${everything()}")
        assertEquals(
            listOf("verify_integrity=true max_pending_attempts=7 max_concurrent_large_downloads=2 download_limit_kib=300000 upload_limit_kib=200000"),
            settingsLines().distinct(),
            "the engine of `daemon run` carries the profile's settings; output:\n${everything()}",
        )
    }
}
