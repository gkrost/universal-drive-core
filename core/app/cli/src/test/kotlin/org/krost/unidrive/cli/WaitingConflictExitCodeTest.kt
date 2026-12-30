package org.krost.unidrive.cli

import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** #1777, end to end over a localfs cloud. A sync ends with System.exit, so each runs in a forked JVM with its HOME in a scratch folder. */
class WaitingConflictExitCodeTest {
    private val base = TestScratch.directory("waiting-exit")

    private fun unidrive(vararg args: String): Pair<Int, String> {
        val java = Path.of(System.getProperty("java.home"), "bin", "java").toString()
        val pb = ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), "org.krost.unidrive.cli.MainKt", "-c", "${base.resolve("cfg")}", "-p", "one", *args).redirectErrorStream(true)
        pb.environment()["HOME"] = base.resolve("home").toString()
        pb.environment()["XDG_RUNTIME_DIR"] = Files.createDirectories(base.resolve("run")).toString()
        val process = pb.start()
        val out = process.inputStream.readBytes().decodeToString()
        assertTrue(process.waitFor(120, TimeUnit.SECONDS), "it ended")
        return process.exitValue() to out
    }

    @Test
    fun `an upload-only sync exits 0 while a conflict waits, and says how many`() {
        val remote = Files.createDirectories(base.resolve("remote"))
        val local = Files.createDirectories(base.resolve("local"))
        Files.createDirectories(base.resolve("home"))
        fun slashes(path: Path) = path.toString().replace('\\', '/')
        Files.writeString(
            Files.createDirectories(base.resolve("cfg")).resolve("config.toml"),
            "[providers.one]\ntype = \"localfs\"\nmode = \"mirror\"\nsync_root = \"${slashes(local)}\"\nroot_path = \"${slashes(remote)}\"\n",
        )
        Files.writeString(remote.resolve("a.txt"), "first")
        assertEquals(0, unidrive("sync").first)
        Files.writeString(remote.resolve("a.txt"), "changed in the cloud")
        Files.writeString(local.resolve("a.txt"), "changed on this computer")

        val passes = List(2) { unidrive("sync", "--upload-only") }

        for ((exit, out) in passes) {
            assertEquals(0, exit, out)
            assertContains(out, "0 conflicts, 1 waiting")
        }
        assertEquals(listOf(true, false), passes.map { (_, out) -> "WARN: /a.txt was changed here and in the cloud" in out }, "$passes")
        assertEquals("changed in the cloud", Files.readString(remote.resolve("a.txt")))
        assertEquals("changed on this computer", Files.readString(local.resolve("a.txt")))
        assertContains(unidrive("status", "--pending").second, "waiting for a normal sync: 1 file(s)")
        assertContains(unidrive("conflicts", "list").second, "WAITING")
    }
}
