package org.krost.unidrive.cli

import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** gkrost/universal-drive-core#1802: `versions restore` and `conflicts restore` keep an edit no sync has seen. */
class RestoreOverUnsyncedEditTest {
    private lateinit var configDir: Path
    private lateinit var cloud: Path
    private lateinit var local: Path
    private val edit get() = "my unsynced edit in ${configDir.fileName}"

    @BeforeTest
    fun setUp() {
        configDir = TestScratch.directory("restore-edit")
        cloud = Files.createDirectories(configDir.resolve("remote")).resolve("f.txt")
        val syncRoot = Files.createDirectories(configDir.resolve("local"))
        local = syncRoot.resolve("f.txt")
        Files.writeString(
            configDir.resolve("config.toml"),
            """
            [general]
            conflict_policy = "last_writer_wins"

            [providers.test]
            type = "localfs"
            mode = "mirror"
            file_versioning = true
            sync_root = '${syncRoot.toString().replace('\\', '/')}'
            root_path = '${cloud.parent.toString().replace('\\', '/')}'
            """.trimIndent() + "\n",
        )
    }

    @AfterTest
    fun tearDown() {
        configDir.toFile().deleteRecursively()
    }

    // The real command in its own process: `sync` ends the JVM it runs in.
    private fun run(vararg args: String): String {
        val java = Path.of(System.getProperty("java.home"), "bin", "java").toString()
        val command = listOf(java, "-cp", System.getProperty("java.class.path"), "org.krost.unidrive.cli.MainKt", "-c", configDir.toString(), "-p", "test")
        val log = configDir.resolve("run.log").toFile()
        val process = ProcessBuilder(command + args).redirectErrorStream(true).redirectOutput(log).start()
        assertTrue(process.waitFor(60, TimeUnit.SECONDS), "timed out: ${args.toList()}")
        val out = log.readText()
        println("$ ${args.toList()} -> ${process.exitValue()}\n$out")
        assertTrue(args.first() != "sync" || process.exitValue() == 0, "sync failed: $out")
        return out
    }

    private fun write(
        file: Path,
        content: String,
        at: Long,
    ) {
        Files.writeString(file, content)
        Files.setLastModifiedTime(file, FileTime.from(Instant.parse("2026-04-18T12:00:00Z").plusSeconds(at)))
    }

    private fun copiesOf(content: String): Int =
        listOf(configDir, profileDataDir("test")).filter(Files::exists).sumOf { copiesUnder(it, content) }

    private fun copiesUnder(
        dir: Path,
        content: String,
    ): Int =
        Files.walk(dir).use { w ->
            w.filter { Files.isRegularFile(it) && it.fileName.toString() != "run.log" && Files.size(it) == content.length.toLong() }
                .filter { String(Files.readAllBytes(it)) == content }
                .count()
                .toInt()
        }

    private fun snapshotByASync(): String {
        write(cloud, "version one", 0)
        run("sync")
        write(cloud, "version two, longer", 60)
        run("sync")
        assertEquals("version two, longer", Files.readString(local))
        val versions = configDir.resolve("local/.unidrive-versions")
        val snapshot = Files.walk(versions).use { w -> w.filter { Files.isRegularFile(it) }.findFirst().get() }
        val stamp = snapshot.fileName.toString()
        return "${stamp.substring(0, 4)}-${stamp.substring(4, 6)}-${stamp.substring(6, 8)}T" +
            "${stamp.substring(9, 11)}:${stamp.substring(11, 13)}:${stamp.substring(13, 15)}Z"
    }

    private fun conflictBackupByASync() {
        write(cloud, "version one", 0)
        run("sync")
        write(local, "edit that lost", 60)
        write(cloud, "newer cloud version", 120)
        run("sync")
        assertEquals("newer cloud version", Files.readString(local))
    }

    @Test
    fun `versions restore keeps an edit that was never synced`() {
        val timestamp = snapshotByASync()
        write(local, edit, 180)
        val out = run("versions", "restore", "f.txt", timestamp)
        assertEquals("version one", Files.readString(local))
        assertEquals(1, copiesOf(edit), "the edit is nowhere; the file holds ${Files.readString(local)}")
        assertTrue("The file that was there is kept as version " in out, out)
    }

    @Test
    fun `versions restore over an unedited file puts the old version back`() {
        val timestamp = snapshotByASync()
        run("versions", "restore", "f.txt", timestamp)
        assertEquals("version one", Files.readString(local))
    }

    @Test
    fun `conflicts restore keeps an edit that was never synced`() {
        conflictBackupByASync()
        write(local, edit, 180)
        val out = run("conflicts", "restore", "/f.txt")
        assertEquals("edit that lost", Files.readString(local))
        assertEquals(1, copiesOf(edit), "the edit is nowhere; the file holds ${Files.readString(local)}")
        assertTrue("The file that was there is kept as backup: " in out, out)
    }

    @Test
    fun `conflicts restore over an unedited file puts the backup back`() {
        conflictBackupByASync()
        run("conflicts", "restore", "/f.txt")
        assertEquals("edit that lost", Files.readString(local))
    }
}
