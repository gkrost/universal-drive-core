package org.krost.unidrive.sync

import org.krost.unidrive.testing.TestScratch
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.io.path.createDirectories
import kotlin.io.path.readText
import kotlin.io.path.writeText
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertNull

/** gkrost/universal-drive-core#1802: a restore keeps the file that was there before it replaces it. */
class RestoreKeepsCurrentFileTest {
    private val time = Instant.parse("2026-04-18T12:00:00Z")
    private lateinit var root: Path
    private lateinit var file: Path
    private lateinit var backups: Path

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("restore-keeps")
        file = root.resolve("docs/f.txt")
        file.parent.createDirectories()
        backups = TestScratch.directory("restore-keeps-data").resolve("backups")
    }

    private fun manager(clock: () -> Instant = { time }) = VersionManager(root, clock)

    private fun snapshotOf(content: String): Instant {
        file.writeText(content)
        return Instant.parse(
            manager().snapshot("docs/f.txt")!!.fileName.toString().let {
                "${it.substring(0, 4)}-${it.substring(4, 6)}-${it.substring(6, 8)}T${it.substring(9, 11)}:${it.substring(11, 13)}:${it.substring(13, 15)}Z"
            },
        )
    }

    private fun versions() = manager().listVersions("docs/f.txt").map { it.versionPath.readText() }

    private fun staging() = Files.walk(root).use { w -> w.filter { it.toString().endsWith(".unidrive-tmp") }.toList() }

    @Test
    fun `versions restore keeps the file that was there as a version`() {
        val old = snapshotOf("old")
        file.writeText("mine")
        var kept: Instant? = null
        manager().restore("docs/f.txt", old) { kept = it }
        assertEquals("old", file.readText())
        assertEquals("mine", manager().listVersions("docs/f.txt").single { it.timestamp == kept }.versionPath.readText())
        assertEquals(emptyList(), staging())
    }

    @Test
    fun `two restores within one second keep both files`() {
        val old = snapshotOf("old")
        file.writeText("first edit")
        manager().restore("docs/f.txt", old)
        file.writeText("second edit")
        manager().restore("docs/f.txt", old)
        assertEquals(listOf("first edit", "old", "second edit"), versions().sorted())
    }

    @Test
    fun `an identical current file needs no copy`() {
        val old = snapshotOf("old")
        var kept: Instant? = null
        manager().restore("docs/f.txt", old) { kept = it }
        assertNull(kept)
        assertEquals(listOf("old"), versions())
    }

    @Test
    fun `a restore with no current file keeps nothing`() {
        val old = snapshotOf("old")
        Files.delete(file)
        manager().restore("docs/f.txt", old)
        assertEquals("old", file.readText())
        assertEquals(listOf("old"), versions())
    }

    @Test
    fun `the current file stays whole when the version copy of it fails`() {
        val old = snapshotOf("old")
        file.writeText("mine")
        assertFails { manager { throw IOException("disk full") }.restore("docs/f.txt", old) }
        assertEquals("mine", file.readText())
        assertEquals(emptyList(), staging())
    }

    @Test
    fun `pruning by count after a restore keeps the file that was there`() {
        val old = snapshotOf("oldest")
        snapshotOf("middle")
        snapshotOf("newest")
        file.writeText("mine")
        var later = time.plusSeconds(60)
        manager { later }.restore("docs/f.txt", old)
        assertEquals("oldest", file.readText())
        later = later.plusSeconds(60)
        manager { later }.snapshot("docs/f.txt")
        manager().pruneByCount("docs/f.txt", 3)
        assertEquals(listOf("oldest", "mine", "newest"), versions())
    }

    private fun conflictLog() = ConflictLog(backups.resolveSibling("conflicts.jsonl"), backups)

    private fun conflictBackup(log: ConflictLog): ConflictLog.Entry {
        file.writeText("lost")
        return log.record("/docs/f.txt", "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", file)
    }

    private fun backupContents() = conflictLog().findBackups("/docs/f.txt").map { backups.resolve(it.backupFile!!).readText() }

    @Test
    fun `conflicts restore keeps the file that was there as a backup`() {
        val log = conflictLog()
        val entry = conflictBackup(log)
        file.writeText("mine")
        var kept: ConflictLog.Entry? = null
        log.restore(entry, root) { kept = it }
        assertEquals("lost", file.readText())
        assertEquals("mine", backups.resolve(kept!!.backupFile!!).readText())
        assertEquals(listOf("mine", "lost"), backupContents())
        assertEquals(emptyList(), staging())
    }

    @Test
    fun `the current file stays whole when the conflict backup of it fails`() {
        val log = conflictLog()
        val entry = conflictBackup(log)
        file.writeText("mine")
        val broken =
            object : ConflictLog(backups.resolveSibling("conflicts.jsonl"), backups) {
                override fun record(
                    path: String,
                    localState: String,
                    remoteState: String,
                    policy: String,
                    loserFile: Path?,
                ): ConflictLog.Entry = throw IOException("disk full")
            }
        assertFails { broken.restore(entry, root) }
        assertEquals("mine", file.readText())
        assertEquals(emptyList(), staging())
    }
}
