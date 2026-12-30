package org.krost.unidrive.sync

import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import org.junit.Assume.assumeTrue
import org.krost.unidrive.testing.TestScratch

class ConflictLogTest {
    private fun tempDir(): Path = TestScratch.directory("conflict-test-")

    private fun createLog(dir: Path = tempDir()): ConflictLog =
        ConflictLog(
            logFile = dir.resolve("conflicts.jsonl"),
            backupDir = dir.resolve("backups"),
        )

    @Test
    fun `isAlreadyBackedUp is true only for the same path state policy and bytes`() {
        val dir = tempDir()
        val log = createLog(dir)
        val loser = dir.resolve("loser.txt")
        Files.writeString(loser, "content")
        assertEquals(false, log.isAlreadyBackedUp("a.txt", "local-changed", "why", loser), "nothing journalled yet")

        log.record("a.txt", "local-changed", "remote-action-pending", "why", loser)

        assertTrue(log.isAlreadyBackedUp("a.txt", "local-changed", "why", loser))
        assertEquals(false, log.isAlreadyBackedUp("b.txt", "local-changed", "why", loser), "another path")
        assertEquals(false, log.isAlreadyBackedUp("a.txt", "local-changed", "other", loser), "another policy")
        Files.writeString(loser, "edited content")
        assertEquals(false, log.isAlreadyBackedUp("a.txt", "local-changed", "why", loser), "other bytes")
    }

    @Test
    fun `record with loserFile creates backup and appends JSONL entry`() {
        val dir = tempDir()
        val log = createLog(dir)
        val loser = dir.resolve("loser.txt")
        Files.writeString(loser, "original content")

        val entry =
            log.record(
                path = "Documents/report.pdf",
                localState = "MODIFIED",
                remoteState = "MODIFIED",
                policy = "LAST_WRITER_WINS",
                loserFile = loser,
            )

        assertNotNull(entry.backupFile)
        assertTrue(Files.exists(dir.resolve("backups").resolve(entry.backupFile)))
        assertEquals("Documents/report.pdf", entry.path)
        assertEquals("LAST_WRITER_WINS", entry.policy)

        // JSONL file should have one line
        val lines = Files.readAllLines(dir.resolve("conflicts.jsonl"))
        assertEquals(1, lines.filter { it.isNotBlank() }.size)
    }

    @Test
    fun `record without loserFile has null backupFile`() {
        val log = createLog()
        val entry =
            log.record(
                path = "docs/readme.md",
                localState = "MODIFIED",
                remoteState = "MODIFIED",
                policy = "KEEP_BOTH",
                loserFile = null,
            )

        assertNull(entry.backupFile)
        assertEquals("KEEP_BOTH", entry.policy)
    }

    @Test
    fun `recent returns entries in reverse-chronological order`() {
        val log = createLog()
        log.record("a.txt", "NEW", "NEW", "KEEP_BOTH", null)
        log.record("b.txt", "MODIFIED", "MODIFIED", "KEEP_BOTH", null)
        log.record("c.txt", "DELETED", "MODIFIED", "LAST_WRITER_WINS", null)

        val entries = log.recent(10)
        assertEquals(3, entries.size)
        assertEquals("c.txt", entries[0].path)
        assertEquals("b.txt", entries[1].path)
        assertEquals("a.txt", entries[2].path)
    }

    @Test
    fun `recent with limit returns only requested count`() {
        val log = createLog()
        repeat(10) { i ->
            log.record("file$i.txt", "MODIFIED", "MODIFIED", "KEEP_BOTH", null)
        }
        val entries = log.recent(5)
        assertEquals(5, entries.size)
        assertEquals("file9.txt", entries[0].path) // most recent first
    }

    @Test
    fun `recent reads no line older than the ones it returns`() {
        val dir = tempDir()
        val log = createLog(dir)
        log.record("a.txt", "NEW", "NEW", "KEEP_BOTH", null)
        val file = Files.walk(dir).use { w -> w.filter { it.fileName.toString() == "conflicts.jsonl" }.findFirst().get() }
        Files.write(file, byteArrayOf(0xFF.toByte(), '\n'.code.toByte()) + Files.readAllBytes(file))
        assertEquals(listOf("a.txt"), log.recent(1).map { it.path })
    }

    @Test
    fun `recent finds every entry of a journal longer than one block, and passes over a torn last line`() {
        val dir = tempDir()
        val log = createLog(dir)
        val paths = (1..900).map { "ordner-$it/" + "ä€".repeat(it % 120) }
        paths.forEach { log.record(it, "NEW", "NEW", "KEEP_BOTH", null) }
        val file = Files.walk(dir).use { w -> w.filter { it.fileName.toString() == "conflicts.jsonl" }.findFirst().get() }
        assertTrue(Files.size(file) > 2 * 64 * 1024, "${Files.size(file)}")
        Files.writeString(file, "{\"timestamp\":", java.nio.file.StandardOpenOption.APPEND)
        assertEquals(paths.reversed(), log.recent(Int.MAX_VALUE).map { it.path })
    }

    @Test
    fun `latest gives the last entry of a path, also one an earlier start wrote`() {
        val dir = tempDir()
        createLog(dir).run {
            record("a.txt", "NEW", "NEW", "WAITING", null)
            record("b.txt", "NEW", "NEW", "WAITING", null)
            record("a.txt", "NEW", "NEW", "KEEP_BOTH", null)
        }
        val latest = createLog(dir).latest(listOf("a.txt", "b.txt", "c.txt"))
        assertEquals(mapOf("a.txt" to "KEEP_BOTH", "b.txt" to "WAITING"), latest.mapValues { it.value.policy })
    }

    @Test
    fun `latest reads the journal once per path and knows what was recorded since`() {
        val dir = tempDir()
        val log = createLog(dir)
        log.record("a.txt", "NEW", "NEW", "WAITING", null)
        assertEquals(setOf("a.txt"), log.latest(listOf("a.txt", "b.txt")).keys)
        Files.delete(Files.walk(dir).use { w -> w.filter { it.fileName.toString() == "conflicts.jsonl" }.findFirst().get() })
        assertEquals("WAITING", log.latest(listOf("a.txt")).getValue("a.txt").policy, "from memory")
        log.record("b.txt", "NEW", "NEW", "KEEP_BOTH", null)
        assertEquals("KEEP_BOTH", log.latest(listOf("b.txt")).getValue("b.txt").policy)
        log.clear()
        assertEquals(emptyMap(), log.latest(listOf("a.txt", "b.txt")))
    }

    @Test
    fun `findBackups returns only matching path entries with backups`() {
        val dir = tempDir()
        val log = createLog(dir)
        val loser = dir.resolve("loser.txt")
        Files.writeString(loser, "data")

        log.record("a.txt", "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", loser)
        log.record("b.txt", "MODIFIED", "MODIFIED", "KEEP_BOTH", null)
        log.record("a.txt", "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", loser)

        val backups = log.findBackups("a.txt")
        assertEquals(2, backups.size)
        assertTrue(backups.all { it.path == "a.txt" && it.backupFile != null })
    }

    @Test
    fun `findBackups returns empty for unknown path`() {
        val log = createLog()
        log.record("a.txt", "MODIFIED", "MODIFIED", "KEEP_BOTH", null)
        assertEquals(emptyList(), log.findBackups("nonexistent.txt"))
    }

    @Test
    fun `restore copies backup to correct sync root path`() {
        val dir = tempDir()
        val log = createLog(dir)
        val loser = dir.resolve("original.txt")
        Files.writeString(loser, "restore me")

        val entry =
            log.record(
                path = "sub/dir/file.txt",
                localState = "MODIFIED",
                remoteState = "MODIFIED",
                policy = "LAST_WRITER_WINS",
                loserFile = loser,
            )

        val syncRoot = dir.resolve("syncroot")
        Files.createDirectories(syncRoot)
        val restored = log.restore(entry, syncRoot)

        assertEquals(syncRoot.resolve("sub/dir/file.txt"), restored)
        assertTrue(Files.exists(restored))
        assertEquals("restore me", Files.readString(restored))
    }

    @Test
    fun `restore of a literal backslash name leaves the slash-path file`() {
        assumeTrue("a backslash is the separator on Windows", !System.getProperty("os.name", "").lowercase().contains("win"))
        val dir = tempDir()
        val log = createLog(dir)
        val syncRoot = dir.resolve("syncroot")
        val literal = syncRoot.resolve("docs").resolve("back\\slash.txt")
        val slashed = syncRoot.resolve("docs").resolve("back").resolve("slash.txt")
        Files.createDirectories(literal.parent)
        Files.createDirectories(slashed.parent)
        Files.writeString(literal, "literal")
        Files.writeString(slashed, "slashed")
        val entry =
            log.record(
                path = "/docs/back\\slash.txt",
                localState = "MODIFIED",
                remoteState = "MODIFIED",
                policy = "LAST_WRITER_WINS",
                loserFile = literal,
            )
        Files.writeString(literal, "changed")
        log.restore(entry, syncRoot)
        assertEquals("literal", Files.readString(literal))
        assertEquals("slashed", Files.readString(slashed))
    }

    @Test
    fun `restore of a rooted logical path lands under the sync root`() {
        // The engine records the logical path, which starts with '/'. Path.resolve of a rooted string
        // ignores its base, so the unfixed restore wrote to the root of the drive.
        val dir = tempDir()
        val log = createLog(dir)
        val loser = dir.resolve("original.txt")
        Files.writeString(loser, "restore me")
        val top = "unidrive-restore-test-${System.nanoTime()}"
        val strayDir = dir.root.resolve(top)
        try {
            val entry =
                log.record(
                    path = "/$top/report.pdf",
                    localState = "MODIFIED",
                    remoteState = "MODIFIED",
                    policy = "LAST_WRITER_WINS",
                    loserFile = loser,
                )
            val syncRoot = dir.resolve("syncroot")
            Files.createDirectories(syncRoot)

            val restored = log.restore(entry, syncRoot)

            assertEquals(syncRoot.resolve("$top/report.pdf"), restored)
            assertEquals("restore me", Files.readString(restored))
            assertTrue(Files.notExists(strayDir), "nothing may be written outside the sync root: $strayDir")
        } finally {
            strayDir.toFile().deleteRecursively()
        }
    }

    @Test
    fun `restore refuses a path that leaves the sync root`() {
        val dir = tempDir()
        val log = createLog(dir)
        val loser = dir.resolve("original.txt")
        Files.writeString(loser, "restore me")
        val syncRoot = dir.resolve("base/syncroot")
        Files.createDirectories(syncRoot)
        val name = "escape-${System.nanoTime()}.txt"
        val strayAtRoot = dir.root.resolve(name)
        try {
            for (path in listOf("/../$name", "../$name", "a/../../$name")) {
                val entry = log.record(path, "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", loser)
                assertFails("must refuse $path") { log.restore(entry, syncRoot) }
            }
            assertTrue(Files.notExists(dir.resolve("base/$name")), "nothing may be written next to the sync root")
            assertTrue(Files.notExists(strayAtRoot), "nothing may be written at the drive root")
        } finally {
            Files.deleteIfExists(strayAtRoot)
        }
    }

    @Test
    fun `restore with missing backup file throws`() {
        val dir = tempDir()
        val log = createLog(dir)
        val entry =
            ConflictLog.Entry(
                timestamp = "2026-04-02T14:30:00Z",
                path = "test.txt",
                localState = "MODIFIED",
                remoteState = "MODIFIED",
                policy = "LAST_WRITER_WINS",
                backupFile = "nonexistent-backup.txt",
            )
        val syncRoot = dir.resolve("syncroot")
        assertFails { log.restore(entry, syncRoot) }
    }

    @Test
    fun `restore with null backupFile throws`() {
        val dir = tempDir()
        val log = createLog(dir)
        val entry =
            ConflictLog.Entry(
                timestamp = "2026-04-02T14:30:00Z",
                path = "test.txt",
                localState = "MODIFIED",
                remoteState = "MODIFIED",
                policy = "KEEP_BOTH",
                backupFile = null,
            )
        assertFails { log.restore(entry, dir) }
    }

    @Test
    fun `clear removes all backups and log`() {
        val dir = tempDir()
        val log = createLog(dir)
        val loser = dir.resolve("f.txt")
        Files.writeString(loser, "x")
        log.record("a.txt", "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", loser)

        assertTrue(Files.exists(dir.resolve("conflicts.jsonl")))
        assertTrue(Files.isDirectory(dir.resolve("backups")))

        log.clear()

        assertTrue(!Files.exists(dir.resolve("conflicts.jsonl")))
        assertTrue(!Files.isDirectory(dir.resolve("backups")))
    }

    @Test
    fun `empty log returns empty list`() {
        val log = createLog()
        assertEquals(emptyList(), log.recent())
        assertEquals(emptyList(), log.findBackups("any"))
    }

    @Test
    fun `a loser with a 250 character name is backed up under a name that fits`() {
        // cli#724: the backup name is a 17 unit prefix plus the file name, over 255 for a 240+ unit name.
        val dir = tempDir()
        val log = createLog(dir)
        val leaf = "m".repeat(246) + ".txt"
        val loser = dir.resolve("loser.bin")
        Files.writeString(loser, "the losing bytes")

        val first = log.record("Docs/$leaf", "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", loser)
        val second = log.record("Docs/$leaf", "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", loser)

        val names = listOf(first, second).map { assertNotNull(it.backupFile) }
        for (name in names) {
            assertTrue(name.length <= 255, "${name.length} units")
            assertTrue(name.endsWith(".txt"), name)
            assertEquals("the losing bytes", Files.readString(dir.resolve("backups").resolve(name)))
        }
        assertEquals(2, names.toSet().size, "two backups in the same second keep their own names")
    }

    @Test
    fun `a journal append that fails does not fail record and the backup is still made`() {
        val dir = tempDir()
        // #779: a directory where the journal file should be.
        val log = ConflictLog(Files.createDirectories(dir.resolve("conflicts.jsonl")), dir.resolve("backups"))
        val loser = dir.resolve("loser.txt")
        Files.writeString(loser, "bytes")

        val entry = log.record("/a.txt", "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", loser)

        assertEquals("bytes", Files.readString(dir.resolve("backups").resolve(assertNotNull(entry.backupFile))))
    }

    @Test
    fun `a loser backup that cannot be made fails record`() {
        val dir = tempDir()
        Files.writeString(dir.resolve("backups"), "a file, not a folder")
        val log = createLog(dir)
        val loser = dir.resolve("loser.txt")
        Files.writeString(loser, "bytes")

        assertFails { log.record("/a.txt", "MODIFIED", "MODIFIED", "LAST_WRITER_WINS", loser) }
    }
}
