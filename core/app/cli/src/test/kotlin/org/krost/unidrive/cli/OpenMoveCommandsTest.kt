package org.krost.unidrive.cli

import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals

/** #1753: `/a` was renamed to `/b` in the cloud and is still at `/a` here. `get` and `free` go by the row's path, where another file is, or none. */
class OpenMoveCommandsTest {
    private val dir: Path = TestScratch.directory("open-move-commands")
    private val local = Files.createDirectories(dir.resolve("local"))
    private val remote = Files.createDirectories(dir.resolve("remote"))
    private val database = Files.createDirectories(dir.resolve("test")).resolve("state.db")

    init {
        val config = "[providers.test]\ntype = \"localfs\"\nmode = \"mirror\"\nsync_root = '$local'\nroot_path = '$remote'\n"
        Files.writeString(dir.resolve("config.toml"), config.replace('\\', '/'))
        Files.writeString(remote.resolve("b"), "newer in the cloud")
        Files.writeString(local.resolve("a"), "old, with an edit")
    }

    private fun run(vararg args: String): Pair<Int, String> {
        val text = ByteArrayOutputStream()
        val (out, err) = System.out to System.err
        try {
            PrintStream(text, true, Charsets.UTF_8).let { System.setOut(it); System.setErr(it) }
            return CommandLine(Main()).execute("-c", dir.toString(), "-p", "test", *args) to text.toString(Charsets.UTF_8)
        } finally {
            System.setOut(out)
            System.setErr(err)
        }
    }

    private fun rows(vararg rows: Pair<SyncEntry, String?>) =
        withRows { db -> for ((row, mark) in rows) { db.upsertEntry(row); if (mark != null) db.setPendingLocal(row.path, mark) } }

    private fun <T> withRows(read: (StateDatabase) -> T): T {
        val db = StateDatabase(database).also { it.initialize() }
        return try { read(db) } finally { db.close() }
    }

    private fun row(
        path: String,
        id: String,
        hydrated: Boolean,
        mtime: Long? = 1,
        folder: Boolean = false,
    ) = SyncEntry(
        path = path, remoteId = id, remoteHash = null, remoteSize = 18, remoteModified = Instant.parse("2026-04-18T12:00:00Z"), localMtime = mtime,
        localSize = 17, isFolder = folder, isPinned = false, isHydrated = hydrated, lastSynced = Instant.parse("2026-04-18T12:00:00Z"),
    )

    @Test
    fun `get leaves an item alone whose rename is not followed here yet`() {
        rows(row("/b", "/b", hydrated = false) to PendingLocal.move("/a"))
        for (path in listOf("/b", "/a")) {
            val (exit, said) = run("get", path)
            assertEquals(1, exit, said)
            assertContains(said, "/a was renamed to /b in the cloud and is not moved here yet")
        }
        assertEquals(listOf("a"), Files.list(local).use { files -> files.map { it.fileName.toString() }.toList() })
        assertEquals(false, withRows { it.getEntry("/b")?.isHydrated })
    }

    @Test
    fun `get neither copies nor replaces a file of the user's at a name whose item is still to be moved there`() {
        Files.writeString(local.resolve("b"), "not sent yet")
        rows(row("/b", "/b", hydrated = false, mtime = null) to PendingLocal.move("/a"))
        assertEquals(1, run("get", "/b").first)
        assertEquals(mapOf("a" to "old, with an edit", "b" to "not sent yet"), Files.list(local).use { files -> files.toList() }.associate { it.fileName.toString() to Files.readString(it) })
    }

    @Test
    fun `get on a folder leaves it alone while an item in it is still to be moved there`() {
        rows(row("/d", "/d", hydrated = false, folder = true) to null, row("/d/b", "/b", hydrated = false) to PendingLocal.move("/a"))
        assertEquals(1, run("get", "/d").first)
        assertEquals(listOf("a"), Files.list(local).use { files -> files.map { it.fileName.toString() }.toList() })
    }

    @Test
    fun `free does not empty the file of another item that is still at the new name`() {
        Files.writeString(local.resolve("b"), "another item's text")
        val mtime = Files.getLastModifiedTime(local.resolve("b")).toMillis()
        rows(row("/b", "/b", hydrated = true, mtime = mtime) to PendingLocal.move("/a"))
        val (exit, said) = run("free", "/b")
        assertEquals("another item's text", Files.readString(local.resolve("b")), said)
        assertEquals(1, exit, said)
    }

    @Test
    fun `status --pending tells a move that a rule leaves out from one that failed`() {
        rows(row("/b", "B", hydrated = true) to PendingLocal.planned("/a"), row("/d", "D", hydrated = true) to PendingLocal.withAttempts(PendingLocal.move("/c"), 3), row("/f", "F", hydrated = true) to PendingLocal.planned("/e"))
        withRows { it.setSyncState("left_out_moves", "B") }
        val said = run("status", "--pending").second
        assertContains(said, "/a -> /b (an exclude pattern or an ignore rule matches the new name)")
        assertContains(said, "/c -> /d (tried 3 times)")
        assertEquals(false, "/e -> /f" in said, said)
    }

    @Test
    fun `guard - get and free do their work on an item beside an open move`() {
        Files.writeString(remote.resolve("other"), "0123456789abcdefgh")
        rows(row("/b", "/b", hydrated = false) to PendingLocal.move("/a"), row("/other", "/other", hydrated = false, mtime = null) to null)
        assertEquals(0, run("get", "/other").first)
        assertEquals("0123456789abcdefgh", Files.readString(local.resolve("other")))
        assertEquals(0, run("free", "/other").first)
    }
}
