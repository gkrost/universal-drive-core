package org.krost.unidrive.cli

import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/** #1790: a rename from the cloud that cannot be carried out here is tried in every sync and never given up, so `status --pending` names it. */
class UnfinishedMoveStatusTest {
    private val dir: Path = TestScratch.directory("unfinished-status")

    @AfterTest
    fun tearDown() {
        dir.toFile().deleteRecursively()
    }

    private fun status(
        mode: String,
        marks: Map<String, String>,
    ): String {
        val root = Files.createDirectories(dir.resolve("local"))
        val config = "[providers.lo]\ntype = \"localfs\"\nmode = \"$mode\"\nroot_path = '${dir.resolve("remote")}'\n" + if (mode == "mirror") "sync_root = '$root'\n" else ""
        Files.writeString(dir.resolve("config.toml"), config)
        Files.createDirectories(dir.resolve("lo"))
        val db = StateDatabase(dir.resolve("lo/state.db"))
        try {
            db.initialize()
            for ((path, mark) in marks) {
                db.upsertEntry(SyncEntry(path, null, "id-$path", null, 5, Instant.EPOCH, 1, 3, false, false, true, Instant.EPOCH))
                db.setPendingLocal(path, mark)
            }
        } finally {
            db.close()
        }
        val out = ByteArrayOutputStream()
        val original = System.out
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        try {
            assertEquals(0, CommandLine(Main()).execute("-c", dir.toString(), "-p", "lo", "status", "--pending"))
        } finally {
            System.setOut(original)
        }
        return out.toString(Charsets.UTF_8)
    }

    private val title = "Renamed in the cloud, but could not be moved here yet, and changes to them wait"

    @Test
    fun `status names the renames that failed here, with their tries, and not those no pass has tried`() {
        val out = status("mirror", mapOf("/b" to "move\t/a\t#9", "/n" to "move\t/o", "/k" to "move\t/j\t#0", "/gone" to "delete\t#0"))
        assertContains(out, "$title: 2")
        assertContains(out, "  /a -> /b (tried 9 times)")
        assertContains(out, "  /o -> /n (tried 1 time)")
        assertFalse("/k" in out, out)
    }

    @Test
    fun `status names five of many, and none for a mount`() {
        val many = (1..7).associate { "/n$it" to "move\t/o$it\t#8" }
        assertContains(status("mirror", many), "  and 2 more")
        assertFalse(title in status("mount", many))
    }
}
