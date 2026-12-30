package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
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

/** #1777: `status --pending` tells a file that waits because it was changed on both sides from a download that is still to come. */
class WaitingConflictStatusTest {
    private val dir: Path = TestScratch.directory("waiting-status")

    @AfterTest
    fun tearDown() {
        dir.toFile().deleteRecursively()
    }

    private fun status(
        mode: String,
        vararg args: String,
    ): String {
        val root = Files.createDirectories(dir.resolve("local"))
        val config = "[providers.lo]\ntype = \"localfs\"\nmode = \"$mode\"\nroot_path = '${dir.resolve("remote")}'\n" + if (mode == "mirror") "sync_root = '$root'\n" else ""
        Files.writeString(dir.resolve("config.toml"), config)
        Files.createDirectories(dir.resolve("lo"))
        val db = StateDatabase(dir.resolve("lo/state.db"))
        try {
            db.initialize()
            for (name in listOf("changed-both", "edited-deleted-there", "in-sync")) Files.writeString(root.resolve(name), "local bytes")
            db.upsertEntry(row("/changed-both", hydrated = false))
            db.upsertEntry(row("/not-here-yet", hydrated = false))
            db.upsertEntry(row("/edited-deleted-there", hydrated = true))
            db.setPendingLocal("/edited-deleted-there", "delete\t#0")
            db.upsertEntry(row("/in-sync", hydrated = true).copy(localSize = 11, localMtime = Files.getLastModifiedTime(root.resolve("in-sync")).toMillis()))
        } finally {
            db.close()
        }
        val out = ByteArrayOutputStream()
        val original = System.out
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        try {
            assertEquals(0, CommandLine(Main()).execute("-c", dir.toString(), "-p", "lo", "status", "--pending", *args))
        } finally {
            System.setOut(original)
        }
        return out.toString(Charsets.UTF_8)
    }

    private fun row(
        path: String,
        hydrated: Boolean,
    ) = SyncEntry(
        path = path, remoteId = "id-$path", remoteHash = null, remoteSize = 5, remoteModified = Instant.EPOCH, localMtime = 1, localSize = 3,
        isFolder = false, isPinned = false, isHydrated = hydrated, lastSynced = Instant.EPOCH,
    )

    @Test
    fun `status counts a waiting conflict apart from a pending download`() {
        val out = status("mirror")
        assertContains(out, "Changed here and in the cloud, waiting for a normal sync: 2 file(s)")
        assertContains(out, "Download: 1 file(s)")
    }

    @Test
    fun `status --json has the count for a mirror, and zero for a mount`() {
        for ((mode, expected) in listOf("mirror" to 2, "mount" to 0)) {
            val uploads = Json.parseToJsonElement(status(mode, "--json").trim()).jsonObject.getValue("uploads").jsonObject
            assertEquals(expected, uploads.getValue("conflicts").jsonPrimitive.int, mode)
            assertEquals(0, uploads.getValue("count").jsonPrimitive.int, mode)
        }
    }
}
