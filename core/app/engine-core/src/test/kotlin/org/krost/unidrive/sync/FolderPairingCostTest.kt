package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** #1835: every pass asks which folders stand for which. That may not read the whole table, nor ask the cloud without need. */
class FolderPairingCostTest {
    private val sql = ConcurrentLinkedQueue<String>()
    private val tap =
        object : StateDatabaseConnector by JdbcStateDatabaseConnector {
            private fun wrap(c: Connection): Connection =
                object : Connection by c {
                    override fun prepareStatement(text: String): PreparedStatement = c.prepareStatement(text.also(sql::add))
                }

            override fun open(path: Path?): Connection = wrap(JdbcStateDatabaseConnector.open(path))

            override fun openReadOnly(path: Path): Connection = wrap(JdbcStateDatabaseConnector.openReadOnly(path))
        }
    private val root = TestScratch.directory("unidrive-1835-root")
    private val file = TestScratch.directory("unidrive-1835-cost").resolve("state.db")
    private val db = StateDatabase(file, connector = tap).also { it.initialize() }
    private var listings = 0
    private val cloud =
        object : FolderPairing.Cloud {
            override suspend fun listRoot(): List<CloudItem> = emptyList<CloudItem>().also { listings++ }

            override suspend fun find(path: String): CloudItem? = null.also { listings++ }
        }
    private val normal = FolderPairing.Pass(gathers = true, scoped = false, settles = true)

    @AfterTest
    fun tearDown() = db.close()

    private fun row(
        path: String,
        remotePath: String?,
        isFolder: Boolean = false,
    ) = SyncEntry(
        path = path, remotePath = remotePath, remoteId = "id-$path", remoteHash = null, remoteSize = 0L, remoteModified = null,
        localMtime = 1L, localSize = 0L, isFolder = isFolder, isPinned = false, isHydrated = true, lastSynced = Instant.EPOCH,
    )

    private fun pairing() = FolderPairing(db, root, emptyMap(), cloud, { true }, {})

    private fun queriesThatReadEverything(): List<String> {
        val asked = sql.filter { it.trimStart().startsWith("SELECT") && ("sync_entries" in it || "alive_entries" in it) }
        assertTrue(asked.isNotEmpty(), "precondition: the pass asked something")
        return DriverManager.getConnection("jdbc:sqlite:$file").use { c ->
            asked.toSet().filter { query ->
                c.createStatement().use { st -> st.executeQuery("EXPLAIN QUERY PLAN $query").use { rs -> buildList { while (rs.next()) add(rs.getString("detail")) } } }
                    .any { it.startsWith("SCAN sync_entries") && "idx_sync_entries_pending_local" !in it }
            }
        }
    }

    private fun library(
        local: String,
        inCloud: String,
    ) {
        Files.createDirectories(root.resolve(local))
        db.upsertEntry(row("/$local", "/$inCloud", isFolder = true))
        for (i in 1..40) db.upsertEntry(row("/$local/$i.jpg", "/$inCloud/$i.jpg"))
    }

    @Test
    fun `a pass with a pair reads by index and asks the cloud nothing`() =
        runTest {
            library("Bilder", "Pictures")
            library("Work", "Work")
            val pairing = pairing()
            sql.clear()
            repeat(3) { pairing.begin(normal) }
            assertEquals(emptyList(), queriesThatReadEverything())
            assertEquals(0, listings)
            assertEquals("Bilder", pairing.pairs.localOf["Pictures"])
        }

    @Test
    fun `a pass that sorts out old state reads by index too`() =
        runTest {
            library("Bilder", "Pictures")
            Files.createDirectories(root.resolve("Pictures"))
            db.upsertEntry(row("/Pictures/own.jpg", null))
            sql.clear()
            pairing().begin(normal)
            assertEquals(emptyList(), queriesThatReadEverything())
            assertTrue(sql.any { "remote_path >" in it }, "precondition: the rows elsewhere were asked for")
        }

    @Test
    fun `a settled profile no longer asks for rows elsewhere`() =
        runTest {
            library("Bilder", "Pictures")
            val pairing = pairing()
            pairing.begin(normal)
            sql.clear()
            pairing.begin(normal)
            assertEquals(emptyList(), sql.filter { "remote_path >" in it })
        }

    @Test
    fun `the root is listed once for a folder nobody has decided on, and not for others`() =
        runTest {
            Files.createDirectories(root.resolve("Work"))
            pairing().begin(normal)
            assertEquals(0, listings, "Work is no user folder")

            Files.createDirectories(root.resolve("Bilder"))
            pairing().begin(normal)
            assertEquals(1, listings)

            db.upsertEntry(row("/Bilder", null, isFolder = true))
            pairing().begin(normal)
            assertEquals(1, listings, "its row decides")
        }
}
