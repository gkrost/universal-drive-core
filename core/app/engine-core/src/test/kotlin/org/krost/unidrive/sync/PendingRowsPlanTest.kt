package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Statement
import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1710: until the first clean close a state.db has no planner statistics, and SQLite then answered
 * the questions about the few pending rows by reading every alive row through another index: 158 ms a call at 300,000 rows,
 * asked after each change of the database. The statements are taken from the calls themselves, so a new spelling is checked too.
 */
class PendingRowsPlanTest {
    private class SqlTap : StateDatabaseConnector {
        val sql = ConcurrentLinkedQueue<String>()

        private fun wrap(c: Connection): Connection =
            object : Connection by c {
                override fun prepareStatement(text: String): PreparedStatement = c.prepareStatement(text.also(sql::add))

                override fun createStatement(): Statement {
                    val s = c.createStatement()
                    return object : Statement by s {
                        override fun executeQuery(text: String): ResultSet = s.executeQuery(text.also(sql::add))
                    }
                }
            }

        override fun open(path: Path?): Connection = wrap(JdbcStateDatabaseConnector.open(path))

        override fun openReadOnly(path: Path): Connection = wrap(JdbcStateDatabaseConnector.openReadOnly(path))
    }

    private val tap = SqlTap()
    private val pending = listOf("/d/failed.txt", "/d/pending.txt")
    private lateinit var file: Path
    private lateinit var db: StateDatabase

    @BeforeTest
    fun setUp() {
        file = TestScratch.directory("unidrive-1710-plan").resolve("state.db")
        db = StateDatabase(file, connector = tap)
        db.initialize()
        for (i in 1..50) db.upsertEntry(row("/d/synced$i.txt", remoteId = "id-$i"))
        db.upsertEntry(row("/d/pending.txt", remoteId = null))
        db.upsertEntry(row("/d/failed.txt", remoteId = null).copy(lastErrorAt = Instant.now()))
        db.setPendingLocal("/d/synced7.txt", "mark")
    }

    @AfterTest
    fun tearDown() = db.close()

    private fun row(
        path: String,
        remoteId: String?,
    ) = SyncEntry(
        path = path, remoteId = remoteId, remoteHash = null, remoteSize = 0L, remoteModified = null,
        localMtime = 1L, localSize = 1L, isFolder = false, isPinned = false, isHydrated = true, lastSynced = Instant.now(),
    )

    private fun <T> inFile(query: String, read: (ResultSet) -> T): List<T> =
        DriverManager.getConnection("jdbc:sqlite:$file").use { c ->
            c.createStatement().use { st -> st.executeQuery(query).use { rs -> buildList { while (rs.next()) add(read(rs)) } } }
        }

    private fun assertReadsOnly(
        index: String,
        call: () -> Unit,
    ) {
        tap.sql.clear()
        call()
        val asked = tap.sql.filter { it.trimStart().startsWith("SELECT") && ("pending_upload=1" in it || "pending_local IS NOT NULL" in it) }
        assertEquals(1, asked.size, "precondition: the call asks once: ${tap.sql.toList()}")
        val plan = inFile("EXPLAIN QUERY PLAN ${asked.single()}") { it.getString("detail") }
        assertTrue(plan.isNotEmpty() && plan.all { index in it }, "expected $index only, got $plan for ${asked.single()}")
    }

    private fun assertPendingRowsComeFromTheirIndexes() {
        assertEquals(emptyList(), inFile("SELECT name FROM sqlite_schema WHERE name LIKE 'sqlite_stat%'") { it.getString(1) }, "precondition: no statistics")
        val uploads = "idx_sync_entries_pending_upload"
        assertReadsOnly(uploads) { assertEquals(pending, db.pendingUploadRows().map { it.path }.sorted()) }
        assertReadsOnly(uploads) { assertEquals(pending, db.pendingRowDetails().map { it.path }.sorted()) }
        assertReadsOnly(uploads) { assertEquals(pending, db.pendingUploadPaths()) }
        assertReadsOnly("idx_sync_entries_pending_local") { assertEquals(listOf("/d/synced7.txt" to "mark"), db.pendingLocalMarks().map { it.first.path to it.second }) }
        assertReadsOnly(uploads) { assertEquals(1, db.countWriteUploadFailed()) }
        assertReadsOnly(uploads) { db.resetKeepingPending() }
        assertEquals(pending, db.getAllEntries().map { it.path }.sorted(), "the reset keeps the pending rows")
    }

    @Test
    fun `without planner statistics the pending rows are read from their own indexes`() = assertPendingRowsComeFromTheirIndexes()

    @Test
    fun `an index created later does not take the pending rows over`() {
        // SQLite breaks a tie between two partial indexes by their age: in an older file the order can be another one.
        DriverManager.getConnection("jdbc:sqlite:$file").use { c ->
            c.createStatement().use { st ->
                st.executeUpdate("DROP INDEX idx_sync_entries_path_alive")
                st.executeUpdate("CREATE UNIQUE INDEX idx_sync_entries_path_alive ON sync_entries(path) WHERE status='EXISTS'")
            }
        }
        assertPendingRowsComeFromTheirIndexes()
    }

    @Test
    fun `a file without the two indexes is still read by a command that only reports`() {
        // A file of a version before the indexes: the columns are there, the two sparse indexes are not. A command that only reports
        // opens it read-only and gets neither, so its statements must run without the index they name on a writable open.
        db.close()
        DriverManager.getConnection("jdbc:sqlite:$file").use { c ->
            c.createStatement().use { st ->
                st.executeUpdate("DROP INDEX idx_sync_entries_pending_upload")
                st.executeUpdate("DROP INDEX idx_sync_entries_pending_local")
            }
        }
        tap.sql.clear()
        db = StateDatabase(file, readOnly = true, connector = tap)
        db.initialize()

        assertEquals(pending, db.pendingUploadPaths())
        assertEquals(pending, db.pendingUploadRows().map { it.path }.sorted())
        assertEquals(pending, db.pendingRowDetails().map { it.path }.sorted())
        assertEquals(listOf("/d/synced7.txt" to "mark"), db.pendingLocalMarks().map { it.first.path to it.second })
        assertEquals(1, db.countWriteUploadFailed())
        assertTrue(tap.sql.none { "INDEXED BY" in it }, "a read-only open names no index: ${tap.sql.filter { "INDEXED BY" in it }.toList()}")
    }
}
