package org.krost.unidrive.hydration

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.sync.JdbcStateDatabaseConnector
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.StateDatabaseConnector
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Statement
import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * gkrost/universal-drive-core#1717: the upload snapshot asked state.db twice more for every waiting row (its name block, its
 * recorded refusal), and any change of the database makes the snapshot stale. Every query that runs is counted here, a cached
 * statement each time it runs.
 */
class UploadSnapshotOneQueryTest {
    private class QueryLog : StateDatabaseConnector {
        val ran = ConcurrentLinkedQueue<String>()

        private fun wrap(c: Connection): Connection =
            object : Connection by c {
                override fun prepareStatement(sql: String): PreparedStatement {
                    val st = c.prepareStatement(sql)
                    return object : PreparedStatement by st {
                        override fun executeQuery(): ResultSet = st.executeQuery().also { ran += sql }
                    }
                }

                override fun createStatement(): Statement {
                    val st = c.createStatement()
                    return object : Statement by st {
                        override fun executeQuery(sql: String): ResultSet = st.executeQuery(sql).also { ran += sql }
                    }
                }
            }

        override fun open(path: Path?): Connection = wrap(JdbcStateDatabaseConnector.open(path))

        override fun openReadOnly(path: Path): Connection = wrap(JdbcStateDatabaseConnector.openReadOnly(path))
    }

    private val queries = QueryLog()
    private val db = StateDatabase(TestScratch.directory("ud-1717-db").resolve("state.db"), connector = queries).also { it.initialize() }
    private val engine =
        testHost(
            provider = MemProvider(),
            db = db,
            syncRoot = TestScratch.directory("ud-1717-root"),
            cacheRoot = TestScratch.directory("ud-1717-cache"),
        )

    private fun waiting(path: String) {
        db.upsertEntry(
            SyncEntry(
                path = path, remoteId = null, remoteHash = null, remoteSize = 0L, remoteModified = null, localMtime = 1L, localSize = 1L,
                isFolder = false, isPinned = false, isHydrated = true, lastSynced = Instant.parse("2026-01-01T00:00:00Z"),
            ),
        )
        val copy = engine.resolveCachePath(path)
        Files.createDirectories(copy.parent)
        Files.writeString(copy, "x")
    }

    private fun refused(
        path: String,
        reason: String,
    ) = db.markUploadRefused(path, "1|1|${Long.MAX_VALUE}|$reason", keepCloudBaseline = true)

    private fun failed(path: String) = db.markUploadFailed(path, Instant.parse("2026-01-02T00:00:00Z"))

    @Test
    fun `a snapshot of 1000 waiting rows runs one query for them`() =
        runTest {
            val hydration = HydrationImpl(engine, db, recoveryUploadScope = this)
            repeat(1000) { waiting("/q/f$it.txt") }
            queries.ran.clear()

            assertEquals(1000, hydration.uploadHealth().pending)

            val ran = queries.ran.toList()
            println("queries of a snapshot of 1000 waiting rows: ${ran.size}")
            assertEquals(1, ran.count { "pending_upload=1" in it }, "the rows themselves")
            assertEquals(emptyList(), ran.filter { "path=?" in it.replace(" ", "") }.distinct(), "nothing is asked per path")
        }

    @Test
    fun `plain, failed, deferred and refused rows are counted as before`() =
        runTest {
            val hydration = HydrationImpl(engine, db, recoveryUploadScope = this)
            fun rows(
                kind: String,
                count: Int,
                mark: (String) -> Unit = {},
            ) = repeat(count) { i -> "/$kind/f$i.txt".also { waiting(it) }.also(mark) }
            rows("plain", 5)
            rows("failed", 7) { failed(it) }
            rows("deferred-remote", 11) { refused(it, HydrationError.SpaceDeferred.REMOTE_SPACE_TOKEN) }
            rows("deferred-local", 2) { refused(it, HydrationError.SpaceDeferred.LOCAL_SPACE_TOKEN) }
            // A space refusal beside a failure on record counts as the failure; a refusal for another reason is no deferral.
            rows("deferred-failed", 3) { refused(it, HydrationError.SpaceDeferred.REMOTE_SPACE_TOKEN).also { _ -> failed(it) } }
            rows("refused", 13) { refused(it, "parent_gone: /gone") }
            rows("legacy", 1) { db.markUploadRefused(it, "1|1|${HydrationError.SpaceDeferred.REMOTE_SPACE_TOKEN}", keepCloudBaseline = true) }
            // One of two spellings of a name: kept local, no upload will take it. Any other name block still waits (and is failed).
            rows("twin", 17) { db.markNameBlocked(it, HydrationError.NAME_COLLIDES_TOKEN, "sibling|with a bar") }
            rows("blocked", 19) { db.markNameBlocked(it, "similar_name", null) }

            val health = hydration.uploadHealth()

            assertEquals(5 + 7 + 11 + 2 + 3 + 13 + 1 + 19, health.pending)
            assertEquals(7 + 3 + 19, health.failed)
            assertEquals(11 + 2, health.deferred)
            assertEquals(13, health.parentGone.count)
            assertEquals((0 until 17).map { "/twin/f$it.txt" }.sorted(), hydration.pendingUploadSplit().keptLocal.map { it.path }.sorted())
        }

    @Test
    fun `a mark that is cleared leaves the next snapshot`() =
        runTest {
            val hydration = HydrationImpl(engine, db, recoveryUploadScope = this)
            waiting("/a.txt")
            refused("/a.txt", HydrationError.SpaceDeferred.REMOTE_SPACE_TOKEN)
            assertEquals(1, hydration.uploadHealth().deferred)

            db.clearUploadRefusal("/a.txt")

            assertEquals(0 to 1, hydration.uploadHealth().let { it.deferred to it.pending })
        }
}
