package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.telemetry.HistoryQuery
import org.krost.unidrive.telemetry.TransferDirection
import org.krost.unidrive.telemetry.TransferHistory
import org.krost.unidrive.telemetry.TransferResult
import org.krost.unidrive.telemetry.TransferRow
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * #1708: a delete, rename, move or new folder made through the mount is a row of the history. The history is real (its own
 * temp `history.db`), the remote in memory.
 */
class NamespaceHistoryTest {
    private val base: Path = TestScratch.directory("ud-namespace-history")
    private val db = StateDatabase(base.resolve("state.db")).also { it.initialize() }
    private val history = TransferHistory.open("p1", base.resolve("history.db"))
    private val uploads = TestUploadScope()
    private val drive = MemProvider()
    private val engine =
        testHost(
            provider = drive,
            db = db,
            syncRoot = Files.createDirectories(base.resolve("root")),
            cacheRoot = base.resolve("cache"),
            cacheKey = "profile",
            excludePatterns = listOf("*.tmp"),
        )
    private val hydration = HydrationImpl(engine, db, recoveryUploadScope = uploads.scope, history = history)

    @AfterTest
    fun close() {
        try {
            uploads.drain()
        } finally {
            history.close()
            db.close()
            base.toFile().deleteRecursively()
        }
    }

    private suspend fun seedAndScan() {
        drive.seedFolder("/docs")
        drive.seed("/docs/a.txt", "a".toByteArray())
        drive.seed("/docs/b.txt", "b".toByteArray())
        engine.enumerateRemoteIntoState(reset = false)
    }

    // Newest first, as history.list answers.
    private fun rows(superseded: Boolean? = null): List<TransferRow> {
        assertTrue(history.flush(), "the history answers")
        return history.openReader().use { it.query(HistoryQuery(superseded = superseded)).rows }
    }

    private fun TransferRow.line() = "${direction.wire} $path ${result.wire}" + (errorClass?.let { " $it" } ?: "")

    private fun lines() = rows().map { it.line() }.sorted()

    private suspend fun writeNew(path: String) {
        val created = assertIs<CreateResult.Ok>(hydration.create("conn", "h1", path))
        Files.writeString(created.cachePath, "bytes")
        hydration.openForWrite("conn", "h1", path, created.cachePath)
        hydration.closeHandle("conn", "h1")
    }

    @Test
    fun `a deleted file and a recursively deleted folder are one row each`() =
        runBlocking<Unit> {
            seedAndScan()

            assertEquals(UnlinkResult.Ok, hydration.unlink("/docs/a.txt"))
            assertEquals(RmdirResult.Ok, hydration.rmdir("/docs", recursive = true))

            assertEquals(listOf("delete /docs success", "delete /docs/a.txt success"), lines())
            assertNotNull(rows().first().finishedAt)
        }

    @Test
    fun `a failed delete is a failed row, and the same failure asked again stays one row`() =
        runBlocking<Unit> {
            seedAndScan()
            drive.deleteFailure = RuntimeException("cloud said no")

            repeat(2) { assertIs<UnlinkResult.Failed>(hydration.unlink("/docs/a.txt")) }

            val row = rows().single()
            assertEquals("delete /docs/a.txt failed provider_error", row.line())
            assertEquals("cloud said no", row.errorMessage)

            drive.deleteFailure = null
            assertEquals(UnlinkResult.Ok, hydration.unlink("/docs/a.txt"))
            assertEquals(listOf("delete /docs/a.txt failed provider_error", "delete /docs/a.txt success"), lines())
        }

    @Test
    fun `a rename and a move carry the new path`() =
        runBlocking<Unit> {
            seedAndScan()

            assertEquals(RenameResult.Ok, hydration.rename("/docs/a.txt", "/docs/c.txt"))
            assertEquals(MkdirResult.Ok, hydration.mkdir("/other"))
            assertEquals(RenameResult.Ok, hydration.rename("/docs/c.txt", "/other/c.txt"))

            assertEquals(listOf("mkdir /other success", "rename /docs/c.txt success", "rename /other/c.txt success"), lines())
        }

    @Test
    fun `a new folder is one row, a failed one too, one that was there is none`() =
        runBlocking<Unit> {
            seedAndScan()

            assertEquals(MkdirResult.Ok, hydration.mkdir("/docs/new"))
            assertEquals(MkdirResult.Existed, hydration.mkdirParents("/docs/new"))
            drive.createFolderFailure = RuntimeException("folder refused")
            assertIs<MkdirResult.Failed>(hydration.mkdir("/docs/other"))

            assertEquals(listOf("mkdir /docs/new success", "mkdir /docs/other failed provider_error"), lines())
        }

    @Test
    fun `an answer the caller acts on itself leaves no row`() =
        runBlocking<Unit> {
            seedAndScan()

            assertIs<RmdirResult.NotEmpty>(hydration.rmdir("/docs"))
            assertEquals(UnlinkResult.PathIsFolder, hydration.unlink("/docs"))
            assertIs<UnlinkResult.Failed>(hydration.unlink("/docs/nothing.txt"))
            assertEquals(RenameResult.NewPathExists, hydration.rename("/docs/a.txt", "/docs/b.txt"))
            assertEquals(RenameResult.NewParentNotFound, hydration.rename("/docs/a.txt", "/none/a.txt"))
            assertEquals(RenameResult.OldPathNotFound, hydration.rename("/docs/nothing.txt", "/docs/x.txt"))
            hydration.rename("/docs/a.txt", "/docs/a.txt")

            assertEquals(emptyList(), lines())
        }

    @Test
    fun `a delete of a path whose upload runs is busy and leaves no row, the upload keeps its only one`() =
        runBlocking<Unit> {
            seedAndScan()
            val gate = CompletableDeferred<Unit>()
            drive.uploadGateForCreates = gate
            writeNew("/docs/new.txt")

            val busy = hydration.unlink("/docs/new.txt")
            gate.complete(Unit)
            uploads.drain()

            assertEquals(UnlinkResult.Busy, busy)
            assertEquals(listOf("upload /docs/new.txt success"), lines())
        }

    @Test
    fun `a cancelled delete leaves no row`() =
        runBlocking<Unit> {
            seedAndScan()
            val reached = CompletableDeferred<Unit>()
            drive.deleteReached = reached
            drive.deleteRelease = CompletableDeferred()

            val delete = async(Dispatchers.IO) { hydration.unlink("/docs/a.txt") }
            reached.await()
            delete.cancelAndJoin()

            assertEquals(emptyList(), lines())
        }

    @Test
    fun `an item the ignore rules keep local leaves no row`() =
        runBlocking<Unit> {
            seedAndScan()
            writeNew("/docs/scratch.tmp")
            val before = lines()

            assertEquals(RenameResult.Ok, hydration.rename("/docs/scratch.tmp", "/docs/other.tmp"))
            assertEquals(UnlinkResult.Ok, hydration.unlink("/docs/other.tmp"))

            assertEquals(before, lines())
            assertFalse(before.any { it.startsWith("delete") || it.startsWith("rename") })
        }

    @Test
    fun `without an open history the verbs answer as before`() =
        runBlocking<Unit> {
            seedAndScan()
            val bare = HydrationImpl(engine, db, recoveryUploadScope = uploads.scope)

            assertEquals(MkdirResult.Ok, bare.mkdir("/docs/new"))
            assertEquals(RenameResult.Ok, bare.rename("/docs/a.txt", "/docs/c.txt"))
            assertEquals(UnlinkResult.Ok, bare.unlink("/docs/c.txt"))
            assertEquals(RmdirResult.Ok, bare.rmdir("/docs", recursive = true))

            assertEquals(emptyList(), lines())
        }

    @Test
    fun `a failed delete does not hide the failed upload of its path, a done one does`() =
        runBlocking<Unit> {
            seedAndScan()
            val upload = history.begin(TransferDirection.UPLOAD, "/docs/a.txt")
            upload.finish(TransferResult.FAILED, errorClass = "IOException")
            val uploadRow = rows().single()
            val sortMs = assertNotNull(uploadRow.finishedAt)
            drive.deleteFailure = RuntimeException("cloud said no")
            Thread.sleep(5) // rows sort by the millisecond they ended
            hydration.unlink("/docs/a.txt")

            assertTrue(rows(superseded = false).any { it.direction == TransferDirection.UPLOAD })
            assertFalse(history.openReader().use { it.hasLaterRow("/docs/a.txt", sortMs, uploadRow.operationId) }, "the upload can be retried")

            drive.deleteFailure = null
            Thread.sleep(5)
            hydration.unlink("/docs/a.txt")

            assertEquals(listOf("delete /docs/a.txt success"), rows(superseded = false).map { it.line() })
            assertTrue(history.openReader().use { it.hasLaterRow("/docs/a.txt", sortMs, uploadRow.operationId) }, "nothing is left to retry")
        }

    // A never-uploaded row the rules keep local can still hold a copy in the cloud (the ghost the verb's own probe asks
    // for: no never_submitted record, or a recorded failure): the verb reaches the provider, so its answer — a cloud
    // delete or a failed probe — is a row's business, and a failed upload of the path must not stay retryable.
    @Test
    fun `the unlink of a ghost at a path the rules keep local is a row`() =
        runBlocking<Unit> {
            seedAndScan()
            writeNew("/docs/scratch.tmp")
            assertTrue(db.clearNeverSubmitted("/docs/scratch.tmp"))
            val upload = history.begin(TransferDirection.UPLOAD, "/docs/scratch.tmp")
            upload.finish(TransferResult.FAILED, errorClass = "IOException")
            val uploadRow = rows().single()
            val sortMs = assertNotNull(uploadRow.finishedAt)
            drive.seed("/docs/scratch.tmp", "bytes".toByteArray()) // the upload's bytes landed, the row never learned
            Thread.sleep(5) // rows sort by the millisecond they ended

            assertEquals(UnlinkResult.Ok, hydration.unlink("/docs/scratch.tmp"))
            assertTrue("/docs/scratch.tmp" in drive.deleted, "the ghost's cloud copy is deleted")

            assertEquals(listOf("delete /docs/scratch.tmp success"), rows(superseded = false).map { it.line() })
            assertTrue(history.openReader().use { it.hasLaterRow("/docs/scratch.tmp", sortMs, uploadRow.operationId) }, "nothing is left to retry")
        }

    @Test
    fun `a failed ghost probe of a kept-local path is a failed row`() =
        runBlocking<Unit> {
            seedAndScan()
            writeNew("/docs/scratch.tmp")
            assertTrue(db.clearNeverSubmitted("/docs/scratch.tmp"))
            drive.metadataFailure = RuntimeException("probe blip")

            assertIs<UnlinkResult.Failed>(hydration.unlink("/docs/scratch.tmp"))

            assertEquals(listOf("delete /docs/scratch.tmp failed provider_error"), lines())
            assertEquals("probe blip", rows().first().errorMessage)
        }

    @Test
    fun `a kept-local delete whose row proves no probe is owed leaves no row`() =
        runBlocking<Unit> {
            seedAndScan()
            writeNew("/docs/scratch.tmp")
            val before = lines()

            assertEquals(UnlinkResult.Ok, hydration.unlink("/docs/scratch.tmp"))

            assertEquals(before, lines())
        }

    @Test
    fun `the rename of a ghost at a path the rules keep local is a row`() =
        runBlocking<Unit> {
            seedAndScan()
            writeNew("/docs/scratch.tmp")
            assertTrue(db.clearNeverSubmitted("/docs/scratch.tmp"))
            drive.seed("/docs/scratch.tmp", "bytes".toByteArray())

            assertEquals(RenameResult.Ok, hydration.rename("/docs/scratch.tmp", "/docs/other.tmp"))
            assertTrue(drive.remote.containsKey("/docs/other.tmp"), "the ghost moved in the cloud")

            assertEquals(listOf("rename /docs/other.tmp success"), lines())
        }
}
