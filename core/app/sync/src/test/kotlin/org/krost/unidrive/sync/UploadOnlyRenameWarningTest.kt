package org.krost.unidrive.sync

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/** #1751: an upload-only pass never moves local files, so the pass after a rename in the cloud brings the old name back. It says so. */
class UploadOnlyRenameWarningTest {
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider
    private lateinit var logged: ListAppender<ILoggingEvent>
    private val logger = LoggerFactory.getLogger(PlannedMoves::class.java) as Logger
    private val warnings = mutableListOf<String>()
    private val reporter =
        object : ProgressReporter by ProgressReporter.Silent {
            override fun onWarning(message: String) {
                warnings += message
            }
        }

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("upload-only-rename")
        db = StateDatabase(TestScratch.directory("upload-only-rename-db").resolve("state.db")).also { it.initialize() }
        provider = FakeCloudProvider()
        logged = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(logged)
    }

    @AfterTest
    fun tearDown() {
        logger.detachAppender(logged)
        db.close()
    }

    private suspend fun pass(
        direction: SyncDirection = SyncDirection.UPLOAD,
        propagateDeletes: Boolean = false,
    ) = SyncEngine(
        provider = provider,
        db = db,
        syncRoot = root,
        conflictPolicy = ConflictPolicy.KEEP_BOTH,
        reporter = reporter,
        syncDirection = direction,
        propagateDeletes = propagateDeletes,
    ).syncOnce()

    private fun file(
        path: String,
        content: String,
        id: String = "id-$path",
    ): CloudItem {
        provider.files[path] = content.toByteArray()
        return CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-28T12:00:00Z"), null, "hash-$content", null)
    }

    private fun folder(
        path: String,
        id: String = "id-$path",
    ) = CloudItem(id, path.substringAfterLast('/'), path, 0, true, null, null, null, null)

    private fun deliver(
        cursor: String,
        vararg items: CloudItem,
    ) {
        provider.deltaItems = items.toList()
        provider.deltaCursor = cursor
    }

    /** A synced file /a that the cloud renames to /b, and the upload-only pass that learns of it. */
    private suspend fun fileRenamedInTheCloud() {
        deliver("cursor-1", file("/a", "a1"))
        pass(SyncDirection.BIDIRECTIONAL)
        provider.files -= "/a"
        deliver("cursor-2", file("/b", "a1", "id-/a"))
        pass()
        assertEquals(emptyList(), warnings, "the pass that learns of the rename undoes nothing")
        deliver("cursor-3")
    }

    private suspend fun folderRenamedInTheCloud() {
        deliver("cursor-1", folder("/o", "folder-1"), file("/o/x", "x1"), file("/o/y", "y22"))
        pass(SyncDirection.BIDIRECTIONAL)
        provider.files -= listOf("/o/x", "/o/y")
        deliver("cursor-2", folder("/n", "folder-1"), file("/n/x", "x1", "id-/o/x"), file("/n/y", "y22", "id-/o/y"))
        pass()
        deliver("cursor-3")
    }

    private fun warning(
        from: String,
        to: String,
        deleted: String = "",
    ) = "$from was renamed to $to in the cloud. An upload-only pass keeps this computer's names, so the cloud gets $from back$deleted. " +
        "To keep a new name from the cloud, run a normal sync before the next upload-only one."

    @Test
    fun `an upload-only pass that undoes a cloud rename of a file warns once`() =
        runTest {
            fileRenamedInTheCloud()
            repeat(3) { pass() }
            assertEquals(listOf("/b" to "/a"), provider.movedPaths.toList(), "the local name wins, as before")
            assertEquals(listOf(warning("/a", "/b")), warnings)
        }

    @Test
    fun `a renamed folder gets one warning and not one per file`() =
        runTest {
            folderRenamedInTheCloud()
            repeat(3) { pass() }
            assertEquals(listOf("/n/x" to "/o/x", "/n/y" to "/o/y"), provider.movedPaths.sortedBy { it.first })
            assertEquals(listOf(warning("/o", "/n")), warnings)
        }

    @Test
    fun `the warning says that the renamed folder is deleted when deletes are propagated`() =
        runTest {
            folderRenamedInTheCloud()
            pass(propagateDeletes = true)
            assertEquals(listOf("/n"), provider.deletedPaths.toList())
            assertEquals(listOf(warning("/o", "/n", " and /n is deleted there")), warnings)
        }

    @Test
    fun `a file edited here under its old name warns too`() =
        runTest {
            fileRenamedInTheCloud()
            Files.writeString(root.resolve("a"), "edited")
            pass()
            assertEquals(listOf("/a"), provider.uploadedPaths.toList())
            assertEquals(listOf(warning("/a", "/b")), warnings)
        }

    @Test
    fun `the log line names the paths by their hash`() =
        runTest {
            fileRenamedInTheCloud()
            pass()
            val lines = logged.list.filter { it.level == Level.WARN }.map { it.formattedMessage }
            assertEquals(1, lines.size, "$lines")
            assertFalse(lines.single().contains("/a") || lines.single().contains("/b"), lines.single())
        }

    @Test
    fun `the user's own rename in an upload-only profile does not warn`() =
        runTest {
            deliver("cursor-1", file("/a", "a1"))
            pass(SyncDirection.BIDIRECTIONAL)
            Files.move(root.resolve("a"), root.resolve("q"))
            deliver("cursor-2")
            pass()
            assertEquals(listOf("/a" to "/q"), provider.movedPaths.toList())
            assertEquals(emptyList(), warnings)
        }

    @Test
    fun `the user's own new name for a file the cloud renamed does not warn`() =
        runTest {
            fileRenamedInTheCloud()
            Files.move(root.resolve("a"), root.resolve("q"))
            pass()
            assertEquals(listOf("/b" to "/q"), provider.movedPaths.toList())
            assertEquals(emptyList(), warnings)
        }

    @Test
    fun `a normal pass follows the rename and does not warn`() =
        runTest {
            fileRenamedInTheCloud()
            pass(SyncDirection.BIDIRECTIONAL)
            assertEquals(emptyList(), provider.movedPaths.toList())
            assertEquals("a1", Files.readString(root.resolve("b")))
            assertEquals(emptyList(), warnings)
        }
}
