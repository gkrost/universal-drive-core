package org.krost.unidrive.sync

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlin.test.assertFalse
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import org.slf4j.LoggerFactory

/**
 * gkrost/unidrive-cli#575: against a provider that declares ImplicitFolders (S3), a folder that gets a file in the same pass is
 * not created (no marker object), a folder that stays empty is, and a folder whose file is deleted later is kept. One test per
 * invariant: the request count, the empty folder, the failed upload, the state rows and the emptied folder.
 */
class ImplicitFoldersTest {
    private lateinit var syncRoot: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider
    private lateinit var engine: SyncEngine

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("ud-575-root")
        db = StateDatabase(TestScratch.directory("ud-575-db").resolve("state.db"))
        db.initialize()
        provider = FakeCloudProvider().also { it.implicitFolders = true }
        engine = SyncEngine(provider = provider, db = db, syncRoot = syncRoot, conflictPolicy = ConflictPolicy.KEEP_BOTH, reporter = ProgressReporter.Silent)
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    private fun write(relative: String) {
        val file = syncRoot.resolve(relative)
        Files.createDirectories(file.parent)
        Files.writeString(file, "bytes of $relative")
    }

    @Test
    fun `uploading a b c txt writes no folder object for a or a b`() =
        runTest {
            write("a/b/c.txt")

            engine.syncOnce()

            assertEquals(listOf("/a/b/c.txt"), provider.uploadedPaths.toList(), "the file went up")
            assertEquals(emptyList(), provider.createdFolders.toList(), "no folder object for a folder that holds a file")
        }

    @Test
    fun `a folder implied by its upload still gets a state row, so the next pass does not read it as new`() =
        runTest {
            write("a/b/c.txt")

            engine.syncOnce()

            for (folder in listOf("/a", "/a/b")) {
                val row = assertNotNull(db.getEntry(folder), "row of $folder")
                assertTrue(row.isFolder, "$folder is a folder row")
                assertTrue(!row.remoteId.isNullOrEmpty(), "$folder carries the remote id of the provider")
            }
        }

    @Test
    fun `an empty folder the user made is still created`() =
        runTest {
            write("a/b/c.txt")
            Files.createDirectories(syncRoot.resolve("empty"))
            Files.createDirectories(syncRoot.resolve("a/also-empty"))

            engine.syncOnce()

            assertEquals(setOf("/empty", "/a/also-empty"), provider.createdFolders.toSet(), "only the folders that hold nothing")
            assertTrue(!db.getEntry("/empty")?.remoteId.isNullOrEmpty(), "and their rows carry the id of the created folder")
        }

    @Test
    fun `a folder whose upload failed is created at the end of the pass, not left invisible`() =
        runTest {
            write("a/c.txt")
            provider.uploadFailCount = 100

            engine.syncOnce()

            assertEquals(listOf("/a"), provider.createdFolders.toList(), "no file reached the folder, so it is created")
            assertTrue(!db.getEntry("/a")?.remoteId.isNullOrEmpty(), "and it has its row")
        }

    @Test
    fun `a folder emptied by deleting its last file stays as a folder object`() =
        runTest {
            write("a/c.txt")
            engine.syncOnce()
            assertEquals(emptyList(), provider.createdFolders.toList(), "set-up: the first pass made no folder object")

            Files.delete(syncRoot.resolve("a/c.txt"))
            engine.syncOnce()

            assertEquals(listOf("/a"), provider.createdFolders.toList(), "the folder is still there locally, so it keeps an object")
            assertTrue(Files.isDirectory(syncRoot.resolve("a")), "and the local folder was not touched")
        }

    @Test
    fun `a provider without implicit folders creates every folder as before`() =
        runTest {
            provider.implicitFolders = false
            write("a/b/c.txt")

            engine.syncOnce()

            assertEquals(setOf("/a", "/a/b"), provider.createdFolders.toSet())
        }

    private fun folderRow(
        path: String,
        remotePath: String? = null,
    ) = SyncEntry(
        path = path,
        remotePath = remotePath,
        remoteId = "id-$path",
        remoteHash = null,
        remoteSize = 0,
        remoteModified = null,
        localMtime = 0,
        localSize = 0,
        isFolder = true,
        isPinned = false,
        isHydrated = true,
        lastSynced = java.time.Instant.now(),
    )

    @Test
    fun `a folder emptied by moving its last file elsewhere stays as a folder object`() =
        runTest {
            Files.createDirectories(syncRoot.resolve("a"))
            Files.createDirectories(syncRoot.resolve("b"))
            db.upsertEntry(folderRow("/a"))
            val move = SyncAction.MoveRemote(path = "/b/only.txt", fromPath = "/a/only.txt", remoteId = "id-only")

            ImplicitFolders().keepEmptied(provider, listOf(move), db, PlaceholderManager(syncRoot))

            assertEquals(listOf("/a"), provider.createdFolders.toList(), "nothing is left under a/, the local folder is, so it keeps an object")
        }

    @Test
    fun `an emptied folder with another name remotely keeps its object at the remote path`() =
        runTest {
            Files.createDirectories(syncRoot.resolve("Bilder"))
            db.upsertEntry(folderRow("/Bilder", remotePath = "/Pictures"))

            ImplicitFolders().keepEmptied(provider, listOf(SyncAction.DeleteRemote("/Bilder/x.jpg")), db, PlaceholderManager(syncRoot))

            assertEquals(listOf("/Pictures"), provider.listChildrenCalls.toList(), "the listing asks the remote path")
            assertEquals(listOf("/Pictures"), provider.createdFolders.toList(), "the object goes where the folder lives remotely")
        }

    @Test
    fun `finishing a pass does work proportional to path depth, not to folders squared`() =
        runTest {
            val n = 200
            val uploadActions = (0 until n).map { SyncAction.Upload("/d$it/f.txt") }
            val folderActions = (0 until n).map { SyncAction.CreateRemoteFolder("/d$it") }
            for (i in 0 until n) {
                Files.createDirectories(syncRoot.resolve("d$i"))
                db.upsertEntry(folderRow("/d$i/f.txt").copy(isFolder = false))
            }
            val implicit = ImplicitFolders()
            implicit.plan(provider, uploadActions + folderActions, skipTransfers = false)
            folderActions.forEach { assertTrue(implicit.defer(it)) }

            implicit.finish(provider, db, PlaceholderManager(syncRoot))

            assertEquals(n, provider.implicitFolderCalls.size, "every folder holds its file, so no marker")
            assertTrue(implicit.pathChecks <= 8L * n, "path checks ${implicit.pathChecks} for $n sibling folders must stay near $n x depth")
        }

    @Test
    fun `a folder that could not be kept is named by hash and its failure by class`() =
        runTest {
            Files.createDirectories(syncRoot.resolve("Bilder"))
            db.upsertEntry(folderRow("/Bilder"))
            provider.listChildrenThrow["/Bilder"] = java.io.IOException("cannot list Bilder")
            val logger = LoggerFactory.getLogger(ImplicitFolders::class.java) as ch.qos.logback.classic.Logger
            val level = logger.level
            val appender = ListAppender<ILoggingEvent>().also { it.start() }
            logger.addAppender(appender)
            logger.level = ch.qos.logback.classic.Level.DEBUG
            try {
                ImplicitFolders().keepEmptied(provider, listOf(SyncAction.DeleteRemote("/Bilder/x.jpg")), db, PlaceholderManager(syncRoot))

                val lines = appender.list.map { it.level.toString() to it.formattedMessage }
                val line = lines.single { it.first == "WARN" }.second
                assertTrue("IOException" in line, line)
                assertFalse("Bilder" in line, line)
                assertTrue(lines.any { it.first == "DEBUG" && "Bilder" in it.second }, lines.toString())
            } finally {
                logger.detachAppender(appender)
                logger.level = level
                appender.stop()
            }
        }
}
