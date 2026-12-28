package org.krost.unidrive.engine

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.EnumerationTracker
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#630, the remote half: a rename the cloud made reaches the mount's enumeration as a same-id item under a new
 * path, and the daemon log names it once, old and new path together (`remote_change state=renamed`, and one INFO line), instead
 * of a `changed` line for each end. The provider here keeps its ids stable across a rename (Internxt, OneDrive); localfs cannot
 * produce this case, its id is the path.
 */
class RemoteEnumerationRenameTrailTest {
    private lateinit var tmp: Path
    private lateinit var db: StateDatabase
    private val provider = StableIdProvider()
    private val trash = TrashNamespace(ignoreCase = false)

    private val enumerationLogger = LoggerFactory.getLogger(RemoteEnumerationRenameTrailTest::class.java) as Logger
    private val eventLogger = LoggerFactory.getLogger(FileEvents.LOGGER_NAME) as Logger
    private val appender = ListAppender<ILoggingEvent>()
    private var savedEventLevel: Level? = null

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-630-remote-rename")
        db = StateDatabase(tmp.resolve("state.db"))
        db.initialize()
        savedEventLevel = eventLogger.level
        eventLogger.level = Level.DEBUG
        appender.start()
        enumerationLogger.addAppender(appender)
        eventLogger.addAppender(appender)
    }

    @AfterTest
    fun tearDown() {
        enumerationLogger.detachAppender(appender)
        eventLogger.detachAppender(appender)
        appender.stop()
        eventLogger.level = savedEventLevel
        db.close()
        tmp.toFile().deleteRecursively()
    }

    private fun enumeration(localTopAliases: (Map<String, CloudItem>) -> Map<String, String> = { emptyMap() }) =
        RemoteEnumeration(
            gather =
                RemoteGather(
                    provider = provider,
                    db = db,
                    guard =
                        RemoteOperationGuard(
                            standingScope = emptyList(),
                            syncPaths = emptyList(),
                            excludePatterns = emptyList(),
                            maxConcurrentTransfers = 2,
                            matchesGlob = { _, _ -> false },
                            trash = trash,
                        ),
                    options = RemoteGather.Options(providerId = "test"),
                    listener = object : RemoteGather.Listener {},
                    localTopAliases = localTopAliases,
                    log = enumerationLogger,
                ),
            db = db,
            tracker = EnumerationTracker(),
            reapGuards = RemoteEnumeration.ReapGuards(cachePathOf = { tmp.resolve("cache").resolve(it.removePrefix("/")) }),
            log = enumerationLogger,
        )

    private fun file(
        id: String,
        path: String,
        trashed: Boolean = false,
        parentId: String? = null,
    ) = CloudItem(
        id = id,
        name = path.substringAfterLast('/'),
        path = path,
        size = 7,
        isFolder = false,
        modified = Instant.parse("2026-11-11T09:00:00Z"),
        created = null,
        hash = "hash-$id",
        mimeType = null,
        parentId = parentId,
        trashed = trashed,
    )

    private fun folder(
        id: String,
        path: String,
        trashed: Boolean = false,
        parentId: String? = null,
    ) = file(id, path, trashed, parentId).copy(isFolder = true, size = 0, hash = null)

    // A first full listing of the tree, then deltas that carry what changed only; the log of the first listing is dropped.
    private suspend fun listTree(vararg items: CloudItem) {
        provider.fullListing = false
        provider.items = items.toList()
        assertTrue(enumeration().enumerate(reset = false).ok)
        appender.list.clear()
    }

    private suspend fun deliver(vararg items: CloudItem) {
        provider.items = items.toList()
        assertTrue(enumeration().enumerate(reset = false).ok)
    }

    private fun messages() = appender.list.map { it.formattedMessage }

    private fun remoteChanges() = messages().filter { it.startsWith("file_event phase=remote_change ") }

    private fun renamed() = remoteChanges().filter { " state=renamed " in it }

    private fun renameLines(level: Level) = appender.list.filter { it.level == level && it.formattedMessage.startsWith("rename seen in the cloud: ") }.map { it.formattedMessage }

    private fun infoRenames() = renameLines(Level.INFO)

    private fun hashed(path: String) = LogPath.of(path)

    @Test
    fun `a file renamed in the cloud is one renamed line with the old path, and neither end is reported as changed`() =
        runTest {
            listTree(folder("x", "/x"), file("1", "/x/Dates.7z"))

            deliver(file("1", "/x/_Dates.7z"))

            assertEquals(listOf("file_event phase=remote_change path=\"/x/_Dates.7z\" state=renamed from=/x/Dates.7z kind=file"), remoteChanges())
            assertTrue(remoteChanges().none { " state=changed" in it || " state=new" in it }, "no changed or new line for either end")
            assertEquals(listOf("rename seen in the cloud: file ${hashed("/x/Dates.7z")} -> ${hashed("/x/_Dates.7z")}"), infoRenames())
        }

    @Test
    fun `a folder renamed in the cloud is one line, the rows below it none, when the delta names the folder alone`() =
        runTest {
            listTree(folder("A", "/A"), file("a", "/A/a.txt"), folder("s", "/A/sub"), file("b", "/A/sub/b.txt"))

            deliver(folder("A", "/B"))

            assertEquals("b", db.getEntry("/B/sub/b.txt")?.remoteId, "the subtree moved")
            assertEquals(listOf("file_event phase=remote_change path=\"/B\" state=renamed from=/A kind=folder"), remoteChanges())
            assertEquals(listOf("rename seen in the cloud: folder ${hashed("/A")} -> ${hashed("/B")}"), infoRenames())
        }

    @Test
    fun `a folder renamed in the cloud is one line, the rows below it none, when the delta names every row below it too`() =
        runTest {
            listTree(folder("A", "/A"), file("a", "/A/a.txt"), folder("s", "/A/sub"), file("b", "/A/sub/b.txt"))

            deliver(folder("A", "/B"), file("a", "/B/a.txt"), folder("s", "/B/sub"), file("b", "/B/sub/b.txt"))

            assertEquals(listOf("file_event phase=remote_change path=\"/B\" state=renamed from=/A kind=folder"), remoteChanges())
        }

    @Test
    fun `a child renamed on its own inside a folder renamed in the same delta keeps its own line, from its old path`() =
        runTest {
            listTree(folder("A", "/A"), file("c", "/A/c.txt"), file("k", "/A/k.txt"))

            deliver(folder("A", "/B"), file("c", "/B/d.txt"))

            assertEquals("c", db.getEntry("/B/d.txt")?.remoteId)
            assertEquals(
                listOf(
                    "file_event phase=remote_change path=\"/B\" state=renamed from=/A kind=folder",
                    "file_event phase=remote_change path=\"/B/d.txt\" state=renamed from=/A/c.txt kind=file",
                ),
                remoteChanges(),
                "the child names its path before both renames; the row that only moved along has no line",
            )
        }

    @Test
    fun `two files that swap their names through a parking name are two renames, and the parking name is never shown`() =
        runTest {
            listTree(file("a", "/a.txt"), file("b", "/b.txt"))

            deliver(file("a", "/b.txt"), file("b", "/a.txt"))

            assertEquals("a", db.getEntry("/b.txt")?.remoteId)
            assertEquals("b", db.getEntry("/a.txt")?.remoteId)
            assertEquals(
                listOf(
                    "file_event phase=remote_change path=\"/a.txt\" state=renamed from=/b.txt kind=file",
                    "file_event phase=remote_change path=\"/b.txt\" state=renamed from=/a.txt kind=file",
                ),
                remoteChanges(),
            )
            assertTrue(messages().none { "unidrive-rename" in it }, messages().joinToString("\n"))
        }

    @Test
    fun `an unchanged re-delivery of a renamed item says nothing again`() =
        runTest {
            listTree(file("1", "/a.txt"))
            deliver(file("1", "/b.txt"))
            assertEquals(1, renamed().size)
            appender.list.clear()

            deliver(file("1", "/b.txt"))

            assertEquals(emptyList(), remoteChanges())
            assertEquals(emptyList(), infoRenames())
        }

    @Test
    fun `an item moved into the trash namespace is no rename`() =
        runTest {
            provider.fullListing = true
            provider.items = listOf(file("keep", "/Live/keep.txt"), file("ph", "/Old/p.txt", parentId = "t1"))
            assertTrue(enumeration().enumerate(reset = false).ok)
            appender.list.clear()

            provider.items =
                listOf(
                    file("keep", "/Live/keep.txt"),
                    folder("t1", "/Old", trashed = true, parentId = "drive-root"),
                    file("ph", "/Old/p.txt", trashed = true, parentId = "t1"),
                )
            assertTrue(enumeration().enumerate(reset = false).ok)

            assertEquals("ph", db.getEntry("/Papierkorb/Old/p.txt")?.remoteId, "the row moved into the namespace")
            assertEquals(emptyList(), renamed())
            assertEquals(emptyList(), infoRenames())
        }

    @Test
    fun `a path with a quote or a backslash is quoted and escaped in the event`() =
        runTest {
            listTree(file("1", "/q/say \"hi\".txt"))

            deliver(file("1", "/q/back\\slash.txt"))

            assertEquals(listOf("file_event phase=remote_change path=\"/q/back\\\\slash.txt\" state=renamed from=\"/q/say \\\"hi\\\".txt\" kind=file"), remoteChanges())
            assertEquals(listOf("rename seen in the cloud: file ${hashed("/q/say \"hi\".txt")} -> ${hashed("/q/back\\slash.txt")}"), infoRenames())
        }

    // The gather refuses a cloud path with a control character before the merge, so no enumeration carries one this far; the
    // lines are pinned on their own so that a newline can never split one should such a path ever arrive.
    @Test
    fun `a path with a newline is escaped in the event and never splits the INFO line`() {
        val renames = RemoteRenames(listOf(RemoteRenames.Rename(from = "/old\nname.txt", to = "/new\nname.txt", folder = false)), setOf("/old\nname.txt", "/new\nname.txt"))

        logRemoteChanges(setOf("/old\nname.txt", "/new\nname.txt"), emptySet(), renames, enumerationLogger)

        assertEquals(listOf("file_event phase=remote_change path=\"/new\\nname.txt\" state=renamed from=\"/old\\nname.txt\" kind=file"), remoteChanges())
        assertEquals(listOf("rename seen in the cloud: file ${hashed("/old\nname.txt")} -> ${hashed("/new\nname.txt")}"), infoRenames())
        assertEquals(listOf("rename seen in the cloud: file /old?name.txt -> /new?name.txt"), renameLines(Level.DEBUG))
        assertTrue(messages().none { '\n' in it }, "no log line is split")
    }

    @Test
    fun `with DEBUG off the rename is still in the INFO log, beside the file summary`() =
        runTest {
            eventLogger.level = Level.INFO
            listTree(file("1", "/a.txt"))

            deliver(file("1", "/b.txt"))

            assertEquals(emptyList(), remoteChanges(), "the events themselves are DEBUG")
            assertEquals(listOf("rename seen in the cloud: file ${hashed("/a.txt")} -> ${hashed("/b.txt")}"), infoRenames())
            assertTrue(messages().any { it.startsWith("file_summary scan=mount-enumeration remote_changes=1 ") }, messages().joinToString("\n"))
        }

    @Test
    fun `a rename in the cloud to a name ending in the parking suffix is a rename, the suffix being a name like any other`() =
        runTest {
            listTree(file("1", "/notes"))

            deliver(file("1", "/notes.unidrive-rename"))

            assertEquals(listOf("file_event phase=remote_change path=\"/notes.unidrive-rename\" state=renamed from=/notes kind=file"), remoteChanges())
        }

    @Test
    fun `a rename inside a cloud folder whose name ends in the parking suffix is a rename`() =
        runTest {
            listTree(folder("d", "/d.unidrive-rename"), file("1", "/d.unidrive-rename/a.txt"))

            deliver(file("1", "/d.unidrive-rename/b.txt"))

            assertEquals(
                listOf("file_event phase=remote_change path=\"/d.unidrive-rename/b.txt\" state=renamed from=/d.unidrive-rename/a.txt kind=file"),
                remoteChanges(),
            )
        }

    @Test
    fun `a rename under a top-level folder the mirror shows under a local alias is named by the same paths as its changed lines`() =
        runTest {
            val aliased = { _: Map<String, CloudItem> -> mapOf("Bilder" to "Pictures") }
            provider.fullListing = false
            provider.items = listOf(folder("p", "/Bilder"), file("1", "/Bilder/a.jpg"))
            assertTrue(enumeration(aliased).enumerate(reset = false).ok)
            appender.list.clear()

            provider.items = listOf(file("1", "/Bilder/b.jpg"))
            assertTrue(enumeration(aliased).enumerate(reset = false).ok)

            assertEquals("1", db.getEntry("/Pictures/b.jpg")?.remoteId)
            assertEquals(listOf("file_event phase=remote_change path=\"/Pictures/b.jpg\" state=renamed from=/Pictures/a.jpg kind=file"), remoteChanges())
        }

    private fun row(
        path: String,
        id: String,
        remotePath: String? = null,
    ) = SyncEntry(
        path = path,
        remotePath = remotePath,
        remoteId = id,
        remoteHash = "h",
        remoteSize = 7,
        remoteModified = null,
        localMtime = null,
        localSize = null,
        isFolder = false,
        isPinned = false,
        isHydrated = false,
        lastSynced = Instant.parse("2026-11-11T09:00:00Z"),
    )

    @Test
    fun `a row that ended at the allocator's parking step is no rename`() {
        db.upsertEntry(row("/a.txt.unidrive-rename", "1"))

        val renames = RemoteRenames.of(listOf(RemoteGather.RemoteMerge.Move("/a.txt", "/a.txt.unidrive-rename", parked = true)), db)

        assertEquals(emptyList(), renames.renames.map { it.from to it.to })
    }

    @Test
    fun `a twin whose decoration came or went while its cloud path stayed is no rename`() {
        db.upsertEntry(row("/top (dup-bbbbbbbb).txt", "1", remotePath = "/top.txt"))
        db.upsertEntry(row("/other.txt", "2"))

        val renames =
            RemoteRenames.of(
                listOf(
                    RemoteGather.RemoteMerge.Move("/top.txt", "/top (dup-bbbbbbbb).txt"),
                    RemoteGather.RemoteMerge.Move("/other (dup-cccccccc).txt", "/other.txt"),
                ),
                db,
            )

        assertEquals(emptyList(), renames.renames.map { it.from to it.to })
    }

    private class StableIdProvider : CloudProvider {
        override val allowsDuplicateNames = false
        var items: List<CloudItem> = emptyList()
        var fullListing = true
        private var listings = 0

        override val id = "test"
        override val displayName = "test"
        override var isAuthenticated = true

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun authenticate() {}

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage {
            listings++
            return DeltaPage(items = items, cursor = "c$listings", hasMore = false)
        }

        override val deltaIsFullListing: Boolean get() = fullListing

        override suspend fun listChildren(path: String): List<CloudItem> = error("not used")

        override suspend fun getMetadata(path: String): CloudItem = error("not used")

        override suspend fun download(
            remotePath: String,
            destination: Path,
        ): Long = error("not used")

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")

        override suspend fun delete(
            remotePath: String,
            ifMatchETag: String?,
        ) = error("not used")

        override suspend fun createFolder(path: String): CloudItem = error("not used")

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = error("not used")

        override suspend fun quota(): QuotaInfo = error("not used")
    }
}
