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
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 (S7, `engine-core` group): the enumeration's WARN lines name a cloud path only as its `LogPath` hash —
 * the deferred reap, the cache copy that cannot follow its row (which also carried `e.message`, a local cache
 * path), and the cache copy that stands where the cloud now has a folder. The clear paths and the message stay on
 * the DEBUG lines beside them. The tests run on whatever key the process holds, which is enough to prove the hash
 * within one process.
 */
class RemoteEnumerationLogPathTest {
    private lateinit var tmp: Path
    private lateinit var db: StateDatabase
    private val provider = Tree()
    private val logger = LoggerFactory.getLogger(RemoteEnumerationLogPathTest::class.java) as Logger
    private val appender = ListAppender<ILoggingEvent>()

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-enumeration-logpath")
        db = StateDatabase(tmp.resolve("state.db"))
        db.initialize()
        appender.start()
        logger.addAppender(appender)
    }

    @AfterTest
    fun tearDown() {
        logger.detachAppender(appender)
        appender.stop()
        db.close()
        tmp.toFile().deleteRecursively()
    }

    private fun cachePath(path: String): Path = tmp.resolve("cache").resolve(path.removePrefix("/"))

    private var uploadInFlight: (path: String) -> Boolean = { false }

    private fun enumeration() =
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
                        ),
                    options = RemoteGather.Options(providerId = "test"),
                    listener = object : RemoteGather.Listener {},
                    log = logger,
                ),
            db = db,
            tracker = EnumerationTracker(),
            reapGuards = RemoteEnumeration.ReapGuards(uploadInFlight = { uploadInFlight(it) }, cachePathOf = ::cachePath),
            log = logger,
        )

    private fun warns(): List<String> = appender.list.filter { it.level == Level.WARN }.map { it.formattedMessage }

    private fun debugs(): List<String> = appender.list.filter { it.level == Level.DEBUG }.map { it.formattedMessage }

    private fun file(
        id: String,
        path: String,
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
    )

    private fun folder(
        id: String,
        path: String,
    ) = file(id, path).copy(isFolder = true, size = 0, hash = null)

    private fun writeCacheCopy(
        path: String,
        mtime: Instant,
    ) {
        val file = cachePath(path)
        Files.createDirectories(file.parent)
        Files.writeString(file, "bytes")
        Files.setLastModifiedTime(file, FileTime.from(mtime))
    }

    // A first full listing, then a delta that carries only what changed; the first listing's log is dropped.
    private suspend fun listTree(vararg items: CloudItem) {
        provider.fullListing = true
        provider.items = items.toList()
        assertTrue(enumeration().enumerate(reset = false).ok)
        appender.list.clear()
    }

    private suspend fun deliver(vararg items: CloudItem) {
        provider.items = items.toList()
        assertTrue(enumeration().enumerate(reset = false).ok)
    }

    @Test
    fun `a deferred reap warns with the path hashed`() = runTest {
        provider.items = listOf(file("1", "/f.txt"))
        uploadInFlight = { path -> path == "/f.txt" }
        assertTrue(enumeration().enumerate(reset = false).ok)
        appender.list.clear()

        provider.items = emptyList()
        assertTrue(enumeration().enumerate(reset = false).ok)

        val warn = warns().single { "deferring reap" in it }
        assertTrue(warn.contains(LogPath.of("/f.txt")), warn)
        assertFalse(warn.contains("/f.txt"), warn)
    }

    @Test
    fun `a deferred reap logs the clear path at debug`() = runTest {
        provider.items = listOf(file("1", "/f.txt"))
        uploadInFlight = { path -> path == "/f.txt" }
        assertTrue(enumeration().enumerate(reset = false).ok)
        appender.list.clear()

        provider.items = emptyList()
        assertTrue(enumeration().enumerate(reset = false).ok)

        assertTrue(debugs().any { "deferring reap" in it && "/f.txt" in it })
    }

    @Test
    fun `a cache copy that cannot follow warns with both paths hashed and no message`() = runTest {
        listTree(folder("A", "/A"), file("b", "/A/b.txt"))
        writeCacheCopy("/A/b.txt", Instant.now().plusSeconds(60))
        // A regular file where the moved copy's new parent would be: creating the parent fails.
        Files.createDirectories(tmp.resolve("cache"))
        Files.writeString(tmp.resolve("cache").resolve("New"), "in the way")

        deliver(folder("A", "/A"), file("b", "/New/b.txt"))

        val warn = warns().single { "could not follow the row" in it }
        assertTrue(warn.contains(LogPath.of("/A/b.txt")), warn)
        assertFalse(warn.contains("/A/b.txt"), warn)
        assertTrue(warn.contains(LogPath.of("/New/b.txt")), warn)
        assertFalse(warn.contains("/New/b.txt"), warn)
        assertTrue(warn.contains("FileAlreadyExistsException"), warn)
        assertFalse(warn.contains(cachePath("/New").toString()), warn)
    }

    @Test
    fun `a cache copy that cannot follow logs both clear paths and the message at debug`() = runTest {
        listTree(folder("A", "/A"), file("b", "/A/b.txt"))
        writeCacheCopy("/A/b.txt", Instant.now().plusSeconds(60))
        Files.createDirectories(tmp.resolve("cache"))
        Files.writeString(tmp.resolve("cache").resolve("New"), "in the way")

        deliver(folder("A", "/A"), file("b", "/New/b.txt"))

        val debug = debugs().single { "could not follow the row" in it }
        assertTrue(debug.contains("/A/b.txt"), debug)
        assertTrue(debug.contains("/New/b.txt"), debug)
        // The full message is the local cache path the copy could not follow to.
        assertTrue(debug.contains(cachePath("/New").toString()), debug)
    }

    @Test
    fun `a cache copy that stands where a folder appears warns with the path hashed`() = runTest {
        listTree(file("1", "/f.txt"))
        writeCacheCopy("/f.txt", Instant.now().plusSeconds(60))

        deliver(folder("2", "/f.txt"))

        val warn = warns().single { "may hold the only copy of an edit" in it }
        assertTrue(warn.contains(LogPath.of("/f.txt")), warn)
        assertFalse(warn.contains("/f.txt"), warn)
    }

    @Test
    fun `a cache copy that stands where a folder appears logs the clear path at debug`() = runTest {
        listTree(file("1", "/f.txt"))
        writeCacheCopy("/f.txt", Instant.now().plusSeconds(60))

        deliver(folder("2", "/f.txt"))

        assertTrue(debugs().any { "may hold the only copy of an edit" in it && "/f.txt" in it })
    }

    private class Tree : CloudProvider {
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
