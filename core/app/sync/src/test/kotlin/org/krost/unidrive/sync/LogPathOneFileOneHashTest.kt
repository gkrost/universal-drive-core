package org.krost.unidrive.sync

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.AccessDeniedException
import java.nio.file.FileVisitResult
import java.nio.file.FileVisitor
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.text.Normalizer
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 follow-up to #1596: every WARN of `app/sync` that names a file under the sync root hashes its engine key
 * (`/` plus the NFC names relative to the root), the text the engine's own lines hash for that file. So two lines
 * about one file carry one hash, and an operator can match them. A hash of the absolute local path matched nothing.
 */
class LogPathOneFileOneHashTest {
    private lateinit var syncRoot: Path
    private lateinit var db: StateDatabase
    private lateinit var appender: ListAppender<ILoggingEvent>
    private val loggers = listOf(LocalScanner::class.java, LocalWatcher::class.java, SyncEngine::class.java, Reconciler::class.java)
    private val isWindows = System.getProperty("os.name", "").lowercase().contains("win")

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("ud-logpath-one-hash-root")
        db = StateDatabase(TestScratch.directory("ud-logpath-one-hash-db").resolve("state.db"))
        db.initialize()
        appender = ListAppender<ILoggingEvent>().also { it.start() }
        loggers.forEach { (LoggerFactory.getLogger(it) as Logger).addAppender(appender) }
    }

    @AfterTest
    fun tearDown() {
        loggers.forEach { (LoggerFactory.getLogger(it) as Logger).detachAppender(appender) }
        appender.stop()
        db.close()
    }

    private fun warns(start: String): List<String> =
        appender.list.filter { it.level == Level.WARN && it.formattedMessage.startsWith(start) }.map { it.formattedMessage }

    private fun walkFailingToOpen(dir: Path): (Path, FileVisitor<Path>) -> Unit =
        { start, visitor ->
            Files.walkFileTree(
                start,
                object : FileVisitor<Path> by visitor {
                    override fun preVisitDirectory(
                        d: Path,
                        attrs: BasicFileAttributes,
                    ): FileVisitResult {
                        if (d != dir) return visitor.preVisitDirectory(d, attrs)
                        visitor.visitFileFailed(d, AccessDeniedException(d.toString()))
                        return FileVisitResult.SKIP_SUBTREE
                    }
                },
            )
        }

    @Test
    fun `the_scanner_names_a_folder_it_cannot_open_by_the_hash_of_its_engine_key`() {
        val dir = Files.createDirectories(syncRoot.resolve("photos/locked"))

        LocalScanner(syncRoot, db, walkFileTree = walkFailingToOpen(dir)).scan()

        val warn = warns("Skipping unreadable file").single()
        assertTrue(warn.contains(LogPath.of("/photos/locked")), warn)
        assertFalse(warn.contains(LogPath.of(dir)), "not the hash of the absolute path: $warn")
    }

    @Test
    fun `the_watcher_names_a_folder_it_cannot_open_by_the_hash_of_its_engine_key`() {
        org.junit.Assume.assumeFalse("POSIX-only: chmod 000 makes the watch walk fail to open the folder", isWindows)
        val locked = Files.createDirectories(syncRoot.resolve("photos/locked"))
        Files.setPosixFilePermissions(locked, emptySet())
        org.junit.Assume.assumeFalse("the account reads a chmod 000 folder (root)", Files.isReadable(locked))
        val watcher = LocalWatcher(syncRoot, debounceMs = 50L)
        try {
            watcher.start()
        } finally {
            watcher.stop()
            Files.setPosixFilePermissions(locked, java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))
        }

        val warn = warns("Cannot watch").single()
        assertTrue(warn.contains(LogPath.of("/photos/locked")), warn)
        assertFalse(warn.contains(LogPath.of(locked)), "not the hash of the absolute path: $warn")
    }

    @Test
    fun `the_watcher_hashes_the_nfc_engine_key_of_a_decomposed_folder_name`() {
        org.junit.Assume.assumeFalse("POSIX-only: chmod 000 makes the watch walk fail to open the folder", isWindows)
        val decomposed = Normalizer.normalize("Café", Normalizer.Form.NFD)
        val locked = Files.createDirectories(syncRoot.resolve(decomposed))
        org.junit.Assume.assumeTrue("the file system keeps the decomposed name", Files.list(syncRoot).use { s -> s.anyMatch { it.fileName.toString() == decomposed } })
        Files.setPosixFilePermissions(locked, emptySet())
        org.junit.Assume.assumeFalse("the account reads a chmod 000 folder (root)", Files.isReadable(locked))
        val watcher = LocalWatcher(syncRoot, debounceMs = 50L)
        try {
            watcher.start()
        } finally {
            watcher.stop()
            Files.setPosixFilePermissions(locked, java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))
        }

        val warn = warns("Cannot watch").single()
        assertTrue(warn.contains(LogPath.of("/" + Normalizer.normalize("Café", Normalizer.Form.NFC))), warn)
    }

    @Test
    fun `the_scanner_and_the_engine_name_one_unreadable_folder_by_one_hash`() {
        org.junit.Assume.assumeFalse("POSIX-only: chmod 000 makes the folder unreadable", isWindows)
        val provider = FakeCloudProvider()
        val engine =
            SyncEngine(
                provider = provider,
                db = db,
                syncRoot = syncRoot,
                conflictPolicy = ConflictPolicy.KEEP_BOTH,
                reporter = ProgressReporter.Silent,
                useTrash = false,
            )
        runTest {
            provider.files["/locked/inner.txt"] = ByteArray(3)
            provider.deltaItems = listOf(item("/locked", isFolder = true), item("/locked/inner.txt", size = 3))
            provider.deltaCursor = "cursor-1"
            engine.syncOnce()
            val locked = syncRoot.resolve("locked")
            try {
                Files.setPosixFilePermissions(locked, emptySet())
                org.junit.Assume.assumeFalse("the account reads a chmod 000 folder (root)", Files.isReadable(locked))
                provider.files.clear()
                provider.deltaItems = listOf(item("/locked", isFolder = true, deleted = true), item("/locked/inner.txt", deleted = true))
                provider.deltaCursor = "cursor-2"
                engine.syncOnce()
            } finally {
                Files.setPosixFilePermissions(locked, java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"))
            }
        }

        val hash = LogPath.of("/locked")
        val scanner = warns("Skipping unreadable file").single()
        val reconciler = warns("Not deleting 1 local folder(s) the remote deleted").single()
        assertTrue(reconciler.contains(hash), reconciler)
        assertTrue(scanner.contains(hash), "the scanner's line carries the hash of the reconciler's line: $scanner / $reconciler")
    }

    private fun item(
        path: String,
        size: Long = 100,
        isFolder: Boolean = false,
        deleted: Boolean = false,
    ) = CloudItem(
        id = "id-$path",
        name = path.substringAfterLast('/'),
        path = path,
        size = size,
        isFolder = isFolder,
        modified = Instant.parse("2026-01-01T00:00:00Z"),
        created = Instant.parse("2026-01-01T00:00:00Z"),
        hash = if (isFolder) null else "h-$path",
        mimeType = null,
        deleted = deleted,
    )
}
