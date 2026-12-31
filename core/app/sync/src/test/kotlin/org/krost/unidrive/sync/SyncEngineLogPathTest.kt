package org.krost.unidrive.sync

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.InsufficientRemoteSpaceException
import org.krost.unidrive.NameRefusedException
import org.krost.unidrive.PermanentUploadFailureException
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 (S7, `sync` group): the three refusal WARN lines of the sync engine name a cloud path only as its
 * `LogPath` hash; the clear path and the provider's full message stay on the DEBUG line beside each WARN.
 * The tests run on `LogPath`'s per-process fallback key — no [LogPath.use] here — which is enough to prove
 * the hash within one process.
 */
class SyncEngineLogPathTest {
    private lateinit var syncRoot: Path
    private lateinit var provider: FakeCloudProvider
    private lateinit var appender: ListAppender<ILoggingEvent>
    private val databases = mutableListOf<StateDatabase>()

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("unidrive-logpath-test")
        provider = FakeCloudProvider()
        val logger = LoggerFactory.getLogger(SyncEngine::class.java) as Logger
        appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
    }

    @AfterTest
    fun tearDown() {
        (LoggerFactory.getLogger(SyncEngine::class.java) as Logger).detachAppender(appender)
        appender.stop()
        databases.forEach { it.close() }
    }

    @Test
    fun `a_permanent_download_failure_warns_with_the_path_hash_and_no_clear_name`() =
        runTest {
            provider.deltaItems = listOf(cloudItem("/dead.txt"))
            provider.beforeDownload = {
                throw RemoteContentRefusedDownloadException(
                    "Internxt shard URL for dead.txt.mirror.unidrive-tmp is not https; refusing to download " +
                        "over an unprotected connection",
                    reason = "shard url is not https",
                )
            }
            engine().syncOnce()

            val warn = warnLine("Permanent download failure")
            assertTrue(warn.contains(LogPath.of("/dead.txt")), warn)
            assertFalse(warn.contains("/dead.txt"), warn)
            assertFalse(warn.contains("dead.txt"), warn)
            assertFalse(warn.contains("mirror.unidrive-tmp"), warn)
        }

    @Test
    fun `a_permanent_upload_refusal_warns_with_the_path_hash_and_no_clear_name`() =
        runTest {
            provider.deltaItems = emptyList()
            Files.writeString(syncRoot.resolve("letter.txt"), "content")
            provider.uploadThrowByPath["/letter.txt"] =
                NameRefusedException(
                    "the drive treats letter.txt as identical to its sibling",
                    reason = NameRefusedException.SIMILAR_NAME,
                    sibling = "letter (1).txt",
                )
            engine().syncOnce()

            val warn = warnLine("Permanent upload refusal")
            assertTrue(warn.contains(LogPath.of("/letter.txt")), warn)
            assertFalse(warn.contains("/letter.txt"), warn)
            assertFalse(warn.contains("letter.txt"), warn)
            assertFalse(warn.contains("letter (1).txt"), warn)
        }

    @Test
    fun `a_deferred_transfer_warns_with_the_path_hash_and_no_clear_name`() =
        runTest {
            provider.deltaItems = emptyList()
            Files.writeString(syncRoot.resolve("big.bin"), "content")
            provider.uploadThrowByPath["/big.bin"] = InsufficientRemoteSpaceException(
                "Internxt refused the upload of /big.bin: the account's storage is full (420: Max space used)",
            )
            engine().syncOnce()

            val warn = warnLine("Deferred")
            assertTrue(warn.contains(LogPath.of("/big.bin")), warn)
            assertFalse(warn.contains("/big.bin"), warn)
            assertFalse(warn.contains("big.bin"), warn)
            // "Max space used" is the message's status sentence; no hash can carry it ("420" could: it is hex).
            assertFalse(warn.contains("Max space used"), warn)
        }

    // #1375: a refusal that carries the provider's path-free figures (the drive's remaining room, the upload's size)
    // has them said in the WARN line, still without a clear name or path anywhere in it.
    @Test
    fun `a_space_refusal_warns_with_the_provider_s_figures_and_no_clear_name`() =
        runTest {
            provider.deltaItems = emptyList()
            Files.writeString(syncRoot.resolve("spaced.bin"), "content")
            provider.uploadThrowByPath["/spaced.bin"] = InsufficientRemoteSpaceException(
                "Internxt refused the upload of /spaced.bin: the account's storage is full (420: Max space used)",
                detail = "(420: Max space used) the drive reports 135741824 bytes free; this upload needs 7 bytes",
            )
            engine().syncOnce()

            val warn = warnLine("Deferred")
            assertTrue(warn.contains(LogPath.of("/spaced.bin")), warn)
            assertTrue(warn.contains("the drive reports 135741824 bytes free"), "the remaining figure is said: $warn")
            assertTrue(warn.contains("this upload needs 7 bytes"), "the upload's size is said: $warn")
            assertFalse(warn.contains("/spaced.bin"), warn)
            assertFalse(warn.contains("spaced.bin"), warn)
        }

    @Test
    fun `the_clear_path_and_the_full_message_are_logged_at_debug_beside_each_warn`() =
        runTest {
            downloadRefused()
            engine().syncOnce()
            debugLine("Permanent download failure", "/dead.txt", "mirror.unidrive-tmp")

            provider = FakeCloudProvider()
            provider.deltaItems = emptyList()
            Files.writeString(syncRoot.resolve("letter.txt"), "content")
            provider.uploadThrowByPath["/letter.txt"] =
                PermanentUploadFailureException("Internxt shard URL is not https; refusing to upload over an unprotected connection")
            engine().syncOnce()
            debugLine("Permanent upload refusal", "/letter.txt", "shard URL is not https")

            provider = FakeCloudProvider()
            provider.deltaItems = emptyList()
            Files.writeString(syncRoot.resolve("big.bin"), "content")
            provider.uploadThrowByPath["/big.bin"] = InsufficientRemoteSpaceException(
                "Internxt refused the upload of /big.bin: the account's storage is full (420: Max space used)",
            )
            engine().syncOnce()
            debugLine("Deferred", "/big.bin", "Max space used")
        }

    @Test
    fun `a_refusal_that_carries_a_reason_names_the_reason_in_the_warn`() =
        runTest {
            downloadRefused()
            engine().syncOnce()

            val warn = warnLine("Permanent download failure")
            assertTrue(warn.contains("shard url is not https"), warn)
            assertFalse(warn.contains("RemoteContentRefusedDownloadException"), warn)
        }

    // The refusal of the issue's live log: the provider's message names the temporary file, the `reason` does not.
    private fun downloadRefused() {
        provider.deltaItems = listOf(cloudItem("/dead.txt"))
        provider.beforeDownload = {
            throw RemoteContentRefusedDownloadException(
                "Internxt shard URL for dead.txt.mirror.unidrive-tmp is not https; refusing to download " +
                    "over an unprotected connection",
                reason = "shard url is not https",
            )
        }
    }

    @Test
    fun `settled_touched_folder_deletes_are_logged_with_the_path_hash_and_no_clear_name`() {
        val logger = LoggerFactory.getLogger("org.krost.unidrive.sync.TouchedFolderConflicts") as Logger
        logger.addAppender(appender)
        try {
            val folder = cloudItem("/Old name").copy(isFolder = true, size = 0)
            val row =
                SyncEntry(
                    path = folder.path,
                    remoteId = folder.id,
                    remoteHash = null,
                    remoteSize = 0,
                    remoteModified = null,
                    localMtime = null,
                    localSize = null,
                    isFolder = true,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                )
            val conflict = SyncAction.Conflict(folder.path, ChangeState.DELETED, ChangeState.MODIFIED, folder, ConflictPolicy.KEEP_BOTH)

            settleTouchedFolderConflictsIn(mutableListOf(conflict), mapOf(folder.path to folder), mapOf(folder.path to row)) { _, _ -> false }

            val info = appender.list.single { it.level.levelStr == "INFO" }.formattedMessage
            assertTrue(info.contains(LogPath.of("/Old name")), info)
            assertFalse(info.contains("Old name"), info)
        } finally {
            logger.detachAppender(appender)
        }
    }

    private fun engine(): SyncEngine {
        val db = StateDatabase(TestScratch.directory("unidrive-logpath-db").resolve("state.db"))
        db.initialize()
        databases += db
        return SyncEngine(
            provider = provider,
            db = db,
            syncRoot = syncRoot,
            conflictPolicy = ConflictPolicy.KEEP_BOTH,
            reporter = ProgressReporter.Silent,
        )
    }

    private fun warnLine(prefix: String): String =
        appender.list
            .firstOrNull { it.level.levelStr == "WARN" && it.formattedMessage.startsWith(prefix) }
            ?.formattedMessage
            ?: error("no WARN starting '$prefix'; got ${appender.list.map { "${it.level}: ${it.formattedMessage}" }}")

    private fun debugLine(
        prefix: String,
        clearPath: String,
        messagePart: String,
    ) {
        val debug =
            appender.list
                .firstOrNull { it.level.levelStr == "DEBUG" && it.formattedMessage.startsWith(prefix) }
                ?.formattedMessage
                ?: error("no DEBUG starting '$prefix'; got ${appender.list.map { "${it.level}: ${it.formattedMessage}" }}")
        assertTrue(debug.contains(clearPath), debug)
        assertTrue(debug.contains(messagePart), debug)
    }

    private fun cloudItem(path: String): CloudItem =
        CloudItem(
            id = "id-$path",
            name = path.substringAfterLast("/"),
            path = path,
            size = 7,
            isFolder = false,
            modified = null,
            created = null,
            hash = null,
            mimeType = null,
        )
}
