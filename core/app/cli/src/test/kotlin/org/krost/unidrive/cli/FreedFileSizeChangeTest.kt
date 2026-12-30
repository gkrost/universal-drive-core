package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.sync.ProgressReporter
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncDirection
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals

/** gkrost/universal-drive-core#1801: the stub `free` leaves is not the user's edit. */
class FreedFileSizeChangeTest {
    private val localTime = Instant.parse("2026-04-18T12:00:00Z")
    private val serverTime = localTime.plusSeconds(7)

    // Another device put a file with an earlier modification time there (a restored or copied file).
    private val olderTime = localTime.minusSeconds(3600)
    private val newContent = "the cloud's new, longer version"

    private lateinit var config: Path
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider
    private var cursor = 0

    @BeforeTest
    fun setUp() {
        config = TestScratch.directory("freed-size")
        val remote = Files.createDirectories(config.resolve("remote"))
        root = Files.createDirectories(config.resolve("local"))
        Files.writeString(
            config.resolve("config.toml"),
            """
            [providers.test]
            type = "localfs"
            mode = "mirror"
            sync_root = '${root.toString().replace('\\', '/')}'
            root_path = '${remote.toString().replace('\\', '/')}'
            """.trimIndent() + "\n",
        )
        db = StateDatabase(Files.createDirectories(config.resolve("test")).resolve("state.db"))
        db.initialize()
        provider = FakeCloudProvider()
    }

    @AfterTest
    fun tearDown() = db.close()

    private fun pass(
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        policy: ConflictPolicy = ConflictPolicy.LAST_WRITER_WINS,
        streaming: Boolean = false,
        refresh: Boolean = false,
        apply: Boolean = false,
    ) = runBlocking {
        SyncEngine(
            provider = provider,
            db = db,
            syncRoot = root,
            conflictPolicy = policy,
            reporter = ProgressReporter.Silent,
            syncDirection = direction,
            streamingReconciliation = streaming,
        ).syncOnce(skipTransfers = refresh, skipRemoteGather = apply)
    }

    private fun item(
        content: String,
        modified: Instant,
    ) = CloudItem("id-/f.txt", "f.txt", "/f.txt", content.length.toLong(), false, modified, null, "hash-$content", null)

    private fun free() = assertEquals(0, CommandLine(Main()).execute("-c", config.toString(), "-p", "test", "free", "/f.txt"))

    private fun uploadedThenFreed() {
        val file = root.resolve("f.txt")
        Files.writeString(file, "original bytes")
        Files.setLastModifiedTime(file, FileTime.from(localTime))
        provider.uploadModified = serverTime
        pass()
        free()
        provider.uploadedPaths.clear()
    }

    private fun cloudChanges(
        content: String = newContent,
        modified: Instant = olderTime,
    ) {
        provider.files["/f.txt"] = content.toByteArray()
        provider.deltaItems = listOf(item(content, modified))
        provider.deltaCursor = "changed-${cursor++}"
    }

    private fun nothingNew() {
        provider.metadataOverride["/f.txt"] = provider.deltaItems.firstOrNull() ?: provider.metadataOverride.getValue("/f.txt")
        provider.deltaItems = emptyList()
        provider.deltaCursor = "empty-${cursor++}"
    }

    private fun cloudContent() = String(provider.files.getValue("/f.txt"))

    private fun uploadOnlyAfterChange(
        streaming: Boolean,
        freed: () -> Unit = ::uploadedThenFreed,
    ) {
        freed()
        cloudChanges()
        pass(SyncDirection.UPLOAD, streaming = streaming)
        nothingNew()
        pass(SyncDirection.UPLOAD, streaming = streaming)
        assertEquals(newContent, cloudContent())
    }

    @Test
    fun `upload-only passes do not send a freed stub over the cloud's file`() = uploadOnlyAfterChange(streaming = false)

    @Test
    fun `upload-only passes do not send a freed stub over the cloud's file with the streaming listing`() = uploadOnlyAfterChange(streaming = true)

    private fun applyAfterRefresh(
        streaming: Boolean,
        freed: () -> Unit = ::uploadedThenFreed,
    ) {
        freed()
        cloudChanges()
        pass(refresh = true, streaming = streaming)
        nothingNew()
        pass(apply = true, streaming = streaming)
        assertEquals(newContent, cloudContent())
    }

    @Test
    fun `apply after refresh does not send a freed stub over the cloud's file`() = applyAfterRefresh(streaming = false)

    @Test
    fun `apply after refresh does not send a freed stub over the cloud's file with the streaming listing`() = applyAfterRefresh(streaming = true)

    @Test
    fun `a sync after a failed download does not send a freed stub over the cloud's file`() {
        uploadedThenFreed()
        cloudChanges()
        provider.downloadFailCount = Int.MAX_VALUE
        pass(streaming = true)
        provider.downloadFailCount = 0
        nothingNew()
        pass(streaming = true)
        assertEquals(newContent, cloudContent())
    }

    @Test
    fun `a sync uploads no copy of zeros after a freed file changed size in the cloud`() {
        uploadedThenFreed()
        cloudChanges(modified = serverTime.plusSeconds(3600))
        pass(policy = ConflictPolicy.KEEP_BOTH)
        assertEquals(emptyList(), provider.uploadedPaths.toList())
    }

    @Test
    fun `get fills a freed stub after the cloud's file changed size`() {
        uploadedThenFreed()
        cloudChanges()
        pass(refresh = true)
        Files.writeString(config.resolve("remote/f.txt"), newContent)
        assertEquals(0, CommandLine(Main()).execute("-c", config.toString(), "-p", "test", "get", "/f.txt"))
        assertEquals(newContent, Files.readString(root.resolve("f.txt")))
    }

    // What an earlier `free` left in the row: the time and size of the file before it was freed.
    private fun freedByAnOlderFree() {
        uploadedThenFreed()
        db.upsertEntry(db.getEntry("/f.txt")!!.copy(localMtime = localTime.toEpochMilli()))
    }

    @Test
    fun `an already freed stub is not sent over the cloud's file`() = uploadOnlyAfterChange(streaming = false, ::freedByAnOlderFree)

    @Test
    fun `an already freed stub is not sent over the cloud's file with the streaming listing`() =
        uploadOnlyAfterChange(streaming = true, ::freedByAnOlderFree)

    @Test
    fun `an already freed stub is not sent by apply after refresh`() = applyAfterRefresh(streaming = false, ::freedByAnOlderFree)

    // The cloud's size was not the local one when the older `free` ran (a provider that stores another size than was sent).
    private fun freedByAnOlderFreeAtTheCloudsSize() {
        freedByAnOlderFree()
        db.upsertEntry(db.getEntry("/f.txt")!!.copy(localSize = 5L))
    }

    @Test
    fun `an already freed stub of the cloud's size is not sent over the cloud's file`() =
        uploadOnlyAfterChange(streaming = false, ::freedByAnOlderFreeAtTheCloudsSize)

    @Test
    fun `an already freed stub of the cloud's size is not sent over the cloud's file with the streaming listing`() =
        uploadOnlyAfterChange(streaming = true, ::freedByAnOlderFreeAtTheCloudsSize)

    @Test
    fun `an already freed stub of the cloud's size is not sent by apply after refresh`() =
        applyAfterRefresh(streaming = false, ::freedByAnOlderFreeAtTheCloudsSize)

    @Test
    fun `guard - free leaves a file alone that waits for a changed cloud version`() {
        for (refresh in listOf(true, false)) {
            tearDown()
            setUp()
            Files.writeString(root.resolve("f.txt"), "original bytes")
            pass()
            cloudChanges()
            pass(if (refresh) SyncDirection.BIDIRECTIONAL else SyncDirection.UPLOAD, refresh = refresh)
            free()
            assertEquals("original bytes", Files.readString(root.resolve("f.txt")))
        }
    }

    @Test
    fun `guard - status --pending records nothing about an already freed stub`() {
        freedByAnOlderFree()
        val row = db.getEntry("/f.txt")
        assertEquals(0, CommandLine(Main()).execute("-c", config.toString(), "-p", "test", "status", "--pending"))
        assertEquals(row, db.getEntry("/f.txt"))
    }

    @Test
    fun `free records the stub's own time and size`() {
        uploadedThenFreed()
        val row = db.getEntry("/f.txt")!!
        assertEquals(Files.getLastModifiedTime(root.resolve("f.txt")).toMillis(), row.localMtime)
        assertEquals(Files.size(root.resolve("f.txt")), row.localSize)
    }

    @Test
    fun `a freed stub stays one when the cloud's file changes twice`() {
        uploadedThenFreed()
        cloudChanges()
        pass(SyncDirection.UPLOAD)
        cloudChanges("$newContent, changed again")
        pass(SyncDirection.UPLOAD)
        nothingNew()
        pass(SyncDirection.UPLOAD)
        assertEquals("$newContent, changed again", cloudContent())
        assertEquals(emptyList(), provider.uploadedPaths.toList())
    }

    @Test
    fun `a file freed without a cloud time is not sent over the cloud's file`() {
        val file = root.resolve("f.txt")
        Files.writeString(file, "original bytes")
        Files.setLastModifiedTime(file, FileTime.from(localTime))
        pass()
        db.upsertEntry(db.getEntry("/f.txt")!!.copy(remoteModified = null))
        free()
        provider.uploadedPaths.clear()
        uploadOnlyAfterChange(streaming = false, freed = {})
        assertEquals(emptyList(), provider.uploadedPaths.toList())
    }

    @Test
    fun `a freed empty file is not sent over the cloud's file`() {
        val file = root.resolve("f.txt")
        Files.createFile(file)
        Files.setLastModifiedTime(file, FileTime.from(localTime))
        provider.uploadModified = serverTime
        pass()
        free()
        provider.uploadedPaths.clear()
        uploadOnlyAfterChange(streaming = false, freed = {})
        assertEquals(emptyList(), provider.uploadedPaths.toList())
    }

    private fun editOfAFreedFileGoesUp(edit: ByteArray) {
        uploadedThenFreed()
        Files.write(root.resolve("f.txt"), edit)
        pass(SyncDirection.UPLOAD)
        assertEquals(String(edit), cloudContent())
    }

    @Test
    fun `guard - an edit of a freed file with the same size still goes up`() = editOfAFreedFileGoesUp("ORIGINAL BYTES".toByteArray())

    @Test
    fun `guard - an edit of a freed file with another size still goes up`() = editOfAFreedFileGoesUp("a longer edit of it".toByteArray())

    @Test
    fun `guard - zeros of another size written into a freed file still go up`() = editOfAFreedFileGoesUp(ByteArray(5))

    @Test
    fun `guard - zeros written into a file that is here still go up`() {
        val file = root.resolve("f.txt")
        Files.writeString(file, "original bytes")
        pass()
        Files.write(file, ByteArray("original bytes".length + 3))
        pass(SyncDirection.UPLOAD)
        assertEquals(String(ByteArray(17)), cloudContent())
    }

    @Test
    fun `get fills a stub left by an older free`() {
        freedByAnOlderFree()
        cloudChanges()
        pass(refresh = true)
        Files.writeString(config.resolve("remote/f.txt"), newContent)
        assertEquals(0, CommandLine(Main()).execute("-c", config.toString(), "-p", "test", "get", "/f.txt"))
        assertEquals(newContent, Files.readString(root.resolve("f.txt")))
    }

    @Test
    fun `guard - a downloaded and freed file keeps the cloud's version`() {
        cloudChanges("original bytes", serverTime)
        pass()
        free()
        cloudChanges()
        pass(SyncDirection.UPLOAD)
        nothingNew()
        pass(SyncDirection.UPLOAD)
        assertEquals(newContent, cloudContent())
        assertEquals(emptyList(), provider.uploadedPaths.toList())
    }

    @Test
    fun `guard - a change that keeps the size keeps the cloud's version`() {
        uploadedThenFreed()
        cloudChanges("CHANGED_bytes!")
        pass(SyncDirection.UPLOAD)
        nothingNew()
        pass(SyncDirection.UPLOAD)
        assertEquals("CHANGED_bytes!", cloudContent())
        assertEquals(emptyList(), provider.uploadedPaths.toList())
    }
}
