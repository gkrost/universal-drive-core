package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ContentProof
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.security.MessageDigest
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * #1207 section 3: the process dies between the provider's create and the state row of a new file. The drive allows two
 * files of one name, as Internxt is declared to, and every case runs with the buffered and the streaming gather and with
 * each way a provider can (or cannot) compare content.
 */
class UploadKilledBeforeRowTest {
    @Test
    fun `an upload that landed before the kill stays one cloud file when the next listing has it`() =
        everywhere(comparing) {
            killedUpload("mine")
            passes(4)
            assertEquals(settled("mine"), state())
        }

    @Test
    fun `guard - an edit after the kill is kept beside the file that landed when the next listing has it`() =
        everywhere {
            killedUpload("mine")
            write("mine, edited")
            passes(4)
            val both = "/new.conflict-local.txt=mine, edited, /new.txt=mine"
            assertEquals("cloud=[$both] local={$both} rows={$both}", state())
            assertEquals(0, drive.comparisons, "the sizes differ")
        }

    @Test
    fun `guard - an edit after the kill is sent as a second file of the name when the next listing lags behind`() =
        everywhere {
            drive.lagging = true
            killedUpload("mine")
            write("mine, edited")
            pass()
            drive.catchUp()
            passes(4)
            assertEquals(listOf("/new.txt=mine", "/new.txt=mine, edited"), drive.all())
            assertEquals(mapOf("/new (dup-00000002).txt" to "mine", NAME to "mine, edited"), local())
            assertEquals(local(), rows())
        }

    @Test
    fun `an upload-only pass writes only the row of the file that landed`() =
        everywhere(comparing) {
            killedUpload("mine", direction = SyncDirection.UPLOAD)
            assertOnlyTheRowIsWritten(SyncDirection.UPLOAD)
        }

    @Test
    fun `a download-only pass writes only the row of the file that landed`() =
        everywhere(comparing) {
            killedUpload("mine")
            assertOnlyTheRowIsWritten(SyncDirection.DOWNLOAD)
        }

    @Test
    fun `under last_writer_wins the file that landed moves in neither direction, whichever side is newer`() =
        everywhere(comparing) {
            policy = ConflictPolicy.LAST_WRITER_WINS
            for (minutes in listOf(0L, 60L * 24 * 365)) {
                if (minutes > 0) reset()
                killedUpload("mine", newerBy = minutes)
                assertOnlyTheRowIsWritten(SyncDirection.BIDIRECTIONAL)
            }
        }

    @Test
    fun `an edit during the comparison is no part of the baseline`() =
        everywhere(listOf(Compares.BY_PROOF)) {
            killedUpload("mine")
            drive.onCompare = { write("MINE") }
            pass()
            drive.onCompare = {}
            passes(3)
            val both = "/new.conflict-local.txt=MINE, /new.txt=mine"
            assertEquals("cloud=[$both] local={$both} rows={$both}", state())
        }

    @Test
    fun `an edit in place during the comparison that keeps size and time is no part of the baseline`() {
        // Only a change time shows it, and Windows gives none here.
        org.junit.Assume.assumeTrue("unix" in java.nio.file.FileSystems.getDefault().supportedFileAttributeViews())
        assertKeptBothWhen { Files.writeString(it, "MINE") }
    }

    @Test
    fun `a file put in its place during the comparison with the same size and time is no part of the baseline`() =
        assertKeptBothWhen {
            val new = Files.writeString(it.resolveSibling("new.tmp"), "MINE")
            Files.setLastModifiedTime(new, Files.getLastModifiedTime(it))
            Files.move(new, it, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        }

    @Test
    fun `an edit during the comparison within the same millisecond is no part of the baseline`() =
        assertKeptBothWhen(laterNanos = 1_000) { Files.writeString(it, "MINE") }

    private fun assertKeptBothWhen(
        laterNanos: Long = 0,
        edit: (Path) -> Unit,
    ) = everywhere(listOf(Compares.BY_PROOF)) {
        killedUpload("mine")
        drive.onCompare = {
            val time = Files.getLastModifiedTime(file()).toInstant()
            edit(file())
            Files.setLastModifiedTime(file(), FileTime.from(time.plusNanos(laterNanos)))
        }
        pass()
        drive.onCompare = {}
        passes(3)
        val both = "/new.conflict-local.txt=MINE, /new.txt=mine"
        assertEquals("cloud=[$both] local={$both} rows={$both}", state())
    }

    @Test
    fun `an edit right after the adoption is sent in place`() =
        everywhere(comparing) {
            killedUpload("mine")
            pass()
            write("MINE")
            passes(2)
            assertEquals(settled("MINE"), state())
        }

    @Test
    fun `a dry run adopts nothing and writes nothing`() =
        everywhere(comparing) {
            for (direction in SyncDirection.entries) {
                killedUpload("mine")
                val before = state()
                pass(direction, dryRun = true)
                assertEquals(before, state(), "$direction")
                assertEquals(0, drive.comparisons, "$direction")
                reset()
            }
        }

    @Test
    fun `a comparison that fails keeps both files`() =
        everywhere(listOf(Compares.BY_PROOF)) {
            killedUpload("mine")
            drive.onCompare = { throw java.io.IOException("no answer") }
            passes(4)
            assertEquals(listOf("mine", "mine"), drive.contents(), state())
            assertEquals(local(), rows(), state())
        }

    @Test
    fun `a comparison that ends in an expired sign-in ends the pass and touches nothing`() =
        everywhere(listOf(Compares.BY_PROOF)) {
            killedUpload("mine")
            drive.onCompare = { throw org.krost.unidrive.AuthenticationException("expired") }
            kotlin.test.assertFailsWith<org.krost.unidrive.AuthenticationException> { pass() }
            assertEquals(mapOf(NAME to "mine"), local())
            assertEquals(listOf("mine"), drive.contents())
        }

    @Test
    fun `an upload-only pass leaves a stranger's file of the same size waiting and says so once`() =
        everywhere(comparing) {
            killedUpload("mine", lands = false)
            drive.put(NAME, "hers")
            repeat(3) { pass(SyncDirection.UPLOAD) }
            assertEquals("cloud=[/new.txt=hers] local={/new.txt=mine} rows={/new.txt=hers, waiting}", state())
            assertEquals(1, warnings.size, "$warnings")
            assertEquals(0, conflicts, "a waiting conflict is not a settled one")
        }

    @Test
    fun `guard - an upload killed before it landed is sent once`() =
        everywhere {
            killedUpload("mine", lands = false)
            passes(4)
            assertEquals(settled("mine"), state())
        }

    @Test
    fun `guard - a stranger's file of the same name and size is neither adopted nor overwritten when ours never landed`() =
        everywhere {
            killedUpload("mine", lands = false)
            val stranger = drive.put(NAME, "hers")
            passes(4)
            assertBothKept(stranger)
            assertEquals(listOf("hers", "mine"), drive.contents(), state())
        }

    @Test
    fun `guard - a stranger's file of the same name and size is neither adopted nor overwritten when ours landed too`() =
        everywhere {
            killedUpload("mine")
            val stranger = drive.put(NAME, "hers")
            passes(4)
            assertBothKept(stranger)
        }

    @Test
    fun `guard - a file renamed after the kill is one cloud file under its new name`() =
        everywhere {
            killedUpload("mine")
            rename("/renamed.txt")
            passes(4)
            assertEquals(settled("mine", "/renamed.txt"), state())
        }

    @Test
    fun `guard - a file deleted after the kill does not come back`() =
        everywhere {
            killedUpload("mine")
            remove()
            passes(4)
            assertEquals("cloud=[] local={} rows={}", state())
        }

    @Test
    fun `guard - when nothing can compare the content both files are kept`() =
        everywhere(listOf(Compares.NOT_AT_ALL)) {
            killedUpload("mine")
            passes(4)
            assertEquals(listOf("mine", "mine"), drive.contents(), state())
            assertEquals(local(), rows(), state())
        }

    private enum class Compares { BY_HASH, BY_PROOF, NOT_AT_ALL }

    private class ProcessDied : Error("simulated process death")

    private suspend fun World.assertOnlyTheRowIsWritten(direction: SyncDirection) {
        val stats = stats()
        val calls = drive.transfers
        repeat(4) { pass(direction) }
        assertEquals(settled("mine"), state())
        assertEquals(stats, stats(), "the local file is not touched")
        assertEquals(calls, drive.transfers, "nothing is transferred")
        assertEquals(0, conflicts, "and it is no conflict")
    }

    private val comparing = listOf(Compares.BY_HASH, Compares.BY_PROOF)

    private fun everywhere(
        providers: List<Compares> = Compares.entries,
        scenario: suspend World.() -> Unit,
    ) =
        runTest {
            val failures =
                providers.flatMap { compares -> listOf(false, true).map { compares to it } }.mapNotNull { (compares, streaming) ->
                    try {
                        World(compares, streaming).use { it.scenario() }
                        null
                    } catch (e: AssertionError) {
                        "$compares, ${if (streaming) "streamed" else "buffered"}: ${e.message}"
                    }
                }
            assertEquals("", failures.joinToString("\n"))
        }

    private class World(
        private val compares: Compares,
        private val streaming: Boolean,
    ) : AutoCloseable {
        private var root: Path = TestScratch.directory("upload-kill")
        private var dbFile = TestScratch.directory("upload-kill-db").resolve("state.db")
        private var db = StateDatabase(dbFile).also { it.initialize() }
        var drive = TwinDrive(compares)
        var policy = ConflictPolicy.KEEP_BOTH
        val warnings = mutableListOf<String>()
        var conflicts = 0

        private val reporter =
            object : ProgressReporter by ProgressReporter.Silent {
                override fun onWarning(message: String) {
                    warnings += message
                }

                override fun onSyncComplete(
                    downloaded: Int,
                    uploaded: Int,
                    conflicts: Int,
                    durationMs: Long,
                    actionCounts: Map<String, Int>,
                    failed: Int,
                ) {
                    this@World.conflicts += conflicts
                }
            }

        /** Another profile on another drive. */
        fun reset() {
            db.close()
            root = TestScratch.directory("upload-kill")
            dbFile = TestScratch.directory("upload-kill-db").resolve("state.db")
            db = StateDatabase(dbFile).also { it.initialize() }
            drive = TwinDrive(compares)
        }

        suspend fun pass(
            direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
            dryRun: Boolean = false,
        ) {
            val state = if (dryRun) StateDatabase.snapshotOf(dbFile) else db
            drive.inBatch = { state.ownsOpenBatch() }
            SyncEngine(
                provider = drive,
                db = state,
                syncRoot = root,
                conflictPolicy = policy,
                conflictLog = ConflictLog(dbFile.resolveSibling("conflicts.jsonl"), dbFile.resolveSibling("conflicts")),
                reporter = reporter,
                streamingReconciliation = streaming,
                syncDirection = direction,
            ).syncOnce(dryRun = dryRun)
            if (dryRun) state.close()
        }

        suspend fun passes(count: Int) = repeat(count) { pass() }

        /** A file new here, in a profile that has synced before; the pass dies in its upload, which [lands] or does not. */
        suspend fun killedUpload(
            content: String,
            lands: Boolean = true,
            direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
            newerBy: Long = 0,
        ) {
            val wasLagging = drive.lagging
            drive.lagging = false
            drive.put("/other", "other")
            pass()
            drive.lagging = wasLagging
            write(content, newerBy)
            drive.onCreate = { landed -> if (landed == lands) throw ProcessDied() }
            val death = runCatching { pass(direction) }.exceptionOrNull()
            drive.onCreate = {}
            assertTrue(generateSequence(death) { it.cause }.any { it is ProcessDied }, "the pass must die in the upload: $death")
            val row = checkNotNull(db.getEntry(NAME)) { "the scan's pending row is there" }
            assertNull(row.remoteId, "the kill comes before the row")
            assertEquals(if (lands) 1 else 0, drive.named(NAME).size)
        }

        private var writes = 0L

        fun file(): Path = root.resolve(NAME.drop(1))

        fun stats() = file().let { Files.getLastModifiedTime(it) to Files.size(it) }

        fun write(
            content: String,
            newerBy: Long = 0,
        ) {
            val file = root.resolve(NAME.drop(1))
            Files.writeString(file, content)
            Files.setLastModifiedTime(file, FileTime.from(Instant.parse("2026-04-01T12:00:00Z").plusSeconds(newerBy * 60 + ++writes)))
        }

        fun rename(to: String) = Files.move(root.resolve(NAME.drop(1)), root.resolve(to.drop(1)))

        fun remove() = Files.delete(root.resolve(NAME.drop(1)))

        fun local(): Map<String, String> =
            Files.walk(root).use { w -> w.filter { it.isRegularFile() }.toList() }
                .associate { stamp("/" + root.relativize(it).toString().replace('\\', '/')) to it.readText() }.filterKeys { it != "/other" }.toSortedMap()

        fun rows() =
            db.getAllEntries().filter { it.path != "/other" }
                .associate { stamp(it.path) to (it.remoteId?.let { id -> drive.contentOf(id) } ?: "no id") + if (it.isHydrated) "" else ", waiting" }.toSortedMap()

        fun state() = "cloud=${drive.all().map(::stamp)} local=${local()} rows=${rows()}"

        fun settled(
            content: String,
            path: String = NAME,
        ) = "cloud=[$path=$content] local={$path=$content} rows={$path=$content}"

        fun assertBothKept(stranger: String) {
            assertEquals("hers", drive.contentOf(stranger), "the stranger's file keeps its bytes: ${state()}")
            assertTrue("mine" in drive.contents(), "ours is in the cloud: ${state()}")
            assertTrue(local().values.containsAll(listOf("hers", "mine")), "both are here: ${state()}")
            assertEquals(local(), rows(), "every row names the item whose bytes are here: ${state()}")
        }

        private fun stamp(path: String) = path.replace(Regex("""conflict-local-\d{8}T\d{6}"""), "conflict-local")

        override fun close() = db.close()
    }

    /** A drive with ids of its own: a create never replaces, and its change feed (not its folder listing) can lag behind its creates. */
    private class TwinDrive(
        private val compares: Compares,
    ) : CloudProvider {
        override val id = "twin-drive"
        override val displayName = "Twin Drive"
        override var isAuthenticated = true
        override val allowsDuplicateNames = true

        private val items = LinkedHashMap<String, Pair<CloudItem, String>>()
        private val gone = HashMap<String, Pair<CloudItem, String>>()
        private val feed = mutableListOf<String>()
        private val unlisted = mutableListOf<String>()
        private var made = 0
        var lagging = false
        var comparisons = 0
        var transfers = 0
        var onCompare: () -> Unit = {}
        var inBatch: () -> Boolean = { false }

        /** Called before (false) and after (true) a create is stored. */
        var onCreate: (landed: Boolean) -> Unit = {}

        fun named(path: String) = items.values.filter { it.first.path == path }

        fun all() = items.values.filter { it.first.path != "/other" }.map { (item, content) -> "${item.path}=$content" }.sorted()

        fun contents() = items.values.filter { it.first.path != "/other" }.map { it.second }.sorted()

        fun contentOf(id: String) = items[id]?.second

        fun catchUp() {
            lagging = false
            feed += unlisted
            unlisted.clear()
        }

        fun put(
            path: String,
            content: String,
            existing: String? = null,
        ): String {
            val id = existing ?: "%08d-item".format(++made)
            val hash = if (compares == Compares.BY_HASH) sha256(content.toByteArray()) else null
            val modified = Instant.parse("2026-05-01T12:00:00Z").plusSeconds(feed.size + unlisted.size.toLong())
            items[id] = CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, modified, modified, hash, null) to content
            (if (lagging) unlisted else feed) += id
            return id
        }

        override fun hashAlgorithm() = if (compares == Compares.BY_HASH) HashAlgorithm.Sha256Hex else null

        override suspend fun contentMatchesLocal(
            remoteId: String,
            remotePath: String,
            local: Path,
        ): ContentProof? {
            comparisons++
            assertTrue(!inBatch(), "a comparison never runs inside a batch")
            if (compares != Compares.BY_PROOF) return null
            val same = contentOf(remoteId) == local.readText()
            onCompare()
            return ContentProof(same, method = "fake")
        }

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem {
            transfers++
            if (existingRemoteId == null) onCreate(false)
            val id = put(remotePath, localPath.readText(), existingRemoteId)
            if (existingRemoteId == null) onCreate(true)
            return items.getValue(id).first
        }

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage =
            DeltaPage(
                items = feed.drop(cursor?.toInt() ?: 0).distinct().map { (items[it] ?: gone.getValue(it)).first },
                cursor = "${feed.size}",
                hasMore = false,
                complete = true,
            )

        override suspend fun downloadById(
            remoteId: String,
            remotePath: String,
            destination: Path,
        ): Long {
            transfers++
            Files.createDirectories(destination.parent)
            Files.writeString(destination, checkNotNull(contentOf(remoteId)))
            return Files.size(destination)
        }

        override suspend fun download(
            remotePath: String,
            destination: Path,
        ): Long = error("a name is not one file here")

        override suspend fun getMetadata(path: String) = items.values.last { it.first.path == path }.first

        override suspend fun listChildren(path: String) =
            items.values.map { it.first }.filter { it.path.substringBeforeLast('/').ifEmpty { "/" } == path }

        override fun capabilities(): Set<Capability> = setOf(Capability.Delta)

        override suspend fun authenticate() {}

        override suspend fun delete(
            remotePath: String,
            ifMatchETag: String?,
        ) = error("a name is not one file here")

        override suspend fun deleteById(
            remoteId: String,
            remotePath: String,
        ) {
            val (item, content) = items.remove(remoteId) ?: return
            gone[remoteId] = item.copy(deleted = true) to content
            feed += remoteId
        }

        override suspend fun createFolder(path: String): CloudItem = error("no folders here")

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = error("a name is not one file here")

        override suspend fun moveById(
            remoteId: String,
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = items.getValue(put(toPath, items.getValue(remoteId).second, remoteId)).first

        override suspend fun quota() = QuotaInfo(total = 0, used = 0, remaining = 0)

        private fun sha256(bytes: ByteArray) = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }
    }

    private companion object {
        const val NAME = "/new.txt"
    }
}
