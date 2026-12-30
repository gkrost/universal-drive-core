package org.krost.unidrive.sync

import jdk.jfr.Recording
import jdk.jfr.consumer.RecordingFile
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals

/** gkrost/universal-drive-core#1801: the scan records the stats of a zero stub an older `free` left with the stats of the file it replaced. */
class FreedStubRepairTest {
    private lateinit var syncRoot: Path
    private lateinit var dbFile: Path
    private lateinit var db: StateDatabase
    private lateinit var stub: Path
    private val stubTime = Instant.parse("2026-04-18T12:00:07Z")

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("freed-stub-repair")
        dbFile = TestScratch.directory("freed-stub-repair-db").resolve("state.db")
        db = StateDatabase(dbFile).also { it.initialize() }
        stub = syncRoot.resolve("f.bin")
        write(ByteArray(STUB_SIZE), stubTime)
    }

    @AfterTest
    fun tearDown() {
        StateDatabaseCallTap.observer = null
        db.close()
    }

    private fun write(
        content: ByteArray,
        time: Instant,
    ) {
        Files.write(stub, content)
        Files.setLastModifiedTime(stub, FileTime.from(time))
    }

    // The cloud's size changed after the file was freed, so only the row's own size still names the stub.
    private fun freedRow(localSize: Long? = STUB_SIZE.toLong()) =
        SyncEntry(
            path = "/f.bin",
            remoteId = "id-f",
            remoteHash = "hash-f",
            remoteSize = STUB_SIZE + 100L,
            remoteModified = stubTime.plusSeconds(3600),
            localMtime = stubTime.toEpochMilli() - 7_000,
            localSize = localSize,
            isFolder = false,
            isPinned = true,
            isHydrated = false,
            lastSynced = Instant.parse("2026-04-18T13:00:00Z"),
            parentUuid = "parent",
            remoteVersion = "v7",
            remoteContentId = "c7",
        ).also { db.upsertEntry(it) }

    private fun scan() = LocalScanner(syncRoot, db).scan()

    private fun repaired(row: SyncEntry) = row.copy(localMtime = stubTime.toEpochMilli(), localSize = STUB_SIZE.toLong())

    private fun bytesReadOfTheStub(block: () -> Unit): Long {
        val dump = dbFile.resolveSibling("reads.jfr")
        Recording().use { recording ->
            recording.enable("jdk.FileRead").withoutThreshold()
            recording.start()
            block()
            recording.stop()
            recording.dump(dump)
        }
        return RecordingFile.readAllEvents(dump)
            .filter { it.eventType.name == "jdk.FileRead" && it.getString("path")?.endsWith("f.bin") == true }
            .sumOf { it.getLong("bytesRead").coerceAtLeast(0) }
    }

    @Test
    fun `the scan records the stub's own time and size and changes no other field`() {
        val row = freedRow()
        assertEquals(emptyMap(), scan())
        assertEquals(repaired(row), db.getEntry("/f.bin"))
    }

    @Test
    fun `a stub of the cloud's size is recorded while the row still names that size`() {
        val row = freedRow(localSize = 14L).copy(remoteSize = STUB_SIZE.toLong(), remoteModified = stubTime)
        db.upsertEntry(row)
        assertEquals(emptyMap(), scan())
        assertEquals(repaired(row), db.getEntry("/f.bin"))
    }

    @Test
    fun `the first scan reads the stub once and the next one does not read it`() {
        freedRow()
        assertEquals(STUB_SIZE.toLong(), bytesReadOfTheStub { scan() })
        assertEquals(0L, bytesReadOfTheStub { scan() })
    }

    @Test
    fun `the stub is recorded once`() {
        freedRow()
        val writes = mutableListOf<Int>()
        repeat(3) {
            val calls = mutableListOf<String>()
            StateDatabaseCallTap.observer = { calls += it }
            scan()
            StateDatabaseCallTap.observer = null
            writes += calls.count { it == "upsertEntry" }
        }
        assertEquals(listOf(1, 0, 0), writes)
    }

    @Test
    fun `a recorded stub still waits for its download`() {
        freedRow()
        scan()
        val plan = Reconciler(db, syncRoot, ConflictPolicy.KEEP_BOTH).reconcile(emptyMap(), scan())
        assertEquals(listOf("/f.bin"), plan.filterIsInstance<SyncAction.DownloadContent>().map { it.path })
    }

    @Test
    fun `an edit after the stub was recorded is an edit`() {
        for (edit in listOf(ByteArray(STUB_SIZE) { 1 }, "short".toByteArray(), ByteArray(5))) {
            write(ByteArray(STUB_SIZE), stubTime)
            freedRow()
            scan()
            write(edit, stubTime.plusSeconds(60))
            assertEquals(mapOf("/f.bin" to ChangeState.MODIFIED), scan())
        }
    }

    @Test
    fun `an edit is not recorded as a stub`() {
        for (edit in listOf(ByteArray(STUB_SIZE) { 1 }, ByteArray(5))) {
            write(edit, stubTime)
            val row = freedRow()
            assertEquals(mapOf("/f.bin" to ChangeState.MODIFIED), scan())
            assertEquals(row, db.getEntry("/f.bin"))
        }
    }

    @Test
    fun `zeros at a path whose row has no local stats get none`() {
        val row = freedRow().copy(remoteSize = STUB_SIZE.toLong(), localMtime = null, localSize = null)
        db.upsertEntry(row)
        scan()
        assertEquals(row, db.getEntry("/f.bin"))
    }

    @Test
    fun `a dry run leaves the row in the real database`() {
        val row = freedRow()
        val copy = StateDatabase.snapshotOf(dbFile)
        try {
            runBlocking {
                SyncEngine(FakeCloudProvider(), copy, syncRoot, reporter = ProgressReporter.Silent).syncOnce(dryRun = true, skipRemoteGather = true)
            }
            assertEquals(stubTime.toEpochMilli(), copy.getEntry("/f.bin")!!.localMtime, "the dry run scanned the stub")
        } finally {
            copy.close()
        }
        assertEquals(row, db.getEntry("/f.bin"))
    }

    private companion object {
        const val STUB_SIZE = 200_000
    }
}
