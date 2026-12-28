package org.krost.unidrive.onedrive

import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo
import org.krost.unidrive.testing.TestScratch

class UploadReservationStoreTest {
    private lateinit var dir: Path
    private var now = Instant.parse("2026-11-22T12:00:00Z")

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("ud-reservations")
    }

    @AfterTest
    fun tearDown() {
        Files.walk(dir).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
    }

    private fun store() = UploadReservationStore(dir) { now }

    @Test
    fun `a reservation is held by its path and id only`() {
        store().record("/a.bin", "id-1")

        assertTrue(store().holds("/a.bin", "id-1"))
        assertFalse(store().holds("/a.bin", "id-2"), "another item at the name is not the reservation")
        assertFalse(store().holds("/b.bin", "id-1"), "the id under another path is not the reservation")
    }

    @Test
    fun `a reservation outlives the upload session it was recorded with`() {
        // The stub can stay after its session expired on the server (hours, not days); the reservation must still tell it.
        store().record("/a.bin", "id-1")
        now = now.plus(Duration.ofDays(3))

        assertTrue(store().holds("/a.bin", "id-1"))
    }

    @Test
    fun `a reservation goes after its maximum age`() {
        store().record("/a.bin", "id-1")
        now = now.plus(UploadReservationStore.MAX_AGE).plusSeconds(1)

        assertFalse(store().holds("/a.bin", "id-1"))
    }

    @Test
    fun `a released reservation is not held`() {
        store().record("/a.bin", "id-1")
        store().record("/b.bin", "id-2")
        store().release("/a.bin")

        assertFalse(store().holds("/a.bin", "id-1"))
        assertTrue(store().holds("/b.bin", "id-2"), "only the released path goes")
    }

    private val times = FileSystemInfo("2026-11-01T08:00:00.123Z", "2026-11-02T09:00:00.456Z")
    private val sent = Instant.parse("2026-11-22T12:00:10.900Z")
    private val kept = FileSystemInfo("2026-11-01T08:00:00Z", "2026-11-02T09:00:00Z") // as the drive keeps [times]

    private fun item(created: Instant = Instant.parse("2026-11-22T12:00:11Z"), itemTimes: FileSystemInfo? = kept) =
        DriveItem(id = "id-1", createdDateTime = created.toString(), fileSystemInfo = itemTimes)

    // #1672
    @Test
    fun `an announced create is told by the server's clock and both file times`() {
        store().announce("/a.bin", sent, times)

        assertTrue(store().announced("/a.bin", item()))
        assertFalse(store().announced("/b.bin", item()), "another path")
        assertFalse(store().announced("/a.bin", item(created = Instant.parse("2026-11-22T12:00:10Z"))), "stamped with the second of the request: it may be older")
        assertFalse(store().announced("/a.bin", item(itemTimes = null)), "an item without times proves nothing")
        assertFalse(store().announced("/a.bin", item(itemTimes = kept.copy(createdDateTime = "2026-11-01T08:00:01Z"))))
        assertFalse(store().announced("/a.bin", item(itemTimes = kept.copy(lastModifiedDateTime = "2026-11-02T09:00:01Z"))))
    }

    @Test
    fun `an open announcement stays as it is when the create is sent again`() {
        assertTrue(store().announce("/a.bin", sent, times))

        assertFalse(store().announce("/a.bin", sent.plusSeconds(60), times))
        assertTrue(store().announced("/a.bin", item()), "the item of the first request is still told")
    }

    @Test
    fun `an announcement needs the server's clock and the file times`() {
        assertFalse(store().announce("/a.bin", null, times))
        assertFalse(store().announce("/a.bin", sent, null))
        assertFalse(store().announced("/a.bin", item()))
    }

    @Test
    fun `an announcement goes with its reservation, its upload, a refusal and its age`() {
        val ends =
            listOf<(UploadReservationStore) -> Unit>(
                { it.record("/a.bin", "id-1") },
                { it.release("/a.bin") },
                { it.withdraw("/a.bin") },
                { now = now.plus(UploadReservationStore.MAX_AGE).plusSeconds(1) },
            )
        for (end in ends) {
            assertTrue(store().announce("/a.bin", sent, times))
            end(store())
            assertFalse(store().announced("/a.bin", item()))
        }
    }

    @Test
    fun `reservations live apart from the upload session store`() {
        store().record("/a.bin", "id-1")

        assertTrue(Files.exists(dir.resolve(UploadReservationStore.FILE_NAME)))
        assertFalse(Files.exists(dir.resolve(org.krost.unidrive.io.ResumeSessionStore.FILE_NAME)))
    }
}
