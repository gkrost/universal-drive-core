package org.krost.unidrive.http

import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.cancel
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.testing.TestScratch
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** #845: the partial a broken download leaves, what it may be continued for, and how a ranged answer is judged. */
class ResumableStagingTest {
    private lateinit var dir: Path
    private lateinit var destination: Path
    private val payload = ByteArray(10_000) { (it % 251).toByte() }
    private val identity = ResumeIdentity("item-1", "etag-A", payload.size.toLong())

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("resumable-staging")
        destination = dir.resolve("f.bin")
    }

    @AfterTest
    fun tearDown() {
        dir.toFile().deleteRecursively()
    }

    private fun keepPrefix(
        length: Int,
        id: ResumeIdentity = identity,
    ) {
        val staging = assertNotNull(ResumableStaging.open(destination, id))
        staging.write(payload, 0, length)
        staging.release()
    }

    @Test
    fun `a kept prefix is continued for the same identity`() {
        keepPrefix(3_000)

        assertEquals(3_000L, ResumableStaging.keptOffset(destination, identity))
        val staging = assertNotNull(ResumableStaging.open(destination, identity, expectedOffset = 3_000))
        assertEquals(3_000L, staging.offset)
        staging.release()
    }

    @Test
    fun `a prefix kept for another version is not continued`() {
        keepPrefix(3_000)

        val changed = identity.copy(version = "etag-B")
        assertEquals(0L, ResumableStaging.keptOffset(destination, changed))
        val staging = assertNotNull(ResumableStaging.open(destination, changed))
        assertEquals(0L, staging.offset)
        assertEquals(0L, Files.size(staging.partialPath), "the old bytes are cut away, not kept under the new version")
        staging.release()
    }

    @Test
    fun `a prefix kept for another size or object is not continued`() {
        keepPrefix(3_000)

        assertEquals(0L, ResumableStaging.keptOffset(destination, identity.copy(size = identity.size + 1)))
        assertEquals(0L, ResumableStaging.keptOffset(destination, identity.copy(remoteId = "item-2")))
    }

    @Test
    fun `bytes written after the last checkpoint are cut away when the partial is opened again`() {
        keepPrefix(3_000)
        // A crash after more bytes arrived but before they were recorded: the file is longer than the record.
        Files.write(
            ResumableStaging.open(destination, identity)!!.also { it.release() }.partialPath,
            payload.copyOf(5_000),
        )

        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        assertEquals(3_000L, staging.offset)
        assertEquals(3_000L, Files.size(staging.partialPath))
        staging.release()
    }

    @Test
    fun `a partial shorter than its record is continued only as far as it goes`() {
        keepPrefix(3_000)
        val partial = assertNotNull(ResumableStaging.open(destination, identity)).also { it.release() }.partialPath
        java.nio.channels.FileChannel.open(partial, java.nio.file.StandardOpenOption.WRITE).use { it.truncate(1_000) }

        assertEquals(1_000L, ResumableStaging.keptOffset(destination, identity))
    }

    @Test
    fun `a partial older than a day is not continued`() {
        keepPrefix(3_000)
        val sidecar = dir.resolve("f.bin" + ResumableStaging.SIDECAR_SUFFIX)
        Files.setLastModifiedTime(sidecar, FileTime.fromMillis(System.currentTimeMillis() - ResumableStaging.MAX_AGE_MS - 1_000))

        assertEquals(0L, ResumableStaging.keptOffset(destination, identity))
    }

    @Test
    fun `a partial held by one download is not opened by another`() {
        val first = assertNotNull(ResumableStaging.open(destination, identity))

        assertNull(ResumableStaging.open(destination, identity), "two downloads must not write one partial")
        first.release()
        assertNotNull(ResumableStaging.open(destination, identity)).release()
    }

    // #1407 stage 3: the owner's lock is on a byte far past the data, so another handle reads the growing partial (on Windows the
    // lock is mandatory: a lock over the data refused every read of it, and a client could not serve a read from the prefix).
    @Test
    fun `a partial held by a download is readable by another handle while it grows`() {
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        staging.write(payload, 0, 4_000)
        staging.flush()

        assertContentEquals(payload.copyOf(4_000), Files.readAllBytes(staging.partialPath), "the flushed prefix is readable under the lock")
        staging.write(payload, 4_000, 3_000)
        staging.flush()
        assertEquals(7_000L, Files.size(staging.partialPath))
        java.nio.channels.FileChannel.open(staging.partialPath, java.nio.file.StandardOpenOption.READ).use { reader ->
            val seen = java.nio.ByteBuffer.allocate(3_000)
            reader.read(seen, 4_000)
            assertContentEquals(payload.copyOfRange(4_000, 7_000), seen.array())
        }
        assertNull(ResumableStaging.open(destination, identity), "the lock still keeps a second download out")
        staging.release()
    }

    @Test
    fun `discarding the partial of a download that holds it leaves it, and one nobody holds goes`() {
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        staging.write(payload, 0, 1_000)
        staging.flush()

        ResumableStaging.discardFor(destination)
        assertTrue(Files.exists(staging.partialPath), "a held partial is not deleted from under its download")
        staging.release()
        ResumableStaging.discardFor(destination)
        assertFalse(Files.exists(staging.partialPath))
    }

    @Test
    fun `a ranged answer is used only for a 206 whose Content-Range starts at the offset and ends at the last byte`() {
        fun answer(
            status: Int,
            range: String?,
        ): RangeAnswer {
            ResumableStaging.discardFor(destination)
            keepPrefix(3_000)
            val staging = assertNotNull(ResumableStaging.open(destination, identity))
            return staging.answerFor(status, range).also { staging.release() }
        }

        assertEquals(RangeAnswer.BODY_FROM_OFFSET, answer(206, "bytes 3000-9999/10000"))
        assertEquals(RangeAnswer.REFETCH, answer(206, "bytes 0-9999/10000"), "another start")
        assertEquals(RangeAnswer.REFETCH, answer(206, "bytes 3000-8999/10000"), "an end short of the last byte")
        assertEquals(RangeAnswer.REFETCH, answer(206, "bytes 3000-9999/20000"), "another total")
        assertEquals(RangeAnswer.REFETCH, answer(206, null), "no Content-Range")
        assertEquals(RangeAnswer.REFETCH, answer(206, "garbage"))
        assertEquals(RangeAnswer.BODY_FROM_ZERO, answer(200, null), "the server ignored Range")
    }

    @Test
    fun `a 200 to a Range request drops the prefix so the body is written from zero`() {
        keepPrefix(3_000)
        val staging = assertNotNull(ResumableStaging.open(destination, identity))

        assertEquals(RangeAnswer.BODY_FROM_ZERO, staging.answerFor(200, null))

        assertEquals(0L, staging.offset)
        assertEquals(0L, Files.size(staging.partialPath))
        staging.release()
    }

    @Test
    fun `a body cut off by a failure is kept up to the bytes that arrived and the failure is rethrown`() {
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        val body = ByteChannel(autoFlush = true)

        runBlocking {
            body.writeFully(payload, 0, 2_500)
            body.cancel(IOException("connection reset"))
        }

        // The cancelled channel may have dropped what it buffered; whatever reached the partial is what is recorded.
        assertFailsWith<IOException> { runBlocking { staging.append(body) } }
        val kept = staging.offset
        staging.release()
        assertEquals(kept, ResumableStaging.keptOffset(destination, identity).let { if (kept == 0L) 0L else it })
        assertContentEquals(payload.copyOf(kept.toInt()), Files.readAllBytes(staging.partialPath).copyOf(kept.toInt()))
    }

    @Test
    fun `replaying the kept prefix yields exactly its bytes`() {
        keepPrefix(7_777)
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        val replayed = java.io.ByteArrayOutputStream()

        staging.replayPrefix { buf, n -> replayed.write(buf, 0, n) }

        assertContentEquals(payload.copyOf(7_777), replayed.toByteArray())
        staging.release()
    }

    @Test
    fun `a committed partial replaces the destination and leaves neither the partial nor its record`() {
        keepPrefix(3_000)
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        runBlocking { staging.append(ByteReadChannel(payload.copyOfRange(3_000, payload.size))) }
        runBlocking { staging.commit(destination) }

        assertContentEquals(payload, Files.readAllBytes(destination))
        assertEquals(listOf("f.bin"), Files.list(dir).use { s -> s.map { it.fileName.toString() }.toList() })
    }

    @Test
    fun `a failure that retrying cannot fix deletes the partial and a transport failure keeps it`() {
        keepPrefix(3_000)

        assertFailsWith<IOException> {
            runBlocking { ResumableStaging.cleanupOnFailure(destination) { throw IOException("reset") } }
        }
        assertEquals(3_000L, ResumableStaging.keptOffset(destination, identity), "a transport failure keeps the prefix")

        assertFailsWith<RemoteIncompleteDownloadException> {
            runBlocking {
                ResumableStaging.cleanupOnFailure(destination) { throw RemoteIncompleteDownloadException("short", 1, 2) }
            }
        }
        assertEquals(0L, ResumableStaging.keptOffset(destination, identity), "a permanent failure drops it")
        assertFalse(Files.exists(dir.resolve("f.bin" + ResumableStaging.PARTIAL_SUFFIX)))
    }

    @Test
    fun `a tracking download staging name is a one-attempt name`() {
        assertFalse(ResumableStaging.isPersistent(dir.resolve(".f.bin.unidrive-download-0b0c7a1e-1c1c-4c1c-8c1c-0b0c7a1e1c1c")))
        assertTrue(ResumableStaging.isPersistent(dir.resolve("f.bin")))
    }

    @Test
    fun `the staging name TrackingEngine builds from DOWNLOAD_STAGING_INFIX is a one-attempt name`() {
        // #1480: built as TrackingEngine builds it, so a rename of the regex literal alone fails here.
        val uuid = "0b0c7a1e-1c1c-4c1c-8c1c-0b0c7a1e1c1c"
        assertFalse(ResumableStaging.isPersistent(dir.resolve(".f.bin${FrozenNames.DOWNLOAD_STAGING_INFIX}$uuid")))
        assertFalse(ResumableStaging.isPersistent(dir.resolve("f.bin.hydrating-$uuid")))
        // Near misses: no leading dot before the infix, a dash missing, a short uuid.
        assertTrue(ResumableStaging.isPersistent(dir.resolve("f.binunidrive-download-$uuid")))
        assertTrue(ResumableStaging.isPersistent(dir.resolve(".f.bin.unidrive-download$uuid")))
        assertTrue(ResumableStaging.isPersistent(dir.resolve(".f.bin${FrozenNames.DOWNLOAD_STAGING_INFIX}0b0c7a1e")))
    }

    @Test
    fun `a failed mid-stream checkpoint does not abort the transfer`() {
        val destination = dir.resolve("g.bin")
        val staging = assertNotNull(ResumableStaging.open(destination, identity.copy(size = 20L * 1024 * 1024)))
        // A non-empty folder where the record goes: moving the record over it fails, as a scanner's lock does on Windows.
        val sidecar = dir.resolve("g.bin" + ResumableStaging.SIDECAR_SUFFIX)
        Files.createDirectories(sidecar)
        Files.write(sidecar.resolve("keep"), ByteArray(1))

        staging.write(ByteArray(5 * 1024 * 1024), 0, 5 * 1024 * 1024)

        assertEquals(5L * 1024 * 1024, staging.offset)
        staging.discard()
    }

    @Test
    fun `a one-attempt staging name never keeps its partial`() {
        val staging = dir.resolve("f.bin.hydrating-0b0c7a1e-1c1c-4c1c-8c1c-0b0c7a1e1c1c")
        assertFalse(ResumableStaging.isPersistent(staging))
        assertNotNull(ResumableStaging.open(staging, identity)).also {
            it.write(payload, 0, 10)
            it.release()
        }

        assertFailsWith<IOException> {
            runBlocking { ResumableStaging.cleanupOnFailure(staging) { throw IOException("reset") } }
        }

        assertFalse(Files.exists(dir.resolve(staging.fileName.toString() + ResumableStaging.PARTIAL_SUFFIX)))
    }

    @Test
    fun `a name with no room for the partial names is not resumable`() {
        val long = dir.resolve("x".repeat(250))

        assertNull(ResumableStaging.open(long, identity))
        assertEquals(0L, ResumableStaging.keptOffset(long, identity))
        assertTrue(Files.list(dir).use { it.count() } == 0L)
    }

    // The JDK throws (and swallows) NoSuchFileException / FileAlreadyExistsException inside file calls; JFR sees every throw.
    private fun filesystemThrows(block: () -> Unit): List<String> {
        jdk.jfr.Recording().use { rec ->
            rec.enable("jdk.JavaExceptionThrow").withStackTrace()
            rec.start()
            block()
            rec.stop()
            val out = java.nio.file.Files.createTempFile("jfr-1087", ".jfr")
            try {
                rec.dump(out)
                return jdk.jfr.consumer.RecordingFile.readAllEvents(out)
                    .filter { it.eventType.name == "jdk.JavaExceptionThrow" }
                    .mapNotNull { it.getClass("thrownClass")?.name }
                    .filter { it.endsWith("NoSuchFileException") || it.endsWith("FileAlreadyExistsException") }
            } finally {
                java.nio.file.Files.deleteIfExists(out)
            }
        }
    }

    @Test
    fun a_fresh_download_in_an_existing_folder_throws_no_file_exception() {
        var staging: ResumableStaging? = null
        val thrown = filesystemThrows { staging = ResumableStaging.open(destination, identity) }
        staging?.release()
        assertNotNull(staging)
        assertEquals(emptyList<String>(), thrown)
    }

    @Test
    fun continuing_a_kept_prefix_in_an_existing_folder_throws_no_file_exception() {
        keepPrefix(4_000)
        var staging: ResumableStaging? = null
        val thrown = filesystemThrows { staging = ResumableStaging.open(destination, identity) }
        staging?.release()
        assertNotNull(staging)
        assertEquals(emptyList<String>(), thrown)
    }

    @Test
    fun reading_a_missing_record_throws_no_file_exception_and_names_no_identity() {
        val sidecar = dir.resolve("f.bin" + ResumableStaging.SIDECAR_SUFFIX)
        var recorded: ResumeIdentity? = identity
        val thrown = filesystemThrows { recorded = ResumableStaging.recordedIdentity(sidecar) }
        assertNull(recorded)
        assertEquals(emptyList<String>(), thrown)
    }

    @Test
    fun a_missing_destination_folder_is_still_created() {
        val nested = dir.resolve("a").resolve("b").resolve("f.bin")
        val staging = assertNotNull(ResumableStaging.open(nested, identity))
        staging.release()
        assertTrue(Files.isDirectory(nested.parent))
    }

    @Test
    fun a_kept_prefix_is_still_continued_and_a_missing_sidecar_still_means_no_prefix() {
        keepPrefix(4_000)
        val again = assertNotNull(ResumableStaging.open(destination, identity))
        assertEquals(4_000L, again.offset)
        again.release()
        val other = dir.resolve("other.bin")
        val fresh = assertNotNull(ResumableStaging.open(other, identity))
        assertEquals(0L, fresh.offset)
        fresh.release()
    }

    // #1407: chunks of a few KiB are gathered; the file takes one write per buffer, never a byte out of order.
    private val big = ByteArray(2 * 1024 * 1024 + 123) { (it * 31 % 251).toByte() }

    @Test
    fun `small writes are gathered and reach the file whole and in order`() {
        val staging = assertNotNull(ResumableStaging.open(destination, ResumeIdentity("item-1", "etag-A", big.size.toLong())))
        var at = 0
        while (at < big.size) {
            val n = minOf(8 * 1024, big.size - at)
            staging.write(big, at, n)
            at += n
        }
        assertEquals(big.size.toLong(), staging.offset, "the offset counts the gathered bytes")
        assertTrue(Files.size(staging.partialPath) < big.size, "the tail is still gathered, not written chunk by chunk")
        assertTrue(Files.size(staging.partialPath) > 0, "full buffers were written")

        val finished = staging.finish()

        assertContentEquals(big, Files.readAllBytes(finished))
    }

    @Test
    fun `a released partial keeps every gathered byte for the retry`() {
        val total = 1_200_000
        val id = ResumeIdentity("item-1", "etag-A", 5_000_000L)
        val staging = assertNotNull(ResumableStaging.open(destination, id))
        var at = 0
        while (at < total) {
            val n = minOf(8 * 1024, total - at)
            staging.write(big, at, n)
            at += n
        }
        staging.release()

        assertEquals(total.toLong(), ResumableStaging.keptOffset(destination, id))
        val again = assertNotNull(ResumableStaging.open(destination, id, expectedOffset = total.toLong()))
        again.release() // the lock is mandatory on Windows: read the file after it is let go
        assertContentEquals(big.copyOf(total), Files.readAllBytes(again.partialPath))
    }

    @Test
    fun `a write as large as the buffer is written through after the gathered bytes`() {
        val staging = assertNotNull(ResumableStaging.open(destination, ResumeIdentity("item-1", "etag-A", big.size.toLong())))
        staging.write(big, 0, 10)
        staging.write(big, 10, big.size - 10)

        assertContentEquals(big, Files.readAllBytes(staging.finish()))
    }

    @Test
    fun `a full resumed download hashes and replays the same bytes with gathered writes`() = runBlocking {
        val id = ResumeIdentity("item-1", "etag-A", big.size.toLong())
        val first = assertNotNull(ResumableStaging.open(destination, id))
        first.write(big, 0, 700_000)
        first.release()
        val staging = assertNotNull(ResumableStaging.open(destination, id, expectedOffset = 700_000))
        val replayed = java.io.ByteArrayOutputStream()
        staging.replayPrefix { b, n -> replayed.write(b, 0, n) }
        assertContentEquals(big.copyOf(700_000), replayed.toByteArray())
        staging.append(ByteReadChannel(big.copyOfRange(700_000, big.size)))
        assertEquals(big.size.toLong(), staging.offset)
        staging.commit(destination)

        assertContentEquals(big, Files.readAllBytes(destination))
    }

    private val sidecar get() = destination.resolveSibling("f.bin" + ResumableStaging.SIDECAR_SUFFIX)

    // gkrost/universal-drive-core#1712: a force and a record are for a body that will be continued, not for one that is committed next.
    @Test
    fun `a body that arrives whole is forced once, by the commit, and never gets a record`() {
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        var forces = 0
        staging.forceData = { forces++ }

        runBlocking { staging.append(ByteReadChannel(payload)) }

        assertEquals(0, forces, "the commit forces the whole file")
        assertFalse(Files.exists(sidecar), "a record of a whole body is deleted at once")
        assertEquals(payload.size.toLong(), Files.size(staging.partialPath), "every byte is in the file")
        runBlocking { staging.commit(destination) }
        assertEquals(1, forces)
        assertContentEquals(payload, Files.readAllBytes(destination))
    }

    @Test
    fun `a body cut by a failure or by its consumer is forced and recorded before the failure is rethrown`() {
        val cut = ByteChannel()
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        var forces = 0
        staging.forceData = { forces++ }
        val failure =
            assertFailsWith<IOException> {
                runBlocking {
                    cut.writeFully(payload, 0, 4_000)
                    cut.flush()
                    staging.append(cut) { _, _ -> cut.cancel(IOException("reset")) }
                }
            }
        assertTrue("reset" in failure.toString(), "$failure")
        assertEquals(1, forces)
        assertEquals(4_000L, ResumableStaging.keptOffset(destination, identity))

        assertFailsWith<IllegalStateException> { runBlocking { staging.append(ByteReadChannel(payload.copyOfRange(4_000, 6_000))) { _, _ -> error("too slow") } } }
        assertEquals(2, forces)
        assertEquals(6_000L, ResumableStaging.keptOffset(destination, identity))
        staging.release()
    }

    @Test
    fun `a body that ends short without a failure is recorded when the partial is released`() {
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        runBlocking { staging.append(ByteReadChannel(payload.copyOf(4_000))) }
        staging.release()

        assertEquals(4_000L, ResumableStaging.keptOffset(destination, identity))
    }

    @Test
    fun `a process that dies between the last byte and the commit still finds its older record`() {
        keepPrefix(3_000)
        val staging = assertNotNull(ResumableStaging.open(destination, identity, expectedOffset = 3_000))
        runBlocking { staging.append(ByteReadChannel(payload.copyOfRange(3_000, payload.size))) }

        // A record that names the whole object is no prefix: the next attempt would start from zero.
        assertEquals(3_000L, ResumableStaging.keptOffset(destination, identity))
        staging.discard()
    }

    // gkrost/universal-drive-core#1712: the last write of a whole body can land exactly on a checkpoint. A record there named every byte
    // and forced the file for nothing: the commit forces it next.
    @Test
    fun `a whole body that ends exactly on a checkpoint gets no record, a fresh one and a resumed one alike`() {
        val mib = ByteArray(1024 * 1024) { (it % 251).toByte() }
        val interval = 64L * 1024 * 1024
        val fresh = assertNotNull(ResumableStaging.open(dir.resolve("h.bin"), ResumeIdentity("item-1", "etag-A", interval)))
        var forces = 0
        fresh.forceData = { forces++ }

        repeat(64) { fresh.write(mib, 0, mib.size) }

        assertEquals(0, forces, "a record of every byte is no prefix; the commit forces the whole file")
        assertFalse(Files.exists(dir.resolve("h.bin" + ResumableStaging.SIDECAR_SUFFIX)))
        fresh.discard()

        // Resumed with exactly one interval left: 64 MiB are kept, 64 MiB come.
        val resumed = dir.resolve("i.bin")
        val id = ResumeIdentity("item-2", "etag-A", 2 * interval)
        val kept = assertNotNull(ResumableStaging.open(resumed, id))
        kept.forceData = {}
        repeat(64) { kept.write(mib, 0, mib.size) }
        kept.release()
        assertEquals(interval, ResumableStaging.keptOffset(resumed, id))

        val staging = assertNotNull(ResumableStaging.open(resumed, id, expectedOffset = interval))
        forces = 0
        staging.forceData = { forces++ }
        repeat(64) { staging.write(mib, 0, mib.size) }
        assertEquals(0, forces, "the last interval of a body of known size is not recorded either")
        runBlocking { staging.commit(resumed) }
        assertEquals(1, forces)
        assertEquals(2 * interval, Files.size(resumed))
    }

    // #1407: what a streamed read that watches the destination counts (StagingDrops); the hook runs after the bytes are gone.
    private fun <T> drops(block: () -> T): Int {
        var n = 0
        val count = { n++; Unit }
        StagingDrops.watch(destination, count)
        try {
            block()
        } finally {
            StagingDrops.unwatch(destination, count)
        }
        return n
    }

    @Test
    fun `a 200 to a ranged request tells a streamed reader that the prefix it may have read is gone`() {
        keepPrefix(3_000)
        val staging = assertNotNull(ResumableStaging.open(destination, identity, expectedOffset = 3_000))

        val n = drops { assertEquals(RangeAnswer.BODY_FROM_ZERO, staging.answerFor(200, null)) }

        assertEquals(1, n, "the prefix was emptied in place: same name, length zero")
        assertEquals(0L, Files.size(staging.partialPath))
        staging.discard()
    }

    @Test
    fun `a refused range over an empty partial drops nothing`() {
        val staging = assertNotNull(ResumableStaging.open(destination, identity))

        val n = drops { assertEquals(RangeAnswer.REFETCH, staging.answerFor(206, "bytes 5-9/10000")) }

        assertEquals(0, n, "no byte was there to read")
        staging.discard()
    }

    @Test
    fun `a partial cut back to its record when it is opened again is a drop`() {
        keepPrefix(3_000)
        // A process that died between two records: the file holds more than the record names.
        Files.write(destination.resolveSibling("f.bin" + ResumableStaging.PARTIAL_SUFFIX), payload.copyOfRange(3_000, 5_000), java.nio.file.StandardOpenOption.APPEND)

        val n = drops { assertNotNull(ResumableStaging.open(destination, identity)).release() }

        assertEquals(1, n, "the 2000 bytes past the record were cut")
    }

    @Test
    fun `a partial opened at its whole length is no drop`() {
        keepPrefix(3_000)

        val n = drops { assertNotNull(ResumableStaging.open(destination, identity, expectedOffset = 3_000)).release() }

        assertEquals(0, n)
    }

    @Test
    fun `a discarded partial that held bytes is a drop, by the handle and by the name`() {
        val staging = assertNotNull(ResumableStaging.open(destination, identity))
        staging.write(payload, 0, 100)
        staging.flush()
        assertEquals(1, drops { staging.discard() })

        keepPrefix(200)
        assertEquals(1, drops { ResumableStaging.discardFor(destination) })
        assertEquals(0, drops { ResumableStaging.discardFor(destination) }, "nothing left to drop")
    }

    // #1509: the stall watchdog sees a download's progress only in the file; at 4 KiB/s a 256 KiB buffer would hold it still for 64 s.
    @Test
    fun `a slow live write stream reaches the partial within two seconds`() {
        val staging = assertNotNull(ResumableStaging.open(destination, ResumeIdentity("item-1", "etag-A", 10L * 1024 * 1024)))
        var nowMs = 0L
        staging.clockNanos = { nowMs * 1_000_000 }
        val chunk = ByteArray(8 * 1024)
        var lastSize = 0L
        var lastGrowthMs = 0L
        var longestStillMs = 0L
        for (second in 0 until 130) {
            nowMs = second * 1_000L
            staging.write(chunk, 0, chunk.size)
            val size = Files.size(staging.partialPath)
            if (size != lastSize) {
                longestStillMs = maxOf(longestStillMs, nowMs - lastGrowthMs)
                lastSize = size
                lastGrowthMs = nowMs
            }
        }
        staging.discard()

        assertTrue(longestStillMs <= 2_000, "the partial stood still for $longestStillMs ms while 8 KiB arrived every second")
    }

    @Test
    fun `a failed record waits a whole interval before the partial is forced again`() {
        val destination = dir.resolve("g.bin")
        val id = ResumeIdentity("item-1", "etag-A", 512L * 1024 * 1024)
        val staging = assertNotNull(ResumableStaging.open(destination, id))
        var forces = 0
        staging.forceData = { forces++ }
        // A non-empty folder where the record goes: moving the record over it fails, as a scanner's lock does on Windows.
        val sidecar = dir.resolve("g.bin" + ResumableStaging.SIDECAR_SUFFIX)
        Files.createDirectories(sidecar)
        Files.write(sidecar.resolve("keep"), ByteArray(1))
        val mib = ByteArray(1024 * 1024) { (it % 251).toByte() }
        val small = ByteArray(8 * 1024)

        repeat(64) { staging.write(mib, 0, mib.size) } // 64 MiB: the first record is due, and fails
        assertEquals(1, forces)
        repeat(128) { staging.write(small, 0, small.size) } // one MiB more, in the chunks a network hands over
        assertEquals(1, forces, "a failed record must not force the partial on every small write")

        sidecar.toFile().deleteRecursively()
        repeat(63) { staging.write(mib, 0, mib.size) } // 128 MiB: the next record is due 64 MiB after the failed one
        assertEquals(2, forces)
        assertEquals(128L * 1024 * 1024, staging.offset)
        assertEquals(staging.offset, Files.size(staging.partialPath), "the record follows a flush")
        assertEquals(staging.offset, ResumableStaging.keptOffset(destination, id), "the record names the flushed prefix")

        staging.write(small, 0, small.size)
        staging.release() // the last record is not held back by the interval
        assertEquals(3, forces)
        assertEquals(128L * 1024 * 1024 + small.size, ResumableStaging.keptOffset(destination, id))
    }

    @Test
    fun `a data write that fails at a checkpoint fails the transfer`() {
        val staging = assertNotNull(ResumableStaging.open(destination, ResumeIdentity("item-1", "etag-A", 512L * 1024 * 1024)))
        staging.forceData = {}
        val mib = ByteArray(1024 * 1024)
        repeat(63) { staging.write(mib, 0, mib.size) }
        staging.write(mib, 0, 768 * 1024) // written through: 63.75 MiB in the file
        staging.write(mib, 0, 256 * 1024 - 4096) // gathered
        var writes = 0
        staging.writeAt = { c, b, at -> if (++writes == 2) throw IOException("no space left on device") else c.write(b, at) }

        // 4 KiB fill the buffer (its write takes the file to 64 MiB, a record is due); the other 4 KiB are written before the record, and fail.
        assertFailsWith<IOException> { staging.write(mib, 0, 8 * 1024) }

        assertEquals(64L * 1024 * 1024, staging.offset, "the offset is what the file holds")
        staging.discard()
    }
}
