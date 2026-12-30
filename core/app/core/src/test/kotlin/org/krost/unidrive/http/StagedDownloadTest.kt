package org.krost.unidrive.http

import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.cancel
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.RemoteIncompleteDownloadException
import java.io.IOException
import java.nio.file.AccessDeniedException
import java.nio.file.Files
import java.nio.file.Path
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.test.AfterTest
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/** #222 item 4: the one download-to-staging-then-atomic-move that Dropbox and S3 share, with Internxt's typed refusal of a body of another length. */
class StagedDownloadTest {
    private lateinit var dir: Path
    private lateinit var destination: Path

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("staged-download")
        destination = dir.resolve("f.bin")
    }

    @AfterTest
    fun tearDown() {
        dir.toFile().deleteRecursively()
    }

    private fun folder(): List<String> = Files.list(dir).use { s -> s.map { it.fileName.toString() }.sorted().toList() }

    @Test
    fun `a complete body replaces the destination and no staging file is left`() =
        runTest {
            Files.writeString(destination, "old")
            val payload = ByteArray(200 * 1024 + 7) { (it % 251).toByte() }

            val written = writeStagedDownload(ByteReadChannel(payload), destination, payload.size.toLong(), "test download")

            assertEquals(payload.size.toLong(), written)
            assertContentEquals(payload, Files.readAllBytes(destination))
            assertEquals(listOf("f.bin"), folder())
        }

    @Test
    fun `a body that arrives in small chunks is written whole across buffer boundaries`() =
        runTest {
            // #1407: the chunks are gathered into 256 KiB writes; a length that is no multiple of the buffer ends in a partial one.
            val payload = ByteArray(2 * 512 * 1024 + 4099) { (it * 7 % 251).toByte() }
            val body = ByteChannel()
            val sender =
                async {
                    var at = 0
                    while (at < payload.size) {
                        val n = minOf(8 * 1024, payload.size - at)
                        body.writeFully(payload, at, at + n)
                        at += n
                    }
                    body.close()
                }

            val written = writeStagedDownload(body, destination, payload.size.toLong(), "test download")
            sender.await()

            assertEquals(payload.size.toLong(), written)
            assertContentEquals(payload, Files.readAllBytes(destination))
            assertEquals(listOf("f.bin"), folder())
        }

    @Test
    fun `a hashing download answers the SHA-256 of the body and the stats the finished file has`() =
        runTest {
            // #1406: the digest is taken as the body is written, over buffer boundaries too.
            val payload = ByteArray(512 * 1024 + 4099) { (it * 7 % 251).toByte() }

            val got = writeStagedDownloadHashing(ByteReadChannel(payload), destination, payload.size.toLong(), "test download")

            val expected = java.security.MessageDigest.getInstance("SHA-256").digest(payload).joinToString("") { "%02x".format(it) }
            assertEquals(payload.size.toLong(), got.bytes)
            assertEquals(expected, got.sha256)
            assertEquals(Files.size(destination), got.stagedSize)
            assertEquals(Files.getLastModifiedTime(destination).toMillis(), got.stagedMtimeMillis)
        }

    @Test
    fun `a hashing download of a truncated body is refused and leaves no staging file`() =
        runTest {
            assertFailsWith<RemoteIncompleteDownloadException> {
                writeStagedDownloadHashing(ByteReadChannel(ByteArray(10)), destination, 20L, "test download")
            }
            assertEquals(emptyList(), folder())
        }

    // gkrost/universal-drive-core#1718: with a heap of 2 GiB a G1 region is 1 MiB, and an array of half a region takes one of its own.
    @Test
    fun `the buffer fits the body and never takes a G1 region of its own`() {
        assertEquals(256 * 1024, stagedBufferBytes(null))
        assertEquals(256 * 1024, stagedBufferBytes(-1L))
        assertEquals(256 * 1024, stagedBufferBytes(5L * 1024 * 1024 * 1024))
        assertEquals(100_000, stagedBufferBytes(100_000L))
        assertEquals(8 * 1024, stagedBufferBytes(1L), "a wrong small length must not mean a write per byte")
    }

    @Test
    fun `an unknown or negative declared length is not checked`() =
        runTest {
            assertEquals(3L, writeStagedDownload(ByteReadChannel("abc".toByteArray()), destination, null, "test download"))
            assertEquals(2L, writeStagedDownload(ByteReadChannel("de".toByteArray()), destination, -1L, "test download"))
            assertEquals("de", Files.readString(destination))
        }

    @Test
    fun `a body shorter or longer than declared is refused with the typed failure and the old file stays`() =
        runTest {
            for ((body, declared) in listOf(5 to 100L, 100 to 5L)) {
                Files.writeString(destination, "old")

                val e =
                    assertFailsWith<RemoteIncompleteDownloadException> {
                        writeStagedDownload(ByteReadChannel(ByteArray(body)), destination, declared, "test download")
                    }

                assertEquals(body.toLong(), e.storedBytes)
                assertEquals(declared, e.declaredBytes)
                assertTrue(e.message!!.startsWith("Truncated test download: got $body of $declared bytes"), e.message)
                assertEquals("old", Files.readString(destination), "the destination keeps its previous bytes")
                assertEquals(listOf("f.bin"), folder(), "the staging file is deleted")
            }
        }

    @Test
    fun `a body cut off by a failure propagates that failure, not the typed one, and leaves the old file and no staging file`() =
        runTest {
            Files.writeString(destination, "old")
            // Ten bytes arrive, then the connection resets. Ktor's readAvailable then answers -1 as for a clean end (checked
            // against the ktor-io of this build); only closedCause says it was a failure.
            val channel = ByteChannel(autoFlush = true)
            channel.writeFully(ByteArray(10))
            channel.cancel(IOException("connection reset"))

            val e = assertFailsWith<IOException> { writeStagedDownload(channel, destination, 100L, "test download") }

            assertEquals("connection reset", e.message, "the read failure itself, not a short stored object")
            assertEquals("old", Files.readString(destination))
            assertEquals(listOf("f.bin"), folder())
        }

    @Test
    fun `a destination name at the component limit still stages`() =
        runTest {
            val long = dir.resolve("n".repeat(250) + ".bin")

            assertEquals(4L, writeStagedDownload(ByteReadChannel("data".toByteArray()), long, 4L, "test download"))

            assertEquals("data", Files.readString(long))
            assertEquals(listOf(long.fileName.toString()), folder())
        }

    @Test
    fun `the folder of the destination is created`() =
        runTest {
            val nested = dir.resolve("a/b/f.bin")

            writeStagedDownload(ByteReadChannel("x".toByteArray()), nested, 1L, "test download")

            assertEquals("x", Files.readString(nested))
        }

    // The JDK throws (and swallows) a FileAlreadyExistsException inside Files.createDirectories on an existing folder;
    // JFR sees every throw, caught or not — the measurement the #1087 idle-path findings and their guard tests use.
    private suspend fun createDirectoriesThrows(block: suspend () -> Unit): List<String> {
        jdk.jfr.Recording().use { rec ->
            rec.enable("jdk.JavaExceptionThrow").withStackTrace()
            rec.start()
            block()
            rec.stop()
            val out = Files.createTempFile("jfr-1207", ".jfr")
            try {
                rec.dump(out)
                return jdk.jfr.consumer.RecordingFile.readAllEvents(out)
                    .filter { it.eventType.name == "jdk.JavaExceptionThrow" }
                    .filter { e -> e.stackTrace?.frames.orEmpty().any { it.method.name == "createDirectories" } }
                    .mapNotNull { it.getClass("thrownClass")?.name }
            } finally {
                Files.deleteIfExists(out)
            }
        }
    }

    @Test
    fun `a download into an existing folder throws no file exception inside the JDK`() =
        runTest {
            Files.createDirectories(dir)

            val thrown = createDirectoriesThrows { writeStagedDownload(ByteReadChannel("x".toByteArray()), destination, 1L, "test download") }

            assertEquals(emptyList<String>(), thrown)
        }

    private fun payload(): ByteReadChannel = ByteReadChannel("data".toByteArray())

    @Test
    fun `a destination that is locked for a moment is retried and the finished download lands`() =
        runTest {
            Files.writeString(destination, "old")
            val delays = mutableListOf<Long>()
            var attempts = 0
            val steps =
                StagedDownloadSteps(
                    move = { from, to ->
                        attempts++
                        if (attempts <= 2) throw AccessDeniedException(to.toString())
                        Files.move(from, to, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
                    },
                    windows = true,
                    delayMs = { delays += it },
                )

            assertEquals(4L, writeStagedDownload(payload(), destination, 4L, "test download", steps))

            assertEquals(3, attempts)
            assertEquals(listOf(100L, 300L), delays)
            assertEquals("data", Files.readString(destination))
            assertEquals(listOf("f.bin"), folder())
        }

    @Test
    fun `a destination that stays locked fails with the lock and leaves the old file and no staging file`() =
        runTest {
            Files.writeString(destination, "old")
            val steps = StagedDownloadSteps(move = { _, to -> throw AccessDeniedException(to.toString()) }, windows = true, delayMs = {})

            assertFailsWith<AccessDeniedException> { writeStagedDownload(payload(), destination, 4L, "test download", steps) }

            assertEquals("old", Files.readString(destination))
            assertEquals(listOf("f.bin"), folder())
        }

    @Test
    fun `the data is forced to disk once, after the last byte and before the move`() =
        runTest {
            val events = mutableListOf<String>()
            val steps =
                StagedDownloadSteps(
                    force = { channel ->
                        events += "force at ${channel.position()}"
                        channel.force(false)
                    },
                    move = { from, to ->
                        events += "move"
                        Files.move(from, to, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
                    },
                    windows = false,
                )

            writeStagedDownload(payload(), destination, 4L, "test download", steps)

            assertEquals(listOf("force at 4", "move"), events)
        }

    @Test
    fun `a staging file that cannot be deleted does not hide the failure that caused the cleanup`() =
        runTest {
            val steps =
                StagedDownloadSteps(
                    move = { from, _ ->
                        // the staging name becomes a folder that is not empty, so the cleanup's delete fails
                        Files.delete(from)
                        Files.createDirectory(from)
                        Files.writeString(from.resolve("x"), "x")
                        throw IOException("the move failed")
                    },
                    windows = false,
                )

            val e = assertFailsWith<IOException> { writeStagedDownload(payload(), destination, 4L, "test download", steps) }

            assertEquals("the move failed", e.message)
            // the coroutine machinery may hand the caller a copy of the failure whose cause is the original
            val original = generateSequence<Throwable>(e) { it.cause }.first { it.suppressed.isNotEmpty() }
            assertEquals(1, original.suppressed.size, "the failed cleanup is attached, not thrown instead")
        }

    @Test
    fun `an Error while the data is written leaves the old file and no staging file`() =
        runTest {
            Files.writeString(destination, "old")
            val steps = StagedDownloadSteps(force = { throw OutOfMemoryError("test") }, windows = false)

            assertFailsWith<OutOfMemoryError> { writeStagedDownload(payload(), destination, 4L, "test download", steps) }

            assertEquals("old", Files.readString(destination))
            assertEquals(listOf("f.bin"), folder(), "an Error is not a reason to leave the partial staging file behind")
        }
    @Test
    fun `overlapping downloads into one destination do not share a staging name`() = runTest {
        // Client-side review: the staging name was one fixed CREATE/TRUNCATE sibling, so two overlapping downloads
        // zero-filled each other and a crash leftover sat at the same name for the next download to truncate.
        val destination = dir.resolve("shared.bin")
        val bodies =
            listOf(
                ByteArray(40_000) { 'a'.code.toByte() },
                ByteArray(40_000) { 'b'.code.toByte() },
            )
        coroutineScope {
            val first = async { writeStagedDownload(ByteReadChannel(bodies[0]), destination, bodies[0].size.toLong(), "test download") }
            val second = async { writeStagedDownload(ByteReadChannel(bodies[1]), destination, bodies[1].size.toLong(), "test download") }
            first.await()
            second.await()
        }
        assertEquals(bodies[0].size.toLong(), Files.size(destination))
        assertEquals(
            emptyList(),
            Files.list(dir).use { s -> s.map { it.fileName.toString() }.filter { it.endsWith(".unidrive-tmp") }.toList() },
            "no staging file stays behind",
        )
    }

    // #1407: a streamed read that watches the destination counts the drops of its staging file (StagingDrops).
    private suspend fun drops(block: suspend () -> Unit): Int {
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
    fun `a failed attempt that wrote bytes tells a streamed reader that its staging file is gone`() =
        runTest {
            // The body is written whole, then refused for its length: the file held 100 bytes when it was deleted.
            val n = drops { assertFailsWith<RemoteIncompleteDownloadException> { writeStagedDownload(ByteReadChannel(ByteArray(100)), destination, 200L, "test download") } }

            assertEquals(1, n)
            assertEquals(emptyList(), folder())
        }

    @Test
    fun `a failed attempt that wrote nothing and a complete one drop nothing`() =
        runTest {
            val empty = ByteChannel(autoFlush = true)
            empty.cancel(IOException("connection reset"))
            assertEquals(0, drops { assertFailsWith<IOException> { writeStagedDownload(empty, destination, null, "test download") } })

            assertEquals(0, drops { writeStagedDownload(ByteReadChannel(ByteArray(10)), destination, 10L, "test download") })
        }

    // #1512: the stats of the staged file name a digest; a plain download has none to name and reads none.
    private fun countingStats(
        calls: java.util.concurrent.atomic.AtomicInteger,
        fail: Boolean = false,
    ) = StagedDownloadSteps(
        attributes = {
            calls.incrementAndGet()
            if (fail) throw IOException("the scanner holds the file")
            Files.readAttributes(it, java.nio.file.attribute.BasicFileAttributes::class.java)
        },
    )

    @Test
    fun `plain downloads of many small files read no stats of the staged file`() =
        runTest {
            val calls = java.util.concurrent.atomic.AtomicInteger()
            val steps = countingStats(calls)

            repeat(200) { i -> writeStagedDownload(ByteReadChannel(ByteArray(4096) { it.toByte() }), dir.resolve("s$i.bin"), 4096L, "test download", steps) }

            assertEquals(0, calls.get())
        }

    @Test
    fun `hashing downloads of many small files read the staged file's stats once each`() =
        runTest {
            val calls = java.util.concurrent.atomic.AtomicInteger()
            val steps = countingStats(calls)

            repeat(200) { i ->
                val got = stageDownload(ByteReadChannel(ByteArray(4096)), dir.resolve("h$i.bin"), 4096L, "test download", steps, java.security.MessageDigest.getInstance("SHA-256"))
                assertEquals(Files.size(dir.resolve("h$i.bin")), got.stagedSize)
                assertEquals(Files.getLastModifiedTime(dir.resolve("h$i.bin")).toMillis(), got.stagedMtimeMillis)
            }

            assertEquals(200, calls.get())
        }

    @Test
    fun `a plain download is not failed by stats it does not need`() =
        runTest {
            Files.writeString(destination, "old")
            val calls = java.util.concurrent.atomic.AtomicInteger()

            assertEquals(4L, writeStagedDownload(ByteReadChannel("data".toByteArray()), destination, 4L, "test download", countingStats(calls, fail = true)))

            assertEquals("data", Files.readString(destination))
        }

    @Test
    fun `a hashing download whose stats cannot be read fails and leaves the old file and no staging file`() =
        runTest {
            Files.writeString(destination, "old")
            val calls = java.util.concurrent.atomic.AtomicInteger()

            assertFailsWith<IOException> {
                stageDownload(ByteReadChannel("data".toByteArray()), destination, 4L, "test download", countingStats(calls, fail = true), java.security.MessageDigest.getInstance("SHA-256"))
            }

            assertEquals("old", Files.readString(destination))
            assertEquals(listOf("f.bin"), folder())
        }

    // #1509: the mount's stall watchdog (DownloadStallWatchdog) sees a download's progress only in the staging file's size,
    // sampled every tenth of its limit; the limit is 60 s at the least. This is that rule, on virtual time.
    private class StallSeen(val atMs: Long) : Exception("no growth of the staging file for $STALL_LIMIT_MS ms (at $atMs ms)")

    private fun stagedBytes(): Long {
        if (Files.exists(destination)) return Files.size(destination)
        return Files.list(dir).use { s ->
            s.filter { it.fileName.toString().let { n -> n.startsWith("f.bin.") && n.endsWith(FrozenNames.STAGING_SUFFIX) } }
                .map { Files.size(it) }
                .toList()
                .maxOrNull() ?: 0L
        }
    }

    private suspend fun kotlinx.coroutines.test.TestScope.underStallWatch(attempt: suspend () -> Long): Long =
        coroutineScope {
            val poll = STALL_LIMIT_MS / 10
            val watcher =
                launch {
                    var last = stagedBytes()
                    var idle = 0L
                    while (true) {
                        delay(poll)
                        val now = stagedBytes()
                        if (now != last) {
                            last = now
                            idle = 0L
                        } else {
                            idle += poll
                            if (idle >= STALL_LIMIT_MS) throw StallSeen(testScheduler.currentTime)
                        }
                    }
                }
            try {
                attempt()
            } finally {
                watcher.cancel()
            }
        }

    // The download runs on the test's own dispatcher and clock, so the body's seconds and the watchdog's are the same seconds.
    private fun kotlinx.coroutines.test.TestScope.virtualSteps() =
        StagedDownloadSteps(nanoTime = { testScheduler.currentTime * 1_000_000 }, io = EmptyCoroutineContext)

    @Test
    fun `a slow live body grows the staging file before the stall watchdog's limit`() =
        runTest {
            val chunk = ByteArray(8 * 1024) { (it % 251).toByte() }
            val seconds = 130 // more than twice the limit
            val body = ByteChannel()
            launch {
                repeat(seconds) {
                    body.writeFully(chunk)
                    body.flush()
                    delay(1_000)
                }
                body.close()
            }

            val written = underStallWatch { writeStagedDownload(body, destination, seconds * 8L * 1024, "test download", virtualSteps()) }

            assertEquals(seconds * 8L * 1024, written)
        }

    @Test
    fun `a body whose input stops is still seen as stalled`() =
        runTest {
            val body = ByteChannel()
            launch {
                repeat(3) {
                    body.writeFully(ByteArray(8 * 1024))
                    body.flush()
                    delay(1_000)
                }
                // The line goes quiet: no more bytes, no end.
            }

            val stall = assertFailsWith<StallSeen> { underStallWatch { writeStagedDownload(body, destination, 1L shl 20, "test download", virtualSteps()) } }

            assertTrue(stall.atMs <= 3_000 + STALL_LIMIT_MS + STALL_LIMIT_MS / 10, "seen at ${stall.atMs} ms, the last byte came at 2,000 ms")
            body.cancel(IOException("abandoned"))
        }

    private companion object {
        const val STALL_LIMIT_MS = 60_000L
    }
}
