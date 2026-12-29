package org.krost.unidrive.http

import io.ktor.http.ContentType
import io.ktor.http.content.OutgoingContent
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.cancel
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.Locale
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/**
 * Write-progress watchdog for data-plane PUTs. The engine's socket timeout is read-idle and the server is silent until
 * the whole body arrived, so it would cut slow but moving uploads (which restart at byte 0).
 * The body is sent through [progressTrackingBody] / [progressTrackingFileBody], recording into [UploadProgress].
 * [withUploadWatchdog] cuts only when no body byte was written for the idle window, or no answer came within the
 * response wait after the last one. The engine's own timeouts are raised above both
 * ([UploadTimeoutPolicy.computeWatchedOuterLimitMs]).
 */
public class UploadProgress(
    /** For the failure text. */
    public val totalBytes: Long,
    private val nanoTime: () -> Long = System::nanoTime,
) {
    private val startedAt = nanoTime()
    private val bodyStartedAt = AtomicLong(NOT_YET)
    private val lastProgressAt = AtomicLong(startedAt)
    private val written = AtomicLong(0)
    private val bodySentAt = AtomicLong(NOT_YET)
    private val lastTickAt = AtomicLong(startedAt)

    // Process pauses since the last progress or body completion (see noteTick).
    private val pausedCredit = AtomicLong(0)

    public val bytesWritten: Long get() = written.get()

    public val bodySent: Boolean get() = bodySentAt.get() != NOT_YET

    public fun elapsedMs(): Long = (nanoTime() - startedAt) / NANOS_PER_MS

    // The engine may write a body more than once (a redirect); each write starts over.
    internal fun bodyStarted() {
        val now = nanoTime()
        written.set(0)
        bodySentAt.set(NOT_YET)
        lastProgressAt.set(now)
        bodyStartedAt.set(now)
        pausedCredit.set(0)
    }

    internal fun wrote(bytes: Int) {
        written.addAndGet(bytes.toLong())
        lastProgressAt.set(nanoTime())
        pausedCredit.set(0)
    }

    internal fun bodyComplete() {
        bodySentAt.set(nanoTime())
        pausedCredit.set(0)
    }

    /** Average body rate in bytes per second, first to last byte written; 0 before the body started. */
    public fun averageBytesPerSecond(): Long {
        val start = bodyStartedAt.get()
        if (start == NOT_YET) return 0
        val nanos = lastProgressAt.get() - start
        if (nanos <= 0) return 0
        return (written.get().toDouble() * 1_000_000_000.0 / nanos).toLong()
    }

    public fun describe(): String =
        "${formatBytes(bytesWritten)} of ${formatBytes(totalBytes)} bytes sent in ${formatSeconds(elapsedMs())} " +
            "(average ${formatRate(averageBytesPerSecond())})"

    /**
     * Call every tick before [check]. A tick later than [PAUSE_TICKS] intervals (GC, suspended VM) is credited back, or a
     * paused process would look like a stalled upload.
     */
    internal fun noteTick(tickMs: Long) {
        val now = nanoTime()
        val gap = now - lastTickAt.getAndSet(now)
        val tickNanos = tickMs * NANOS_PER_MS
        if (gap <= tickNanos * PAUSE_TICKS) return
        pausedCredit.addAndGet(gap - tickNanos)
    }

    internal fun check(
        idleWindowMs: Long,
        responseWaitMs: Long,
        what: String,
    ): UploadWatchdogException? {
        val now = nanoTime()
        val sent = bodySentAt.get()
        val paused = pausedCredit.get()
        if (sent != NOT_YET) {
            val waitedMs = (now - sent - paused).coerceAtLeast(0) / NANOS_PER_MS
            if (waitedMs < responseWaitMs) return null
            return UploadWatchdogException(
                UploadWatchdogException.Reason.NO_RESPONSE,
                "$what: the server did not answer within ${formatSeconds(responseWaitMs)} after the body was sent; " +
                    describe(),
            )
        }
        val idleMs = (now - lastProgressAt.get() - paused).coerceAtLeast(0) / NANOS_PER_MS
        if (idleMs < idleWindowMs) return null
        return UploadWatchdogException(
            UploadWatchdogException.Reason.STALLED,
            "$what stalled: no upload progress for ${formatSeconds(idleMs)}; cut after ${describe()}",
        )
    }

    public companion object {
        private const val NOT_YET = Long.MIN_VALUE
        private const val NANOS_PER_MS = 1_000_000L

        private const val PAUSE_TICKS = 5

        public fun formatBytes(bytes: Long): String = String.format(Locale.ROOT, "%,d", bytes)

        public fun formatSeconds(ms: Long): String =
            if (ms < 10_000) String.format(Locale.ROOT, "%.1f s", ms / 1000.0) else "${ms / 1000} s"

        public fun formatRate(bytesPerSecond: Long): String =
            when {
                bytesPerSecond >= 1_000_000 -> String.format(Locale.ROOT, "%.2f MB/s", bytesPerSecond / 1_000_000.0)
                bytesPerSecond >= 1_000 -> String.format(Locale.ROOT, "%.0f KB/s", bytesPerSecond / 1_000.0)
                else -> "$bytesPerSecond B/s"
            }
    }
}

/** An [IOException], so retry ladders for a broken connection retry it. */
public class UploadWatchdogException(
    public val reason: Reason,
    message: String,
) : IOException(message) {
    public enum class Reason {
        /** No body byte was written for the idle window. */
        STALLED,

        /** The whole body was written and the server did not answer within the response wait. */
        NO_RESPONSE,
    }
}

/** The limits of [withUploadWatchdog]; a parameter so tests can run on a scale of milliseconds. */
public data class UploadWatchdogLimits(
    val idleWindowMs: Long = UploadTimeoutPolicy.UPLOAD_IDLE_WINDOW_MS,
    val responseWaitFloorMs: Long = UploadTimeoutPolicy.RESPONSE_WAIT_FLOOR_MS,
    /** How often the watchdog looks; the precision of both limits. */
    val tickMs: Long = 1_000,
) {
    public companion object {
        public val DEFAULT: UploadWatchdogLimits = UploadWatchdogLimits()
    }
}

/**
 * Runs [block], whose body records into [progress], cutting it with [UploadWatchdogException] on either limit. [what]
 * names the upload in the text. A cancelled caller gets its CancellationException, never a verdict.
 */
public suspend fun <T> withUploadWatchdog(
    progress: UploadProgress,
    idleWindowMs: Long,
    responseWaitMs: Long,
    tickMs: Long = UploadWatchdogLimits.DEFAULT.tickMs,
    what: String = "Upload",
    block: suspend () -> T,
): T =
    coroutineScope {
        val verdict = AtomicReference<UploadWatchdogException?>(null)
        // Caught inside the child: a failing child would cancel this scope and replace the verdict with e.g. "Socket closed".
        val work = async { runCatching { block() } }
        // Dispatchers.Default keeps the ticks wall-clock even under a test dispatcher.
        val watchdog =
            launch(Dispatchers.Default) {
                while (true) {
                    delay(tickMs)
                    progress.noteTick(tickMs)
                    val cut = progress.check(idleWindowMs, responseWaitMs, what) ?: continue
                    verdict.set(cut)
                    work.cancel(CancellationException(cut.message, cut))
                    return@launch
                }
            }
        try {
            work.await().getOrThrow()
        } catch (e: Throwable) {
            // The engine may turn our cancellation into an exception of its own; the verdict is what happened.
            val cut = verdict.get()
            if (cut != null) {
                if (e !is CancellationException) cut.addSuppressed(e)
                throw cut
            }
            throw e
        } finally {
            watchdog.cancel()
        }
    }

/** A request body of [data] that records its progress into [progress] (see [withUploadWatchdog]). */
public fun progressTrackingBody(
    data: ByteArray,
    progress: UploadProgress,
    contentType: ContentType = ContentType.Application.OctetStream,
): OutgoingContent = ProgressTrackingContent(data.size.toLong(), contentType, progress) { ByteArrayInputStream(data) }

/** The engine runs [open] late, when it writes the body, so a caller whose file can be locked retries the open itself. */
public fun progressTrackingFileBody(
    localPath: Path,
    fileSize: Long,
    progress: UploadProgress,
    contentType: ContentType = ContentType.Application.OctetStream,
    open: () -> InputStream = { Files.newInputStream(localPath) },
): OutgoingContent = ProgressTrackingContent(fileSize, contentType, progress, open)

/** The range is bounded at the stream, since the content writes until EOF. */
public fun progressTrackingFileRangeBody(
    localPath: Path,
    offset: Long,
    size: Long,
    progress: UploadProgress,
    contentType: ContentType = ContentType.Application.OctetStream,
): OutgoingContent =
    ProgressTrackingContent(size, contentType, progress) {
        val input = Files.newInputStream(localPath)
        var skipped = 0L
        try {
            while (skipped < offset) {
                val n = input.skip(offset - skipped)
                if (n <= 0) break
                skipped += n
            }
            if (skipped < offset) throw java.io.EOFException("cannot reach offset $offset in $localPath (reached $skipped)")
        } catch (e: java.io.IOException) {
            input.close()
            throw e
        }
        object : java.io.FilterInputStream(input) {
            var remaining = size

            override fun read(): Int {
                if (remaining <= 0) return -1
                val n = super.read()
                if (n >= 0) remaining--
                return n
            }

            override fun read(
                b: ByteArray,
                off: Int,
                len: Int,
            ): Int {
                if (remaining <= 0) return -1
                val n = super.read(b, off, minOf(len.toLong(), remaining).toInt())
                if (n > 0) remaining -= n
                return n
            }

            override fun skip(n: Long): Long {
                val s = super.skip(minOf(n, remaining))
                remaining -= s
                return s
            }

            override fun available(): Int = minOf(super.available().toLong(), remaining).toInt()
        }
    }

/** [progressTrackingFileBody] for an [org.krost.unidrive.UploadSource]; every write opens it afresh, so a retry re-reads. */
public fun progressTrackingSourceBody(
    source: org.krost.unidrive.UploadSource,
    progress: UploadProgress,
    contentType: ContentType = ContentType.Application.OctetStream,
    open: () -> InputStream = { source.open(0) },
): OutgoingContent = ProgressTrackingContent(source.length, contentType, progress, open)

public fun progressTrackingSourceRangeBody(
    source: org.krost.unidrive.UploadSource,
    offset: Long,
    size: Long,
    progress: UploadProgress,
    contentType: ContentType = ContentType.Application.OctetStream,
): OutgoingContent = ProgressTrackingContent(size, contentType, progress) { boundedStream(source.open(offset), size) }

/** [input] limited to its first [size] bytes. */
public fun boundedStream(
    input: InputStream,
    size: Long,
): InputStream =
    object : java.io.FilterInputStream(input) {
        var remaining = size

        override fun read(): Int {
            if (remaining <= 0) return -1
            val n = super.read()
            if (n >= 0) remaining--
            return n
        }

        override fun read(
            b: ByteArray,
            off: Int,
            len: Int,
        ): Int {
            if (remaining <= 0) return -1
            val n = super.read(b, off, minOf(len.toLong(), remaining).toInt())
            if (n > 0) remaining -= n
            return n
        }

        override fun skip(n: Long): Long {
            val s = super.skip(minOf(n, remaining))
            remaining -= s
            return s
        }

        override fun available(): Int = minOf(super.available().toLong(), remaining).toInt()
    }

// writeFully suspends while the transport's buffers are full, so the record stops when the network does, in steps of up
// to the channel's 1 MiB buffer. Contract as [streamingFileBody]: exactly contentLength bytes go out; any failure aborts
// the channel with that cause.
internal class ProgressTrackingContent(
    override val contentLength: Long,
    override val contentType: ContentType,
    private val progress: UploadProgress,
    private val open: () -> InputStream,
) : OutgoingContent.WriteChannelContent() {
    @Suppress("TooGenericExceptionCaught") // whatever fails, the request is aborted with that cause and it is rethrown
    override suspend fun writeTo(channel: ByteWriteChannel) {
        progress.bodyStarted()
        try {
            withContext(Dispatchers.IO) {
                open().use { input ->
                    val buf = ByteArray(CHUNK_BYTES)
                    var sent = 0L
                    // Exactly the declared length: the file may change meanwhile, and a mismatch would hang the server or exceed
                    // Content-Length.
                    while (sent < contentLength) {
                        val n = input.read(buf, 0, minOf(buf.size.toLong(), contentLength - sent).toInt())
                        if (n < 0) throw IOException("file changed during upload: read $sent of $contentLength bytes")
                        channel.writeFully(buf, 0, n)
                        progress.wrote(n)
                        sent += n
                    }
                    if (input.read() != -1) throw IOException("file changed during upload: more than the declared $contentLength bytes")
                }
            }
            channel.flushAndClose()
            progress.bodyComplete()
        } catch (e: Throwable) {
            // Abort, not close: a normal close would present a short body as finished. A failing cancel must not shadow the cause.
            runCatching { channel.cancel(e) }
            throw e
        }
    }

    private companion object {
        const val CHUNK_BYTES = 64 * 1024
    }
}
