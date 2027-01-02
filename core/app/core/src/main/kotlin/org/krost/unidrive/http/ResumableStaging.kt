package org.krost.unidrive.http

import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.readAvailable
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.io.withLocalIoRetry
import java.io.OutputStream
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.channels.OverlappingFileLockException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.util.Properties

/** Identity of a partial download; only matching triples resume so versions are never spliced. */
data class ResumeIdentity(
    val remoteId: String,
    val version: String,
    val size: Long,
)

enum class RangeAnswer {
    BODY_FROM_OFFSET,
    BODY_FROM_ZERO,
    REFETCH,
}

/**
 * Partial download with a durable sidecar recording [ResumeIdentity] and synced bytes.
 * Locks one byte past any real file ([LOCK_POSITION]) because Windows file locks are mandatory and would block readers.
 */
@Suppress("TooManyFunctions")
class ResumableStaging private constructor(
    private val identity: ResumeIdentity,
    val partialPath: Path,
    private val sidecarPath: Path,
    private val channel: FileChannel,
    private val lock: FileLock,
    val persistent: Boolean,
    offset: Long,
) : AutoCloseable {
    /** Bytes accepted so far, buffered ones included. */
    var offset: Long = offset
        private set

    // End of what the file holds; the rest of [offset] is in [pending]. One pwrite per arriving chunk (a few KiB; about
    // 77,000 for 600 MB) was two thirds of the JVM's CPU in a cold read.
    private var flushedTo = offset
    private var pending: ByteBuffer? = null

    // When the oldest pending byte arrived: the stall watchdog measures the file, so bytes may not wait long.
    private var pendingSince = 0L
    private var checkpointed = offset

    // Apart from [checkpointed]: a failed record moves it on, so the next try waits another [CHECKPOINT_BYTES].
    private var nextCheckpointAt = offset + CHECKPOINT_BYTES
    private var closed = false

    /** Test seam. */
    internal var clockNanos: () -> Long = System::nanoTime

    /** Test seam. */
    internal var forceData: (FileChannel) -> Unit = { it.force(false) }

    /** Test seam. */
    internal var writeAt: (FileChannel, ByteBuffer, Long) -> Int = { c, b, at -> c.write(b, at) }

    /** Feeds the kept prefix to [sink], so the whole-file hash covers prefix and rest. */
    fun replayPrefix(sink: (ByteArray, Int) -> Unit) {
        flush()
        val buf = ByteArray(REPLAY_BUFFER_BYTES)
        val bytes = ByteBuffer.wrap(buf)
        var position = 0L
        while (position < offset) {
            bytes.clear()
            bytes.limit(minOf(buf.size.toLong(), offset - position).toInt())
            val n = channel.read(bytes, position)
            if (n <= 0) throw java.io.IOException("The kept partial ${partialPath.fileName} ended at $position of $offset bytes")
            sink(buf, n)
            position += n
        }
    }

    /** What the answer to `bytes=[offset]-` (or the whole object) means for the prefix. */
    fun answerFor(
        status: Int,
        contentRange: String?,
    ): RangeAnswer {
        if (offset == 0L) return if (status == 200) RangeAnswer.BODY_FROM_ZERO else rangeMatches(status, contentRange)
        return when (status) {
            200 -> {
                reset()
                RangeAnswer.BODY_FROM_ZERO
            }
            else -> rangeMatches(status, contentRange)
        }
    }

    private fun rangeMatches(
        status: Int,
        contentRange: String?,
    ): RangeAnswer {
        val m = contentRange?.let { CONTENT_RANGE.matchEntire(it.trim()) }
        val start = m?.groupValues?.get(1)?.toLongOrNull()
        val end = m?.groupValues?.get(2)?.toLongOrNull()
        val total = m?.groupValues?.get(3)?.toLongOrNull()
        val last = if (identity.size > 0L) identity.size - 1 else null
        val ok =
            status == 206 && start == offset && end != null && end >= start &&
                (total == null || total == identity.size || identity.size <= 0L) &&
                (total == null || end == total - 1) && (last == null || end == last)
        if (ok) return if (offset == 0L) RangeAnswer.BODY_FROM_ZERO else RangeAnswer.BODY_FROM_OFFSET
        reset()
        return RangeAnswer.REFETCH
    }

    fun reset() {
        val held = flushedTo > 0L
        pending?.clear()
        channel.truncate(0)
        offset = 0
        flushedTo = 0
        checkpointed = 0
        nextCheckpointAt = CHECKPOINT_BYTES
        Files.deleteIfExists(sidecarPath)
        if (held) StagingDrops.dropped(destinationOf(partialPath))
    }

    fun write(
        buf: ByteArray,
        from: Int,
        length: Int,
    ) {
        val staged = pending ?: ByteBuffer.allocate(stagedBufferBytes(identity.size.takeIf { it > 0L }?.minus(offset))).also { pending = it }
        val now = clockNanos()
        offset += length
        var at = from
        var left = length
        while (left > 0) {
            if (staged.position() == 0 && left >= staged.capacity()) {
                writeOut(ByteBuffer.wrap(buf, at, left))
                break
            }
            if (staged.position() == 0) pendingSince = now
            val n = minOf(left, staged.remaining())
            staged.put(buf, at, n)
            at += n
            left -= n
            if (!staged.hasRemaining()) flush()
        }
        // Flush aged bytes so the stall watchdog sees the file grow.
        if (staged.position() > 0 && now - pendingSince >= PENDING_MAX_AGE_NANOS) flush()
        if (flushedTo >= nextCheckpointAt) {
            flush()
            nextCheckpointAt = flushedTo + CHECKPOINT_BYTES
            // Skip checkpointing at EOF; a failed record must not abort a live transfer.
            if (identity.size <= 0L || flushedTo < identity.size) runCatching { record() }
        }
    }

    @Suppress("TooGenericExceptionCaught")
    private fun writeOut(bytes: ByteBuffer) {
        try {
            while (bytes.hasRemaining()) flushedTo += writeAt(channel, bytes, flushedTo)
        } catch (e: Throwable) {
            offset = flushedTo
            throw e
        }
    }

    /** Flushes buffered bytes to the file without fsync. */
    fun flush() {
        val staged = pending ?: return
        if (staged.position() == 0) return
        staged.flip()
        try {
            writeOut(staged)
        } finally {
            staged.clear()
        }
    }

    fun asOutputStream(): OutputStream {
        val staging = this
        return object : OutputStream() {
            override fun write(b: Int) = staging.write(byteArrayOf(b.toByte()), 0, 1)

            override fun write(
                b: ByteArray,
                off: Int,
                len: Int,
            ) = staging.write(b, off, len)
        }
    }

    /** Checkpoints truncated bodies before rethrowing; complete bodies are synced by [commit]. */
    suspend fun append(
        source: ByteReadChannel,
        onChunk: ((ByteArray, Int) -> Unit)? = null,
    ) = withContext(Dispatchers.IO) {
        val buf = ByteArray(APPEND_BUFFER_BYTES)
        var ended = false
        try {
            while (true) {
                val n = source.readAvailable(buf)
                if (n <= 0) break
                write(buf, 0, n)
                onChunk?.invoke(buf, n)
            }
            flush()
            ended = source.closedCause == null
        } finally {
            if (!ended) runCatching { checkpoint() }
        }
        source.closedCause?.let { throw it }
    }

    fun checkpoint() {
        flush()
        record()
    }

    private fun record() {
        if (offset == checkpointed && Files.exists(sidecarPath)) return
        forceData(channel)
        writeSidecar(sidecarPath, identity, offset)
        checkpointed = offset
    }

    fun release() {
        if (closed) return
        runCatching { checkpoint() }
        closeChannel()
    }

    override fun close() = release()

    fun discard() {
        if (!closed) closeChannel()
        val gone = runCatching { Files.deleteIfExists(partialPath) }.getOrDefault(false)
        runCatching { Files.deleteIfExists(sidecarPath) }
        if (gone && flushedTo > 0L) StagingDrops.dropped(destinationOf(partialPath))
    }

    /** Syncs to disk, removes sidecar and lock, and returns the partial path. */
    fun finish(): Path {
        flush()
        forceData(channel)
        Files.deleteIfExists(sidecarPath)
        closeChannel()
        return partialPath
    }

    /** [finish] followed by an atomic move over [destination], deleting the staged file on failure. */
    @Suppress("TooGenericExceptionCaught")
    suspend fun commit(destination: Path) {
        val staged = finish()
        try {
            withLocalIoRetry {
                Files.move(staged, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
            }
        } catch (e: Throwable) {
            runCatching { Files.deleteIfExists(staged) }.exceptionOrNull()?.let(e::addSuppressed)
            throw e
        }
    }

    private fun closeChannel() {
        closed = true
        runCatching { lock.release() }
        runCatching { channel.close() }
    }

    companion object {
        // 2^62, past any file, so the data stays readable.
        private const val LOCK_POSITION = 1L shl 62

        const val PARTIAL_SUFFIX = ".part${FrozenNames.STAGING_SUFFIX}"
        const val SIDECAR_SUFFIX = ".resume${FrozenNames.STAGING_SUFFIX}"
        private const val SIDECAR_NEW_SUFFIX = ".resume-new${FrozenNames.STAGING_SUFFIX}"

        const val MAX_AGE_MS = 24L * 60 * 60 * 1000
        // One data force per record; 4 MiB steps meant about 50 per 200 MB. A dying process loses at most this much prefix.
        private const val CHECKPOINT_BYTES = 64L * 1024 * 1024
        private const val APPEND_BUFFER_BYTES = 64 * 1024
        private const val REPLAY_BUFFER_BYTES = 64 * 1024
        private const val NAME_MAX_BYTES = 255
        private val CONTENT_RANGE = Regex("""bytes (\d+)-(\d+)/(\d+|\*)""")

        private val ONE_ATTEMPT_NAME =
            Regex(
                """(?:\.hydrating-|""" + Regex.escape(FrozenNames.DOWNLOAD_STAGING_INFIX) +
                    """)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$""",
            )

        private fun destinationOf(partial: Path): Path = partial.resolveSibling(partial.fileName.toString().removeSuffix(PARTIAL_SUFFIX))

        private fun namesFor(destination: Path): Pair<Path, Path>? {
            val name = destination.fileName?.toString() ?: return null
            val longest = (name + SIDECAR_NEW_SUFFIX).toByteArray(Charsets.UTF_8).size
            if (longest > NAME_MAX_BYTES) return null
            return destination.resolveSibling(name + PARTIAL_SUFFIX) to destination.resolveSibling(name + SIDECAR_SUFFIX)
        }

        fun isPersistent(destination: Path): Boolean = !ONE_ATTEMPT_NAME.containsMatchIn(destination.fileName?.toString().orEmpty())

        /** The offset to ask for, 0 without a kept partial. Reads the record only; takes no lock. */
        fun keptOffset(
            destination: Path,
            identity: ResumeIdentity,
        ): Long {
            val (partial, sidecar) = namesFor(destination) ?: return 0L
            return usablePrefix(partial, sidecar, identity)
        }

        private fun usablePrefix(
            partial: Path,
            sidecar: Path,
            identity: ResumeIdentity,
        ): Long {
            if (identity.size <= 0L) return 0L
            val recorded = runCatching { readSidecar(sidecar) }.getOrNull() ?: return 0L
            val fresh = runCatching { System.currentTimeMillis() - Files.getLastModifiedTime(sidecar).toMillis() <= MAX_AGE_MS }.getOrDefault(false)
            if (!fresh || recorded.first != identity) return 0L
            val have = runCatching { Files.size(partial) }.getOrDefault(0L)
            val usable = minOf(recorded.second, have)
            return if (usable in 1 until identity.size) usable else 0L
        }

        /**
         * Null when the name leaves no room for the partial names, another download holds it, or the prefix is not
         * [expectedOffset] (the record changed since the request; the prefix is dropped).
         */
        @Suppress("TooGenericExceptionCaught") // whatever fails (an Error too), the lock and the channel are released and the failure is rethrown
        fun open(
            destination: Path,
            identity: ResumeIdentity,
            expectedOffset: Long? = null,
        ): ResumableStaging? {
            val (partial, sidecar) = namesFor(destination) ?: return null
            if (!partial.parent.toFile().isDirectory) Files.createDirectories(partial.parent)
            val channel = FileChannel.open(partial, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)
            val lock =
                try {
                    channel.tryLock(LOCK_POSITION, 1L, false)
                } catch (_: OverlappingFileLockException) {
                    null
                }
            if (lock == null) {
                channel.close()
                return null
            }
            try {
                val prefix = usablePrefix(partial, sidecar, identity)
                val held = channel.size()
                if (expectedOffset != null && prefix != expectedOffset) {
                    channel.truncate(0)
                    Files.deleteIfExists(sidecar)
                    lock.release()
                    channel.close()
                    if (held > 0L) StagingDrops.dropped(destination)
                    return null
                }
                channel.truncate(prefix)
                if (prefix == 0L) Files.deleteIfExists(sidecar)
                if (held > prefix) StagingDrops.dropped(destination)
                return ResumableStaging(identity, partial, sidecar, channel, lock, isPersistent(destination), prefix)
            } catch (e: Throwable) {
                runCatching { lock.release() }
                runCatching { channel.close() }
                throw e
            }
        }

        fun discardFor(destination: Path) {
            val (partial, sidecar) = namesFor(destination) ?: return
            val channel =
                try {
                    FileChannel.open(partial, StandardOpenOption.WRITE)
                } catch (_: NoSuchFileException) {
                    runCatching { Files.deleteIfExists(sidecar) }
                    return
                }
            channel.use {
                val lock =
                    try {
                        it.tryLock(LOCK_POSITION, 1L, false)
                    } catch (_: OverlappingFileLockException) {
                        null
                    } ?: return
                val held = runCatching { it.size() }.getOrDefault(0L)
                val gone = runCatching { Files.deleteIfExists(partial) }.getOrDefault(false)
                runCatching { Files.deleteIfExists(sidecar) }
                runCatching { lock.release() }
                if (gone && held > 0L) StagingDrops.dropped(destination)
            }
        }

        /** Deletes the partial on [PermanentDownloadFailureException] or non-persistent destinations; keeps it otherwise. */
        @Suppress("TooGenericExceptionCaught")
        suspend fun <T> cleanupOnFailure(
            destination: Path,
            block: suspend () -> T,
        ): T =
            try {
                block()
            } catch (e: PermanentDownloadFailureException) {
                discardFor(destination)
                throw e
            } catch (e: Throwable) {
                if (!isPersistent(destination)) discardFor(destination)
                throw e
            }

        fun recordedIdentity(sidecar: Path): ResumeIdentity? = runCatching { readSidecar(sidecar)?.first }.getOrNull()

        private fun readSidecar(sidecar: Path): Pair<ResumeIdentity, Long>? {
            if (!sidecar.toFile().isFile) return null
            val props = Properties()
            Files.newBufferedReader(sidecar, Charsets.UTF_8).use { props.load(it) }
            if (props.getProperty("format") != "1") return null
            val id =
                ResumeIdentity(
                    props.getProperty("remoteId") ?: return null,
                    props.getProperty("version") ?: return null,
                    props.getProperty("size")?.toLongOrNull() ?: return null,
                )
            return id to (props.getProperty("bytes")?.toLongOrNull() ?: return null)
        }

        private fun writeSidecar(
            sidecar: Path,
            identity: ResumeIdentity,
            bytes: Long,
        ) {
            val props = Properties()
            props.setProperty("format", "1")
            props.setProperty("remoteId", identity.remoteId)
            props.setProperty("version", identity.version)
            props.setProperty("size", identity.size.toString())
            props.setProperty("bytes", bytes.toString())
            val tmp = sidecar.resolveSibling(sidecar.fileName.toString().removeSuffix(SIDECAR_SUFFIX) + SIDECAR_NEW_SUFFIX)
            Files.newBufferedWriter(tmp, Charsets.UTF_8).use { props.store(it, null) }
            Files.move(tmp, sidecar, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        }
    }
}
