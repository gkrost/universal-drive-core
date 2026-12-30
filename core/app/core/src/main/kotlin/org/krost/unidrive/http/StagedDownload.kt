package org.krost.unidrive.http

import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.readAvailable
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.io.Os
import org.krost.unidrive.io.ensureDirectory
import org.krost.unidrive.io.stagingSiblingName
import org.krost.unidrive.io.withLocalIoRetry
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.BasicFileAttributes
import java.security.MessageDigest
import java.util.HexFormat

private const val STAGED_BUFFER_MIN_BYTES = 8L * 1024
private const val STAGED_BUFFER_MAX_BYTES = 256L * 1024

// One write per 256 KiB, not one per arriving chunk of a few KiB. Not 512 KiB: G1 gives an array of half a region a region of its own (#1718).
internal fun stagedBufferBytes(expected: Long?): Int =
    (expected?.takeIf { it > 0L } ?: STAGED_BUFFER_MAX_BYTES).coerceIn(STAGED_BUFFER_MIN_BYTES, STAGED_BUFFER_MAX_BYTES).toInt()

// The stall watchdog sees progress in the file (60 s at least), and 4 KiB/s fills 256 KiB in 64 s: flush after this age.
internal const val PENDING_MAX_AGE_NANOS = 1_000_000_000L
private const val STAGING_SUFFIX = FrozenNames.STAGING_SUFFIX

/**
 * Streams a download into a staging file next to [destination] and moves it over atomically, so a failure leaves the
 * previous [destination] and no staging file.
 * [declaredBytes] is the promised Content-Length (null or negative: no check). A body that ENDS cleanly at another
 * length is refused before the move with [RemoteIncompleteDownloadException], which quarantines the row
 * (`remote_incomplete`, never `not_found`). A body cut off by a failure (`closedCause`) propagates that failure, so the
 * transfer is retried instead. The message names [what]. Returns the bytes written.
 */
suspend fun writeStagedDownload(
    channel: ByteReadChannel,
    destination: Path,
    declaredBytes: Long?,
    what: String,
): Long = writeStagedDownload(channel, destination, declaredBytes, what, StagedDownloadSteps())

/**
 * [sha256] is lower-case hex, null unless hashed. [stagedSize] and [stagedMtimeMillis] are the finished file's stats, so
 * a reader can tell it holds the hashed file.
 */
class StagedDownloadResult(
    val bytes: Long,
    val sha256: String?,
    val stagedSize: Long,
    val stagedMtimeMillis: Long,
)

/**
 * [writeStagedDownload] that also hashes the body as written, for a provider without a plaintext content hash (a
 * multipart S3 object), saving a second read.
 */
suspend fun writeStagedDownloadHashing(
    channel: ByteReadChannel,
    destination: Path,
    declaredBytes: Long?,
    what: String,
): StagedDownloadResult =
    stageDownload(channel, destination, declaredBytes, what, StagedDownloadSteps(), MessageDigest.getInstance("SHA-256"))

/**
 * The disk steps, replaceable so a test can hold the destination locked (Java's own opens cannot on Windows). The data
 * is forced to disk before the move, so a power loss cannot leave a zero-filled body under the new name. The move is
 * retried while another process holds the destination.
 */
internal class StagedDownloadSteps(
    val force: (FileChannel) -> Unit = { it.force(false) },
    val move: (Path, Path) -> Unit = { from, to ->
        Files.move(from, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
    },
    val windows: Boolean = Os.isWindows(),
    val delayMs: suspend (Long) -> Unit = { kotlinx.coroutines.delay(it) },
    val nanoTime: () -> Long = System::nanoTime,
    val io: kotlin.coroutines.CoroutineContext = Dispatchers.IO,
    val attributes: (Path) -> BasicFileAttributes = { Files.readAttributes(it, BasicFileAttributes::class.java) },
)

internal suspend fun writeStagedDownload(
    channel: ByteReadChannel,
    destination: Path,
    declaredBytes: Long?,
    what: String,
    steps: StagedDownloadSteps,
): Long = stageDownload(channel, destination, declaredBytes, what, steps, null).bytes

@Suppress("TooGenericExceptionCaught") // whatever fails (an Error too), the staging file goes and the failure is rethrown unchanged
internal suspend fun stageDownload(
    channel: ByteReadChannel,
    destination: Path,
    declaredBytes: Long?,
    what: String,
    steps: StagedDownloadSteps,
    digest: MessageDigest?,
): StagedDownloadResult =
    withContext(steps.io) {
        // Only when missing: createDirectories on an existing folder throws and catches inside the JDK.
        ensureDirectory(destination.parent)
        // A name near the 255-byte limit cannot take the suffix, so it is staged short. The random part keeps overlapping
        // downloads of one destination apart; the suffix stays last so sweepers matching *.unidrive-tmp find leftovers.
        val staging =
            destination.parent.resolve(
                stagingSiblingName(destination.fileName.toString(), ".${java.util.UUID.randomUUID()}$STAGING_SUFFIX"),
            )
        try {
            val written =
                FileChannel.open(staging, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING).use { out ->
                    val buf = ByteArray(stagedBufferBytes(declaredBytes))
                    var n = 0L
                    var filled = 0
                    var pendingSince = 0L
                    fun drain() {
                        digest?.update(buf, 0, filled)
                        val bytes = ByteBuffer.wrap(buf, 0, filled)
                        while (bytes.hasRemaining()) out.write(bytes)
                        n += filled
                        filled = 0
                    }
                    while (true) {
                        val r = channel.readAvailable(buf, filled, buf.size - filled)
                        if (r <= 0) break
                        val now = steps.nanoTime()
                        if (filled == 0) pendingSince = now
                        filled += r
                        if (filled == buf.size || now - pendingSince >= PENDING_MAX_AGE_NANOS) drain()
                    }
                    if (filled > 0) drain()
                    // Only a complete body is worth the flush.
                    steps.force(out)
                    n
                }
            // readAvailable answers -1 for a failed channel as for a clean end; the failure is only in closedCause.
            channel.closedCause?.let { throw it }
            if (declaredBytes != null && declaredBytes >= 0L && written != declaredBytes) {
                throw RemoteIncompleteDownloadException(
                    "Truncated $what: got $written of $declaredBytes bytes",
                    storedBytes = written,
                    declaredBytes = declaredBytes,
                )
            }
            // Read only for a hashing download, before the move (which keeps them).
            val stats = digest?.let { steps.attributes(staging) }
            withLocalIoRetry(delayMs = steps.delayMs, windows = steps.windows) { steps.move(staging, destination) }
            StagedDownloadResult(written, digest?.let { HexFormat.of().formatHex(it.digest()) }, stats?.size() ?: 0L, stats?.lastModifiedTime()?.toMillis() ?: 0L)
        } catch (e: Throwable) {
            val held = runCatching { Files.size(staging) > 0L }.getOrDefault(false)
            // A failing cleanup must not replace the failure that matters.
            runCatching { Files.deleteIfExists(staging) }.exceptionOrNull()?.let(e::addSuppressed)
            // A streamed read may hold this attempt's bytes; the retry writes another file.
            if (held) StagingDrops.dropped(destination)
            throw e
        }
    }
