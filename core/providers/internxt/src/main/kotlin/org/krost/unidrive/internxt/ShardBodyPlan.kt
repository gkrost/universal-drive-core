package org.krost.unidrive.internxt

import io.ktor.client.call.body
import io.ktor.client.statement.HttpResponse
import io.ktor.http.HttpHeaders
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.readAvailable
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.http.RangeAnswer
import org.krost.unidrive.http.ResumableStaging
import org.krost.unidrive.http.ResumeIdentity
import org.krost.unidrive.http.StagingDrops
import org.krost.unidrive.io.withLocalIoRetry
import java.io.IOException
import java.io.OutputStream
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.security.MessageDigest
import java.util.HexFormat
import javax.crypto.Cipher

/**
 * What one shard download needs. [cipher] is the AES-CTR cipher at the start of the object. With [resume] the plaintext
 * written so far is kept when the transfer breaks and a retry asks for the rest from [requestedFrom] (0 for none);
 * AES-CTR keeps the length, so a plaintext offset is the ciphertext offset.
 */
internal class ShardBodyPlan(
    val destination: Path,
    val cipher: Cipher,
    val expectedSize: Long?,
    val expectedShardHash: ShardHashExpectation.Checkable?,
    val targetMtimeMillis: Long?,
    val onProgress: ((Long) -> Unit)?,
    val resume: ResumeIdentity?,
    val requestedFrom: Long,
)

/**
 * Refuses a cut-off body. Ktor's readAvailable answers -1 for a channel closed with a failure as for a clean end; the
 * failure is only in closedCause. A clean close before Content-Length leaves none, so the shortfall counts the same.
 * Both are retryable IOExceptions, never taken for a shorter stored object (quarantined) nor published truncated.
 */
internal fun requireBodyEnded(
    channel: ByteReadChannel,
    announcedLength: Long?,
    contentEncoding: String?,
    ciphertextBytes: Long,
    destination: Path,
) {
    channel.closedCause?.let { throw it }
    if (announcedLength != null && contentEncoding == null && ciphertextBytes != announcedLength) {
        throw IOException(
            "Connection to the storage host ended after $ciphertextBytes of $announcedLength bytes for ${destination.fileName}",
        )
    }
}

// Digests and byte counts of one download, from the kept prefix on.
private class ShardRun(val cipher: Cipher) {
    val ciphertextDigest: MessageDigest = MessageDigest.getInstance("SHA-256")
    val plaintextDigest: MessageDigest = MessageDigest.getInstance("SHA-256")
    var ciphertextBytes = 0L
    var written = 0L

        // The kept prefix is plaintext: running it through the cipher (CTR is its own inverse) gives the ciphertext for the
        // shard hash and leaves the cipher at the prefix's end, a partial block included.
    fun replay(prefix: ResumableStaging) {
        prefix.replayPrefix { buf, n ->
            plaintextDigest.update(buf, 0, n)
            ciphertextDigest.update(cipher.update(buf, 0, n))
            ciphertextBytes += n
            written += n
        }
    }
}

/**
 * Turns [response] into [ShardBodyPlan.destination]. Null: the Range answer cannot be used (another range, or no
 * partial); the prefix is dropped and the caller asks again without Range. Size, hash and completeness are checked over
 * the whole object, so a prefix of other bytes fails the hash and is dropped.
 */
internal suspend fun receiveShardBody(
    response: HttpResponse,
    plan: ShardBodyPlan,
): InternxtDownloadedContent? {
    val partial = plan.resume?.let { ResumableStaging.open(plan.destination, it, expectedOffset = plan.requestedFrom) }
    if (partial == null && plan.requestedFrom > 0L) return null
    try {
        if (partial != null && partial.answerFor(response.status.value, response.headers[HttpHeaders.ContentRange]) == RangeAnswer.REFETCH) return null
        val announcedLength = response.headers[HttpHeaders.ContentLength]?.toLongOrNull()
        refuseWrongAnnouncedLength(plan, announcedLength, partial?.offset ?: 0L)
        val channel: ByteReadChannel = response.body()
        return withContext(Dispatchers.IO) { stageShard(channel, response, announcedLength, plan, partial) }
    } finally {
        partial?.release()
    }
}

// Content-Length already tells a stored object shorter (a truncated multipart upload of another client) or longer than
// the drive's size: refused before reading a byte. No header or unknown size is left to the post-download guard. A
// ranged answer announces the rest only, so the prefix is added.
private fun refuseWrongAnnouncedLength(
    plan: ShardBodyPlan,
    announcedLength: Long?,
    start: Long,
) {
    val expectedSize = plan.expectedSize
    val total = (announcedLength ?: return) + start
    if (expectedSize == null || expectedSize <= 0 || total == expectedSize) return
    val comparison = if (total < expectedSize) "shorter" else "longer"
    throw RemoteIncompleteDownloadException(
        "Stored object for ${plan.destination.fileName} is $comparison than the size the drive reports: " +
            "$total of $expectedSize bytes",
        storedBytes = total,
        declaredBytes = expectedSize,
    )
}

// The staged file is the partial if there is one. A broken transfer keeps the partial; a refusal or a complete body
// drops it.
@Suppress("TooGenericExceptionCaught") // whatever fails (an Error too) the plain staging file goes, and the failure is rethrown unchanged
private suspend fun stageShard(
    channel: ByteReadChannel,
    response: HttpResponse,
    announcedLength: Long?,
    plan: ShardBodyPlan,
    partial: ResumableStaging?,
): InternxtDownloadedContent {
    val destination = plan.destination
    Files.createDirectories(destination.parent)
        // A name near the 255-byte limit cannot take the suffix: stage short.
    val tmpPath =
        partial?.partialPath
            ?: destination.parent.resolve(org.krost.unidrive.io.stagingSiblingName(destination.fileName.toString(), FrozenNames.STAGING_SUFFIX))
    var finished = false
    try {
        val start = partial?.offset ?: 0L
        val run = ShardRun(plan.cipher)
        val out: OutputStream = partial?.asOutputStream() ?: Files.newOutputStream(tmpPath, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)
        out.use { sink ->
            partial?.let { run.replay(it) }
            copyShardBody(channel, plan, run, sink)
            requireBodyEnded(channel, announcedLength, response.headers[HttpHeaders.ContentEncoding], run.ciphertextBytes - start, destination)
            checkWholeShard(plan, run, destination, partial, start)
            val finalBlock = plan.cipher.doFinal()
            if (finalBlock != null && finalBlock.isNotEmpty()) {
                sink.write(finalBlock)
                run.plaintextDigest.update(finalBlock)
                run.written += finalBlock.size
            }
        }
        partial?.finish()
        finished = true
        plan.targetMtimeMillis?.let {
            Files.setLastModifiedTime(tmpPath, java.nio.file.attribute.FileTime.fromMillis(it))
        }
        val stagedSize = Files.size(tmpPath)
        val stagedMtimeMillis = Files.getLastModifiedTime(tmpPath).toMillis()
        val plaintextSha256 = HexFormat.of().formatHex(run.plaintextDigest.digest())
        withLocalIoRetry {
            Files.move(tmpPath, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        }
        return InternxtDownloadedContent(run.written, plaintextSha256, stagedSize, stagedMtimeMillis, mtimeAppliedBeforePlacement = plan.targetMtimeMillis != null)
    } catch (e: PermanentDownloadFailureException) {
        dropStaged(partial, tmpPath, destination)
        throw e
    } catch (e: Exception) {
        if (partial == null || finished) dropStaged(partial, tmpPath, destination)
        throw e
    }
}

// A partial is discarded; the plain staging file is deleted.
private fun dropStaged(
    partial: ResumableStaging?,
    tmpPath: Path,
    destination: Path,
) {
    partial?.discard()
    val held = partial == null && runCatching { Files.size(tmpPath) > 0L }.getOrDefault(false)
    try {
        Files.deleteIfExists(tmpPath)
    } finally {
        if (held) StagingDrops.dropped(destination) // a streamed read may hold bytes of this attempt
    }
}

private suspend fun copyShardBody(
    channel: ByteReadChannel,
    plan: ShardBodyPlan,
    run: ShardRun,
    out: OutputStream,
) {
    val buf = ByteArray(256 * 1024)
        // One output buffer for the body; the allocating update made an array per read (about 4,000 per GiB).
    val plain = ByteArray(plan.cipher.getOutputSize(buf.size))
    while (!channel.isClosedForRead) {
        val n = channel.readAvailable(buf)
        if (n <= 0) break
        run.ciphertextBytes += n
        plan.onProgress?.invoke(run.ciphertextBytes)
        run.ciphertextDigest.update(buf, 0, n)
        val m = plan.cipher.update(buf, 0, n, plain, 0)
        if (m > 0) {
            out.write(plain, 0, m)
            run.plaintextDigest.update(plain, 0, m)
            run.written += m
        }
    }
}

// A wrong length is refused while still staged, or the move would replace the previous local copy; before the hash, as
// the length is then the truthful reason. CTR is malleable, so the ciphertext is checked against the recorded hash
// (algorithm by its shape) before any plaintext is published.
// "SHA-256 mismatch".
@Suppress("ThrowsCount") // each refusal is its own typed failure
private fun checkWholeShard(
    plan: ShardBodyPlan,
    run: ShardRun,
    destination: Path,
    partial: ResumableStaging?,
    resumedFrom: Long,
) {
    val expectedSize = plan.expectedSize
    if (expectedSize != null && expectedSize > 0 && run.ciphertextBytes != expectedSize) {
        throw RemoteIncompleteDownloadException(
            "Incomplete download of ${destination.fileName}: got ${run.ciphertextBytes} of $expectedSize bytes",
            storedBytes = run.ciphertextBytes,
            declaredBytes = expectedSize,
        )
    }
    plan.expectedShardHash?.let { expected ->
        if (!expected.matches(run.ciphertextDigest.digest())) {
                        // A kept prefix that fails the hash is a damaged local file, not proof against the remote: drop it and retry
                        // from byte 0.
            if (partial != null && resumedFrom > 0L) {
                partial.discard()
                throw IOException("Internxt shard ${expected.algorithm} mismatch after resuming from byte ${resumedFrom}; the kept prefix is dropped, the retry starts from zero")
            }
            throw RemoteContentRefusedDownloadException(
                "Internxt shard ${expected.algorithm} mismatch for ${destination.fileName}; refusing unverified content",
                reason = "${expected.algorithm} mismatch",
            )
        }
    }
}
