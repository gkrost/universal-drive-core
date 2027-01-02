package org.krost.unidrive.onedrive

import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsChannel
import io.ktor.http.HttpHeaders
import io.ktor.http.contentLength
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.krost.unidrive.QuickXorHash
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.http.RangeAnswer
import org.krost.unidrive.http.ResumableStaging
import org.krost.unidrive.http.ResumeIdentity
import org.krost.unidrive.http.StreamGauge
import org.krost.unidrive.http.writeStagedDownload
import org.krost.unidrive.onedrive.model.DriveItem
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.Path

private val log = LoggerFactory.getLogger("org.krost.unidrive.onedrive.OneDriveResume")

/** Resume identity from item id, version (etag/quickXorHash), and size; null if unresumable. */
internal fun oneDriveResumeIdentity(
    item: DriveItem,
    itemId: String,
): ResumeIdentity? {
    val quickXor = item.file?.hashes?.quickXorHash
    if (item.size <= 0L || (item.eTag == null && quickXor == null)) return null
    return ResumeIdentity(itemId, "etag=${item.eTag}|quickXor=$quickXor", item.size)
}

internal fun oneDriveResumeOffset(
    item: DriveItem,
    itemId: String,
    destination: Path,
): Long = oneDriveResumeIdentity(item, itemId)?.let { ResumableStaging.keptOffset(destination, it) } ?: 0L

/**
 * Writes a download [response] to [destination] using a resumable partial when possible.
 * Resumed transfers are verified whole against quickXorHash before commit.
 * Returns null if a Range answer cannot be used (caller should refetch from zero).
 */
@Suppress("ThrowsCount")
internal suspend fun writeOneDriveBody(
    response: HttpResponse,
    destination: Path,
    item: DriveItem,
    itemId: String,
    requestedFrom: Long,
    slowRedial: OneDriveSlowRedial? = null,
    redialAllowed: Boolean = true,
): Long? {
    val what = "download itemId=$itemId"
    val partial =
        oneDriveResumeIdentity(item, itemId)?.let { ResumableStaging.open(destination, it, expectedOffset = requestedFrom) }
            ?: return if (requestedFrom > 0L) null else writePlain(response, destination, what, slowRedial?.gauge(item, item.size, resumable = false))
    var pace: StreamGauge? = null
    try {
        val start = partial.offset
        val answer = partial.answerFor(response.status.value, response.headers[HttpHeaders.ContentRange])
        if (answer == RangeAnswer.REFETCH) {
            log.warn("{}: the answer to Range from byte {} cannot be used (status {}); asking for the whole object", what, start, response.status.value)
            return null
        }
        if (answer == RangeAnswer.BODY_FROM_ZERO && start > 0L) log.warn("{}: the server ignored Range from byte {}; starting over from zero", what, start)
        val resumedFrom = partial.offset
        val declared = response.contentLength()?.let { it + resumedFrom }
        val expected = item.file?.hashes?.quickXorHash
        // Replay the kept prefix before append so the file is hashed once.
        val hash = if (resumedFrom > 0L && expected != null) withContext(Dispatchers.IO) { prefixHash(partial) } else null
        val gauge = slowRedial?.gauge(item, item.size - resumedFrom, resumable = redialAllowed).also { pace = it }
        val onChunk: ((ByteArray, Int) -> Unit)? =
            if (hash == null && gauge == null) {
                null
            } else {
                { buffer, length ->
                    hash?.update(buffer, 0, length)
                    gauge?.onBytes(length)
                }
            }
        partial.append(response.bodyAsChannel(), onChunk)
        val written = partial.offset
        if (declared != null && written != declared) {
            partial.discard()
            throw RemoteIncompleteDownloadException("Truncated $what: got $written of $declared bytes", storedBytes = written, declaredBytes = declared)
        }
        if (hash != null && hash.digestBase64() != expected) {
            partial.discard()
            throw IOException("The resumed $what does not match the item's quickXorHash; the kept prefix is dropped, the retry starts from zero")
        }
        gauge?.completed()
        withContext(Dispatchers.IO) { partial.commit(destination) }
        return written
    } finally {
        pace?.close()
        partial.release()
    }
}

private suspend fun writePlain(
    response: HttpResponse,
    destination: Path,
    what: String,
    gauge: StreamGauge?,
): Long =
    try {
        writeStagedDownload(response.bodyAsChannel(), destination, response.contentLength(), what).also { gauge?.completed(it) }
    } finally {
        gauge?.close()
    }

// Must read through staging's own channel because Windows staging locks are mandatory.
private fun prefixHash(partial: ResumableStaging): QuickXorHash {
    val hash = QuickXorHash()
    partial.replayPrefix { buffer, length -> hash.update(buffer, 0, length) }
    return hash
}

internal suspend fun GraphApiService.downloadFileResumable(
    itemId: String,
    destPath: Path,
): GraphApiService.DownloadedFile = ResumableStaging.cleanupOnFailure(destPath) { downloadFileReading(itemId, destPath) }
