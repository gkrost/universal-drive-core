package org.krost.unidrive.internxt

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.io.LogPath
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.nio.file.Files
import java.nio.file.Path

// The upload's own checks and the answers it reads specially.

// The bridge answers an upload start (single and multipart) with 420 {"message":"Max space used"} when storage is full.
// Only that sentence is mapped.
internal const val MAX_SPACE_STATUS = 420

// The answer to a replace naming the file's current object.
internal fun isSameFileIdRefusal(e: InternxtApiException): Boolean =
    e.statusCode == 400 && e.message.orEmpty().contains("New file ID is the same as the old file ID")

internal fun isMaxSpaceUsed(e: InternxtApiException): Boolean =
    e.statusCode == MAX_SPACE_STATUS && e.message.orEmpty().contains("Max space used", ignoreCase = true)

// The 420 goes by the bridge's own counter, which can run above the drive's usage, so the usage is read once and
// [detail] carries both figures without names or paths. The server's sentence is included only when it is exactly the
// expected one: [isMaxSpaceUsed] gates on containment, and a variant could carry a name into the WARN. A failed read
// proves nothing ([detail] null) and is swallowed, as the WARN must not quote it.
@Suppress("TooGenericExceptionCaught", "SwallowedException")
internal suspend fun maxSpaceRefusal(
    uploadBytes: Long,
    remotePath: String,
    e: InternxtApiException,
    readQuota: suspend () -> org.krost.unidrive.QuotaInfo,
): org.krost.unidrive.InsufficientRemoteSpaceException {
    val sentence = InternxtProvider.serverSentence(e.message)?.takeIf { it.equals("Max space used", ignoreCase = true) }
    val status = listOfNotNull(e.statusCode.toString(), sentence).joinToString(": ")
    val detail =
        try {
            val quota = readQuota()
            "($status) the drive reports ${quota.remaining} bytes free; this upload needs $uploadBytes bytes"
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failed: Exception) {
            null
        }
    return org.krost.unidrive.InsufficientRemoteSpaceException(
        "Internxt refused the upload of $remotePath: the account's storage is full (${e.statusCode}: ${InternxtProvider.serverSentence(e.message) ?: e.message})",
        detail = detail,
        cause = e,
        requestId = e.requestId,
    )
}

private const val ENCRYPT_BUFFER_BYTES = 256 * 1024

/** Free space an upload leaves on the staging volume beyond its staged copy. */
internal const val STAGING_SPACE_MARGIN_BYTES: Long = 256L * 1024 * 1024

/**
 * [source] through [cipher] into [out], the ciphertext also into [digest]. Reads in chunks of its own, as a
 * CipherInputStream hands out at most 512 bytes a read.
 */
internal fun encryptToStaging(
    source: java.io.InputStream,
    cipher: javax.crypto.Cipher,
    out: java.io.OutputStream,
    digest: java.security.MessageDigest,
) {
    val buf = ByteArray(ENCRYPT_BUFFER_BYTES)
    val enc = ByteArray(cipher.getOutputSize(buf.size))
    while (true) {
        val n = source.read(buf)
        if (n < 0) break
        if (n == 0) continue
        val m = cipher.update(buf, 0, n, enc, 0)
        out.write(enc, 0, m)
        digest.update(enc, 0, m)
    }
    val tail = cipher.doFinal()
    out.write(tail)
    digest.update(tail)
}

// The file create's answer when its parent folder is gone (trashed after the walk, or a stale cached uuid).
internal fun isParentFolderNotFound(e: InternxtApiException): Boolean =
    e.statusCode == 404 && e.message.orEmpty().contains("Folder not found")

// "Folder not found" for the parent of [remotePath]: a stale cached uuid gives the same answer for a live folder, so the
// refusal is final only when [lookAfresh] (complete listings, no cache) does not find it either. Else [e] stands,
// retryable; a failing look proves nothing.
internal suspend fun refuseOrRetryAfterParentNotFound(
    e: InternxtApiException,
    remotePath: String,
    folderCache: FolderUuidCache,
    rootUuid: String,
    lookAfresh: suspend (String) -> String,
): Nothing {
    val parentSegments = InternxtProvider.pathSegments(remotePath).dropLast(1)
    val parentPath = "/" + parentSegments.joinToString("/")
    folderCache.invalidatePath(rootUuid, parentSegments)
    try {
        lookAfresh(parentPath)
    } catch (gone: FolderNotFoundException) {
        throw org.krost.unidrive.ParentGoneException(
            "parent folder of $remotePath is gone in the cloud: ${e.message}",
            parent = parentPath,
            cause = gone,
            requestId = e.requestId,
        )
    }
    throw e
}

// File create answers that leave the outcome unknown (the write ladder does not repeat them).
internal val INDETERMINATE_CREATE_STATUSES = setOf(500, 502, 504)

// The encrypt pass writes a full copy of the file, so the volume must hold it plus the margin (a stale partial counts as
// free): else a typed failure before anything is written, instead of a full volume (state DB and logs too). An
// unreadable free space does not block.
@Suppress("TooGenericExceptionCaught")
internal suspend fun ensureStagingSpace(
    tempFile: Path,
    fileSize: Long,
    remotePath: String,
    usableSpaceOf: (Path) -> Long,
    log: org.slf4j.Logger,
) {
    val required = fileSize + STAGING_SPACE_MARGIN_BYTES
    val usable =
        withContext(Dispatchers.IO) {
            try {
                Files.createDirectories(tempFile.parent)
                val stale = if (Files.exists(tempFile)) Files.size(tempFile) else 0L
                usableSpaceOf(tempFile.parent) + stale
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("upload of {}: the free space of the staging volume cannot be read ({}); not checked", LogPath.of(remotePath), e.javaClass.simpleName)
                log.debug("upload of {}: the free space of the staging volume cannot be read ({}); not checked", remotePath, e.message)
                null
            }
        } ?: return
    if (usable >= required) return
    throw org.krost.unidrive.InsufficientLocalSpaceException(
        "not enough local space to stage the upload of $remotePath: $required bytes needed (the file plus a " +
            "${STAGING_SPACE_MARGIN_BYTES / (1024 * 1024)} MiB margin), $usable free on the staging volume",
        requiredBytes = required,
        usableBytes = usable,
    )
}

/**
 * Whether two write tokens ("uuid|modificationTime|size") name the same version. The time is compared to the second when
 * both parse, as the server spells one instant with and without milliseconds.
 */
internal fun sameWriteToken(
    a: String,
    b: String,
): Boolean {
    val pa = a.split('|')
    val pb = b.split('|')
    if (pa.size != 3 || pb.size != 3) return a == b
    if (pa[0] != pb[0] || pa[2] != pb[2]) return false
    val ta = org.krost.unidrive.internxt.model.tryParseInternxtInstant(pa[1])
    val tb = org.krost.unidrive.internxt.model.tryParseInternxtInstant(pb[1])
    if (ta == null || tb == null) return pa[1] == pb[1]
    return ta.epochSecond == tb.epochSecond
}
