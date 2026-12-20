package org.krost.unidrive.s3

import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory
import java.time.Instant

private val log = LoggerFactory.getLogger("org.krost.unidrive.s3.S3SetTimes")

/** What [setObjectTime] did: the object as it now is, or why it was left untouched. */
internal sealed interface S3TimeSet {
    class Done(val obj: S3Object) : S3TimeSet

    class Refused(val why: String) : S3TimeSet
}

/**
 * #968: the time set after an upload. S3 changes no metadata in place: the object at [key] is copied onto itself with the new `x-amz-meta-mtime`
 * (owner decision 2026-12-10), one server-side request and no upload, its other metadata, content headers, storage class and SSE-S3 encryption
 * named again ([S3Api.headKeeping], [S3Api.copyOntoItself]). The copy names no ACL, so the object takes the default one (`private`), as an
 * upload does, which names none either. Only the version [ifMatch] names is copied, checked on the HEAD ([RemoteConflictException]) and again by
 * the copy itself (`x-amz-copy-source-if-match`). An object that already carries the time is not copied. One above the single-copy limit, or
 * encrypted with a KMS or customer key the copy would have to name, or with a Content-Type the client cannot send again, is refused untouched.
 * The object answered carries the copy's Last-Modified, which the next listing reports as its time (a listing carries no user metadata, #875).
 */
internal suspend fun S3Api.setObjectTime(
    key: String,
    remotePath: String,
    modified: Instant,
    ifMatch: String?,
): S3TimeSet {
    val (obj, kept) = headKeeping(key) ?: throw S3Exception("S3 has nothing at '$remotePath'", NOT_FOUND, "NoSuchKey")
    if (ifMatch != null && obj.etag != ifMatch) throw RemoteConflictException("'$remotePath' changed in the bucket since it was recorded")
    if (obj.mtime == modified) return S3TimeSet.Done(obj)
    val contentType = kept["content-type"]?.let { runCatching { io.ktor.http.ContentType.parse(it) }.getOrNull() ?: return refused(remotePath, "its Content-Type cannot be sent again") }
    when {
        obj.size > S3Config.MAX_SINGLE_COPY -> return refused(remotePath, "it is above the single-copy limit")
        obj.sseKmsOrCustomer -> return refused(remotePath, "it is encrypted with a KMS or customer key")
    }
    val headers = kept - "content-type" + (S3Api.MTIME_HEADER to S3Api.epochText(modified))
    val (etag, lastModified) = copyOntoItself(key, obj.etag, headers, contentType)
    return S3TimeSet.Done(obj.copy(etag = etag ?: obj.etag, lastModified = lastModified ?: obj.lastModified, mtime = modified))
}

private fun refused(
    remotePath: String,
    why: String,
): S3TimeSet {
    log.info("The time of '{}' was not changed in the bucket: {}", LogPath.of(remotePath), why)
    return S3TimeSet.Refused(why)
}

private const val NOT_FOUND = 404
