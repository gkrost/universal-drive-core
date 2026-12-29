package org.krost.unidrive

/**
 * Base type for any provider-originated failure the sync engine may log, classify or report.
 *
 * [requestId] is the provider's server-side request id (OneDrive `request-id`, Internxt `x-request-id`,
 * S3 `x-amz-request-id`); null when the provider has none or the failure came before the response headers.
 */
open class ProviderException(
    message: String,
    cause: Throwable? = null,
    val requestId: String? = null,
    // HTTP status of an API error, so the status report can give a machine-readable `last_error_code` (http_408)
    // without parsing the sanitized message. Null for a non-HTTP failure.
    val httpStatus: Int? = null,
) : Exception(message, cause)

open class AuthenticationException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * The credentials are missing or expired and only an interactive sign-in helps, but the caller has no
 * terminal to answer one. Raised instead of prompting on stdin, so a daemon or mount start fails fast
 * instead of blocking on a read nobody answers. Front-ends match [REASON] in the message or start log
 * and offer their own sign-in flow.
 */
open class AuthRequiredException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : AuthenticationException(message, cause, requestId) {
    companion object {
        /** The stable reason token a front-end greps the start log for. */
        const val REASON = "auth_required"
    }
}

/**
 * A transient network failure (DNS blip, connection reset, timeout) that a retry may recover.
 * Deliberately NOT an [AuthenticationException]: a blip during token refresh (seen as an
 * `UnresolvedAddressException`) must not latch the session as "expired, re-authenticate".
 */
open class TransientNetworkException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * A token refresh ran past the deadline of its [org.krost.unidrive.auth.RefreshableTokenLatch] (a token
 * endpoint that accepted and then stalled): a transport failure, not a verdict on the credential.
 */
class RefreshTimedOutException(
    message: String,
) : TransientNetworkException(message)

/**
 * A permanent download failure: the remote object is gone (404 from a stable identifier) and no
 * retry will succeed. The engine quarantines the row in state.db until a fresh delta event on the same
 * remote_id clears it.
 *
 * The plain class means exactly GONE and is reported as `not_found`. A permanent failure with another
 * cause is a subtype ([RemoteIncompleteDownloadException], [RemoteObjectMissingDownloadException],
 * [RemoteContentRefusedDownloadException], [UnsupportedRemoteObjectDownloadException]), each with its own
 * wire token in HydrationImpl.downloadFailureOf, so a file that exists in the cloud is never reported as
 * not found. Quarantine ignores the difference.
 */
open class PermanentDownloadFailureException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * The stored object has a different size than the drive reports: shorter (a multipart upload another
 * client truncated) or longer. The provider raises this before streaming, off the shard's Content-Length,
 * or after it, off the bytes written. Mapped to the `remote_incomplete` wire token (with the numbers),
 * never `not_found`: the file is not gone, its cloud copy is incomplete.
 */
open class RemoteIncompleteDownloadException(
    message: String,
    val storedBytes: Long,
    val declaredBytes: Long,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/**
 * The object was fetched, but its content failed the integrity check recorded for it (the downloaded
 * ciphertext does not hash to the stored value), so the bytes were discarded. Another attempt reads the
 * same bytes, so it is permanent. Reported as `content_refused`, never `not_found`. [reason] is the short
 * part a client may show (for example "SHA-256 mismatch"); it never carries a file name.
 */
open class RemoteContentRefusedDownloadException(
    message: String,
    val reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId) {
    companion object {
        /**
         * The stable reason of a refusal whose cause is the shard URL's scheme, not the bytes (#1352). The
         * provider and the engine share the constant: the engine lifts a download whose refusal carries it
         * (the row is retried on the next pass) instead of quarantining it; a real content mismatch — any
         * other reason — still quarantines.
         */
        const val INSECURE_SHARD_URL_REASON = "its shard is not served over https"
    }
}

/**
 * A [RemoteContentRefusedDownloadException] that holds for as long as the object keeps its version: no time
 * changes the answer (a plain file under X-tra). The hydration layer remembers it until the row names
 * another version, so an unchanged object is not read again.
 */
open class RemoteContentRefusedForVersionException(
    message: String,
    reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : RemoteContentRefusedDownloadException(message, reason, cause, requestId)

/**
 * The object exists, but this client cannot read it as stored: an object spread over several shards, an
 * encryption index that is not hex, a name the local file system cannot hold. Reported as
 * `unsupported_object`. [reason] is the short part a client may show; it never carries a file name.
 */
open class UnsupportedRemoteObjectDownloadException(
    message: String,
    val reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/**
 * The drive still lists the file, but its bridge-side encrypted object is missing. Permanent for this
 * object ID, but not a deleted drive file: callers preserve local bytes and report the cloud object as
 * missing instead of `not_found`.
 */
open class RemoteObjectMissingDownloadException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/**
 * A permanent upload failure: the provider rejected the request itself (a malformed or refused payload,
 * e.g. Internxt's 400 "fileId must not be provided when size is 0"), so the same call is rejected again.
 * The upload queue skips its retry ladder: it marks the row failed once and frees the transfer slot.
 * Transient failures (5xx, 408, 429, network) must never be mapped to this.
 */
open class PermanentUploadFailureException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * gkrost/universal-drive-core#1588: the upload would write to an item that lives in someone else's drive (OneDrive: the
 * existing remote id is a stored `shared:` id). The engine no longer enumerates shared items (#1527), so it cannot see their
 * remote state, and a stored shared row is never uploaded to or deleted. Refused before any request is sent, with the stable
 * token [REASON] (also the exception's message, so the mirror's stored refusal and the log carry exactly the token); the local
 * file stays as it is. Permanent for the content: no retry ladder, and the same bytes are not offered again.
 */
open class SharedItemReadOnlyException(
    message: String = REASON,
) : PermanentUploadFailureException(message) {
    companion object {
        /** The stable token of this refusal: the stored refusal's reason and the wire token of the mount. */
        const val REASON = "shared_item_read_only"
    }
}

/**
 * #1352: the provider refuses the upload because the shard URL it would use is not https — the server's
 * property, not the bytes'. The engine stamps it with the retry deadline a plan-limit refusal gets, so it
 * lifts without a change of the file once the server serves https again.
 */
open class InsecureShardUrlUploadException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId) {
    companion object {
        /** The stable token of this refusal, on the row's stored refusal beside its retry deadline. */
        const val REASON = "insecure_shard_url"
    }
}

/**
 * The provider refuses this entry because of its NAME: the drive treats it as identical to a sibling's
 * although they differ (OneDrive's uniqueness check ignores some characters, so a sibling differing only in
 * such characters is refused with 409 nameAlreadyExists). Raised only after the provider's own way round
 * (a disambiguated server name, [CloudItem.nameOverridden]) was refused too.
 *
 * [reason] is a stable token ([SIMILAR_NAME], or [NAME_INCOMPATIBLE] with its rule); [sibling] is the
 * conflicting sibling's name when the provider could tell, else null.
 */
open class NameRefusedException(
    message: String,
    val reason: String = SIMILAR_NAME,
    val sibling: String? = null,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId) {
    companion object {
        /** The drive compares this name as equal to a sibling's. */
        const val SIMILAR_NAME = "similar_name"

        /** The profile asks for names the provider's official clients accept (`internxt_strict_names`) and this is not one; the reason is this token, `: `, and the broken rule. */
        const val NAME_INCOMPATIBLE = "name_incompatible"
    }
}

/**
 * The folder the upload goes into is gone in the cloud: the path walk listed the folder above it
 * successfully and the next folder was not in that listing (trashed or deleted elsewhere, typically before
 * the change feed reports it). A listing that FAILED (5xx, timeout) is never this: absence is proven only
 * by a listing that succeeded.
 *
 * [parent] is the first folder of the upload's path the walk did not find; reported as `parent_gone: <parent>`.
 */
open class ParentGoneException(
    message: String,
    val parent: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId)

/**
 * The provider's plan does not allow this upload (HTTP 402; Internxt's free plan refuses an empty file with
 * "You can not have empty files, upgrade your plan"). Refused the same way until the plan changes: no retry
 * ladder, no re-offer rounds. [detail] is the provider's own sentence when it gave one (never a file name);
 * reported as `plan_limit`.
 */
open class PlanLimitException(
    message: String,
    val detail: String? = null,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId) {
    /** The stable reason of this refusal: [REASON], followed by `: <detail>` when the provider gave one. */
    val reason: String get() = if (detail.isNullOrBlank()) REASON else "$REASON: $detail"

    companion object {
        /** The stable token of a plan's refusal, on the wire and on the row's stored refusal. */
        const val REASON = "plan_limit"
    }
}

/**
 * The local volume an upload stages on lacks the room it needs ([requiredBytes]; [usableBytes] were free).
 * Nothing was staged or sent. Not permanent: a caller defers the item instead of failing it, and does not
 * retry in a tight loop.
 */
open class InsufficientLocalSpaceException(
    message: String,
    val requiredBytes: Long,
    val usableBytes: Long,
    cause: Throwable? = null,
) : ProviderException(message, cause)

/**
 * The provider refuses an upload because the account's storage is full (Internxt: HTTP 420 "Max space used"
 * on the upload start, even while the drive's usage still shows some space free). Nothing was stored. Not
 * permanent: a caller defers the item and does not retry in a tight loop. [detail] is path-free - figures and
 * fixed words only, never a file name, a path, or a provider sentence that could carry one: the sync engine's
 * deferral WARN prints it, and that line names no path.
 */
open class InsufficientRemoteSpaceException(
    message: String,
    val detail: String? = null,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * The provider's own answer that the remote item (or a folder on its path) does not exist. The typed signal
 * behind `RemoteErrors.isNotFound`: callers match this type, never the message text.
 */
open class RemoteItemNotFoundException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
    httpStatus: Int? = 404,
) : ProviderException(message, cause, requestId, httpStatus)

/**
 * The provider's own answer that the item addressed as a folder is not one (#1453): OneDrive answers the children of a
 * file with HTTP 422 `notSupported`, Dropbox with HTTP 409 `path/not_folder`. The item exists, so this is never
 * absence. The typed signal behind `RemoteErrors.isNotAFolder`: callers match this type, never the message text.
 * [httpStatus] is the provider's own status.
 */
open class RemoteNotAFolderException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
    httpStatus: Int? = null,
) : ProviderException(message, cause, requestId, httpStatus)

/** A remote item changed after the caller captured its write token. */
open class RemoteConflictException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * A folder cannot be removed because it still has entries (OneDrive 409 Conflict, Internxt's non-empty
 * rejection). Typed so `HydrationImpl.rmdir` can map it to ENOTEMPTY without matching the provider's
 * (possibly localised) message text.
 */
open class FolderNotEmptyException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * A resumed delta cursor is no longer accepted (Graph 410 Gone on the delta endpoint: the marker aged out
 * or the drive was re-keyed). Changes, including deletions, happened in the gap and will never arrive
 * incrementally. Callers must clear the cursor and re-enumerate the FULL inventory, not treat it as a
 * transient failure.
 */
open class DeltaCursorExpiredException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * Returns ` requestId=<id>` (leading space) when the throwable is a [ProviderException] with a non-null id,
 * else the empty string, so it can be appended to a log message as is.
 */
fun requestIdSuffix(t: Throwable?): String {
    val id = (t as? ProviderException)?.requestId ?: return ""
    return " requestId=$id"
}

/** The class name, with a [ProviderException]'s HTTP status after it; never the message or the cause. */
fun Throwable.nameAndStatus(): String = javaClass.simpleName + (this as? ProviderException)?.httpStatus?.let { " $it" }.orEmpty()

/**
 * No credentials are stored for the profile, so there is nothing to prove ([CloudProvider.checkCredentials]).
 */
open class NotSignedInException(
    message: String,
    cause: Throwable? = null,
) : AuthenticationException(message, cause)

/**
 * The provider accepted the credentials checked by [CloudProvider.checkCredentials]. [account] is the name the
 * provider gives the account (a display name or e-mail), else null. Never a secret.
 */
data class CredentialProof(
    val account: String? = null,
)
