package org.krost.unidrive

/**
 * Base type of a provider failure the engine may log, classify or report. [requestId] is the server-side request id
 * (OneDrive `request-id`, Internxt `x-request-id`, S3 `x-amz-request-id`), null without one.
 */
open class ProviderException(
    message: String,
    cause: Throwable? = null,
    val requestId: String? = null,
    // HTTP status for a machine-readable `last_error_code` (http_408); null for a non-HTTP failure.
    val httpStatus: Int? = null,
) : Exception(message, cause)

open class AuthenticationException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * Credentials missing or expired, only an interactive sign-in helps and the caller has no terminal: raised instead
 * of prompting on stdin, so a daemon or mount start fails fast. Front-ends match [REASON] in the message or start log
 * and offer their own sign-in.
 */
open class AuthRequiredException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : AuthenticationException(message, cause, requestId) {
    companion object {
        const val REASON = "auth_required"
    }
}

/**
 * A transient network failure (DNS, reset, timeout). Deliberately NOT an [AuthenticationException]: a blip during
 * token refresh (`UnresolvedAddressException`) must not latch the session as expired.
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
 * A permanent download failure: the remote object is gone (404 from a stable identifier). The engine quarantines the
 * row until a delta event on the same remote_id clears it.
 * The plain class means exactly GONE (`not_found`). Another permanent cause is a subtype with its own wire token in
 * HydrationImpl.downloadFailureOf, so a file that exists is never reported as not found. Quarantine ignores the
 * difference.
 */
open class PermanentDownloadFailureException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * The stored object is shorter (a multipart upload another client truncated) or longer than the drive reports, seen
 * in the shard's Content-Length or the bytes written. `remote_incomplete`, never `not_found`.
 */
open class RemoteIncompleteDownloadException(
    message: String,
    val storedBytes: Long,
    val declaredBytes: Long,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/**
 * The fetched content failed its recorded integrity check and was discarded. Permanent: another attempt reads the
 * same bytes. `content_refused`, never `not_found`. [reason] is for a client to show and never carries a file name.
 */
open class RemoteContentRefusedDownloadException(
    message: String,
    val reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId) {
    companion object {
        /**
         * Refusal because of the shard URL's scheme, not the bytes: the engine retries such a row on the next pass instead of
         * quarantining it, unlike any other reason.
         */
        const val INSECURE_SHARD_URL_REASON = "its shard is not served over https"
    }
}

/**
 * A content refusal that holds for as long as the object keeps its version (a plain file under X-tra): the hydration
 * layer does not read it again until the row names another version.
 */
open class RemoteContentRefusedForVersionException(
    message: String,
    reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : RemoteContentRefusedDownloadException(message, reason, cause, requestId)

/**
 * The object exists but this client cannot read it as stored (several shards, a non-hex encryption index, a name the
 * local file system cannot hold). `unsupported_object`. [reason] never carries a file name.
 */
open class UnsupportedRemoteObjectDownloadException(
    message: String,
    val reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/**
 * Listed, but the bridge-side encrypted object is missing. Permanent for this object ID, but the drive file is not
 * deleted: callers preserve local bytes and report the cloud object as missing, not `not_found`.
 */
open class RemoteObjectMissingDownloadException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/**
 * The provider rejected the upload request itself (Internxt's 400 "fileId must not be provided when size is 0"), so
 * the same call fails again: no retry ladder. Transient failures (5xx, 408, 429, network) must never be mapped here.
 */
open class PermanentUploadFailureException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * The upload would write into someone else's drive (OneDrive: a stored `shared:` id), whose remote state the engine
 * cannot see; a stored shared row is never uploaded to or deleted. Refused before any request with the stable token
 * [REASON], which is also the message. The local file stays; permanent for the content, not offered again.
 */
open class SharedItemReadOnlyException(
    message: String = REASON,
) : PermanentUploadFailureException(message) {
    companion object {
        const val REASON = "shared_item_read_only"
    }
}

/**
 * The shard URL the upload would use is not https. The engine stamps it with a plan-limit refusal's retry deadline,
 * so it lifts without a file change once the server serves https.
 */
open class InsecureShardUrlUploadException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId) {
    companion object {
        const val REASON = "insecure_shard_url"
    }
}

/**
 * The entry's NAME is refused: the drive treats it as a sibling's although they differ (OneDrive ignores some
 * characters, 409 nameAlreadyExists). Raised only after a disambiguated server name ([CloudItem.nameOverridden]) was
 * refused too. [reason] is a stable token ([SIMILAR_NAME], or [NAME_INCOMPATIBLE] with its rule); [sibling] is the
 * conflicting name when known.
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

        /** Refused by `internxt_strict_names`; the reason is this token, `: `, and the broken rule. */
        const val NAME_INCOMPATIBLE = "name_incompatible"
    }
}

/**
 * The upload's folder is gone in the cloud: a SUCCESSFUL listing of the folder above did not contain it. A failed
 * listing (5xx, timeout) is never this. [parent] is the first folder not found (`parent_gone: <parent>`).
 */
open class ParentGoneException(
    message: String,
    val parent: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId)

/**
 * The plan does not allow this upload (HTTP 402; Internxt's free plan refuses empty files). No retry ladder and no
 * re-offer rounds until the plan changes. [detail] is the provider's sentence, never a file name. `plan_limit`.
 */
open class PlanLimitException(
    message: String,
    val detail: String? = null,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId) {
    val reason: String get() = if (detail.isNullOrBlank()) REASON else "$REASON: $detail"

    companion object {
        const val REASON = "plan_limit"
    }
}

/**
 * The staging volume lacks room ([requiredBytes]; [usableBytes] free). Nothing was staged or sent. Not permanent:
 * defer the item, no tight retry loop.
 */
open class InsufficientLocalSpaceException(
    message: String,
    val requiredBytes: Long,
    val usableBytes: Long,
    cause: Throwable? = null,
) : ProviderException(message, cause)

/**
 * The account's storage is full (Internxt: HTTP 420 "Max space used", even while usage shows space free). Nothing was
 * stored; defer, no tight retry loop. [detail] is figures and fixed words only, never a file name, path or provider
 * sentence: the engine's deferral WARN prints it.
 */
open class InsufficientRemoteSpaceException(
    message: String,
    val detail: String? = null,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * The provider's own answer that the item (or a folder on its path) does not exist. Callers match this type
 * (`RemoteErrors.isNotFound`), never the message.
 */
open class RemoteItemNotFoundException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
    httpStatus: Int? = 404,
) : ProviderException(message, cause, requestId, httpStatus)

/**
 * The provider's own answer that the item addressed as a folder is not one (OneDrive 422 `notSupported`, Dropbox 409
 * `path/not_folder`). The item exists, so this is never absence. Callers match the type
 * (`RemoteErrors.isNotAFolder`), never the message.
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
 * The folder still has entries (OneDrive 409, Internxt's rejection): `HydrationImpl.rmdir` maps it to ENOTEMPTY
 * without matching the (possibly localised) message.
 */
open class FolderNotEmptyException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/**
 * The resumed delta cursor is no longer accepted (Graph 410 Gone). Changes, deletions included, in the gap never
 * arrive: callers must clear the cursor and re-enumerate the FULL inventory, not treat it as transient.
 */
open class DeltaCursorExpiredException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/** ` requestId=<id>` with its leading space, or empty, to append to a log message. */
fun requestIdSuffix(t: Throwable?): String {
    val id = (t as? ProviderException)?.requestId ?: return ""
    return " requestId=$id"
}

fun Throwable.nameAndStatus(): String = javaClass.simpleName + (this as? ProviderException)?.httpStatus?.let { " $it" }.orEmpty()

/**
 * No credentials are stored for the profile, so there is nothing to prove ([CloudProvider.checkCredentials]).
 */
open class NotSignedInException(
    message: String,
    cause: Throwable? = null,
) : AuthenticationException(message, cause)

/** [account] is the provider's display name or e-mail for the account, else null. Never a secret. */
data class CredentialProof(
    val account: String? = null,
)
