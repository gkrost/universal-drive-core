package org.krost.unidrive

/** Base provider failure the engine may log, classify, or report. */
open class ProviderException(
    message: String,
    cause: Throwable? = null,
    val requestId: String? = null,
    // HTTP status for machine-readable `last_error_code`; null for non-HTTP failures.
    val httpStatus: Int? = null,
) : Exception(message, cause)

open class AuthenticationException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/** Credentials missing or expired with no interactive terminal; front-ends match [REASON]. */
open class AuthRequiredException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : AuthenticationException(message, cause, requestId) {
    companion object {
        const val REASON = "auth_required"
    }
}

/** Transient network failure (DNS, reset, timeout). Not an [AuthenticationException] so refresh blips do not expire sessions. */
open class TransientNetworkException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/** Token refresh stalled past the latch deadline; transport failure, not a credential verdict. */
class RefreshTimedOutException(
    message: String,
) : TransientNetworkException(message)

/**
 * Permanent download failure; the plain class means gone (`not_found`), while subtypes carry their own wire token
 * so existing files are never reported as missing.
 */
open class PermanentDownloadFailureException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/** Stored object size differs from what the drive reports (`remote_incomplete`). */
open class RemoteIncompleteDownloadException(
    message: String,
    val storedBytes: Long,
    val declaredBytes: Long,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/** Fetched content failed integrity checks and was discarded (`content_refused`). [reason] never carries a file name. */
open class RemoteContentRefusedDownloadException(
    message: String,
    val reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId) {
    companion object {
        /** Retried on the next pass instead of quarantined, unlike other refusal reasons. */
        const val INSECURE_SHARD_URL_REASON = "its shard is not served over https"
    }
}

/** Content refusal that holds only while the object keeps its current version. */
open class RemoteContentRefusedForVersionException(
    message: String,
    reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : RemoteContentRefusedDownloadException(message, reason, cause, requestId)

/** Object exists but cannot be read as stored (`unsupported_object`). [reason] never carries a file name. */
open class UnsupportedRemoteObjectDownloadException(
    message: String,
    val reason: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/** Listed, but the bridge-side encrypted object is missing; preserve local bytes. */
open class RemoteObjectMissingDownloadException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentDownloadFailureException(message, cause, requestId)

/** Provider rejected the upload request itself (no retry ladder). Transient failures must never map here. */
open class PermanentUploadFailureException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/** Upload would write into someone else's drive; refused before any request. */
open class SharedItemReadOnlyException(
    message: String = REASON,
) : PermanentUploadFailureException(message) {
    companion object {
        const val REASON = "shared_item_read_only"
    }
}

/** Upload shard URL is not https; retried on the plan-limit deadline instead of permanently blocked. */
open class InsecureShardUrlUploadException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId) {
    companion object {
        const val REASON = "insecure_shard_url"
    }
}

/** Entry name refused by the provider or strict-name rules. */
open class NameRefusedException(
    message: String,
    val reason: String = SIMILAR_NAME,
    val sibling: String? = null,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId) {
    companion object {
        const val SIMILAR_NAME = "similar_name"
        /** Format: `name_incompatible: <rule>`. */
        const val NAME_INCOMPATIBLE = "name_incompatible"
    }
}

/** Upload parent folder was absent in a successful listing. Failed listings must never map here. */
open class ParentGoneException(
    message: String,
    val parent: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : PermanentUploadFailureException(message, cause, requestId)

/** Plan forbids this upload (HTTP 402; `plan_limit`). [detail] never carries a file name. */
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

/** Staging volume lacks room; transient deferral. */
open class InsufficientLocalSpaceException(
    message: String,
    val requiredBytes: Long,
    val usableBytes: Long,
    cause: Throwable? = null,
) : ProviderException(message, cause)

/** Account storage full (e.g. Internxt HTTP 420); transient deferral. [detail] holds figures/fixed words only. */
open class InsufficientRemoteSpaceException(
    message: String,
    val detail: String? = null,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/** Remote item or parent folder does not exist. Match this type, not the message. */
open class RemoteItemNotFoundException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
    httpStatus: Int? = 404,
) : ProviderException(message, cause, requestId, httpStatus)

/** Item addressed as a folder is not one (never absence). Match this type, not the message. */
open class RemoteNotAFolderException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
    httpStatus: Int? = null,
) : ProviderException(message, cause, requestId, httpStatus)

open class RemoteConflictException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/** Folder still has entries; mapped to ENOTEMPTY without parsing localised messages. */
open class FolderNotEmptyException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

/** Delta cursor expired (e.g. Graph 410); callers must clear it and run a full inventory. */
open class DeltaCursorExpiredException(
    message: String,
    cause: Throwable? = null,
    requestId: String? = null,
) : ProviderException(message, cause, requestId)

fun requestIdSuffix(t: Throwable?): String {
    val id = (t as? ProviderException)?.requestId ?: return ""
    return " requestId=$id"
}

fun Throwable.nameAndStatus(): String = javaClass.simpleName + (this as? ProviderException)?.httpStatus?.let { " $it" }.orEmpty()

open class NotSignedInException(
    message: String,
    cause: Throwable? = null,
) : AuthenticationException(message, cause)

/** Display name or email for the account, else null. Never a secret. */
data class CredentialProof(
    val account: String? = null,
)
