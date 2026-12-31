package org.krost.unidrive.hydration

import org.krost.unidrive.InsufficientLocalSpaceException
import org.krost.unidrive.InsufficientRemoteSpaceException
import org.krost.unidrive.PermanentUploadFailureException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.sync.StateDatabase

/**
 * A space refusal carried through the upload queue ([HydrationError.SpaceDeferred]): deferred, not retried at once.
 */
internal class UploadDeferredForSpaceException(
    val token: String,
    cause: ProviderException,
) : PermanentUploadFailureException(cause.message ?: token, cause, cause.requestId)

/** [e] as an [UploadDeferredForSpaceException] when it is a typed space refusal, else null. */
internal fun spaceDeferralOf(e: ProviderException): UploadDeferredForSpaceException? =
    when (e) {
        is InsufficientLocalSpaceException -> UploadDeferredForSpaceException(HydrationError.SpaceDeferred.LOCAL_SPACE_TOKEN, e)
        is InsufficientRemoteSpaceException -> UploadDeferredForSpaceException(HydrationError.SpaceDeferred.REMOTE_SPACE_TOKEN, e)
        else -> null
    }

/** Whether the upload refusal recorded on the row (`<mtime>|<size>|<retry at>|<reason>`) is a space deferral. */
internal fun StateDatabase.PendingUploadRow.holdsSpaceDeferral(): Boolean =
    uploadRefusal?.split('|', limit = 4)?.getOrNull(3)?.let { HydrationError.SpaceDeferred.parse(it) } != null

// The hold of a full remote drive is armed by the daemon through the pause gate and only read here.

/** The hold of a full remote drive is in force: the gate is paused with [PauseGate.QUOTA_HOLD_REASON]. */
internal val HydrationImpl.quotaHoldActive: Boolean
    get() = pause.current?.reason == PauseGate.QUOTA_HOLD_REASON

/** The refusal recorded on [path] is the account's storage having no room for these bytes (`remote_space`). */
internal fun HydrationImpl.holdsRemoteSpaceDeferral(path: String): Boolean =
    runCatching { stateDb.uploadRefusal(path) }.getOrNull()?.split('|', limit = 4)?.getOrNull(3) ==
        HydrationError.SpaceDeferred.REMOTE_SPACE_TOKEN
