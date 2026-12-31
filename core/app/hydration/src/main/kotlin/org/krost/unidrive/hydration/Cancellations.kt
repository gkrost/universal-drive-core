package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException

// A runCatching that caught the cancellation hands it on with this.
internal fun Throwable.rethrowIfCancellation() {
    if (this is CancellationException) throw this
}

// A provider without the permanent-delete capability is a typed refusal, not a failed delete.
internal fun permanentRefusalOrNull(e: Throwable): HydrationError? =
    if (e is PermanentDeleteUnsupported) HydrationError.PermanentUnsupported else null

internal class PermanentDeleteUnsupported(
    reason: String,
) : RuntimeException(reason)

internal fun org.krost.unidrive.CapabilityResult<Unit>.orPermanentRefusal() {
    if (this is org.krost.unidrive.CapabilityResult.Unsupported) throw PermanentDeleteUnsupported(reason)
}
