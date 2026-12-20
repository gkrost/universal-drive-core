package org.krost.unidrive.cli

import org.krost.unidrive.CapabilityResult

internal fun permanentDeleteUnsupported() =
    LifecycleError(
        "permanent_delete_unsupported",
        "the provider of this profile cannot delete for good (no permanent-delete capability); leave --permanent off",
    )

internal fun CapabilityResult<Unit>.orPermanentRefusal() {
    if (this is CapabilityResult.Unsupported) throw permanentDeleteUnsupported()
}
