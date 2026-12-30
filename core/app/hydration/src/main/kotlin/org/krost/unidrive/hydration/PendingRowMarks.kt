package org.krost.unidrive.hydration

import org.krost.unidrive.sync.PendingUploads
import org.krost.unidrive.sync.StateDatabase

internal fun StateDatabase.pendingUploadSplit(
    skips: (String) -> Boolean,
    hasCopy: ((String) -> Boolean)?,
): PendingUploads.Split {
    val rows = pendingUploadRows()
    val twins = rows.filter { it.nameBlock.refusesTwin() }.mapTo(HashSet()) { it.path }
    return PendingUploads.split(rows, { skips(it) || it in twins }, hasCopy)
}

internal fun StateDatabase.NameBlock?.refusesTwin(): Boolean = this?.reason == HydrationError.NAME_COLLIDES_TOKEN
