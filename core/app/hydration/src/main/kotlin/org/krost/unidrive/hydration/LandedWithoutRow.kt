package org.krost.unidrive.hydration

import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider

/**
 * An item an upload created after its row was gone: the [item], the [remotePath] and the copy's (mtime, size) as sent
 * ([sent], null if unreadable).
 */
data class LandedWithoutRow(
    val item: CloudItem,
    val remotePath: String,
    val sent: Pair<Long, Long>?,
)

/**
 * [landed] as the cloud holds it now, if still the same item and bytes: a rename's move after the upload gave it a newer
 * write token, and a row left with the older one refuses its next edit as a conflict.
 */
internal suspend fun CloudProvider.currentIfSameBytes(
    landed: CloudItem,
    remotePath: String,
): CloudItem {
    val now = runCatching { getMetadata(remotePath) }.onFailure { it.rethrowIfCancellation() }.getOrNull() ?: return landed
    return now.takeIf { it.id == landed.id && it.size == landed.size && it.hash == landed.hash } ?: landed
}
