package org.krost.unidrive.hydration

import org.krost.unidrive.CloudItem
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.engine.Transfers
import org.krost.unidrive.sync.model.SyncEntry

/**
 * A hydration of the version this machine uploaded must bring the bytes sent ([Transfers.uploadDigestRefusal]); an item
 * read by another id gets no check. Called before the swap, so a refusal leaves cache copy and row as they are.
 */
internal fun MountEngine.refuseUnlessUploadedBytes(
    path: String,
    entry: SyncEntry,
    item: CloudItem,
    fetched: MountEngine.Fetched,
    algorithm: HashAlgorithm?,
) {
    if (fetched.liveItem != null) return
    val readKey = Transfers.readVersionKey(item, fetched.receipt)
    val refusal = Transfers.uploadDigestRefusal(path, entry.uploadDigest, readKey, fetched.receipt, algorithm) ?: return
    throw remembered(path, entry, refusal, untilVersionChanges = true)
}
