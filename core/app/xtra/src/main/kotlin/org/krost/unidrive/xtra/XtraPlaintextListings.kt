package org.krost.unidrive.xtra

import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ScanContext
import org.krost.unidrive.TrashItem
import org.krost.unidrive.map

/**
 * The listing half of the X-tra layer: every item this decorator hands up answers the plaintext size. The provider
 * lists header plus sealed content, but the engines hold a listing's size against the bytes a download writes (the
 * mount's size confirmation, the mirror's completeness check, the warm-cache match, the incomplete-hydration guard),
 * and those are plaintext. [XtraEncryptionStrategy.plaintextSizeOf] inverts the overhead; a size no well-formed file
 * could have goes through unchanged and its download fails closed on the header.
 *
 * A listing carries no header, so a file of another algorithm than [strategy]'s is sized wrongly until the profile
 * names its algorithm again; its download is refused anyway ([XtraAlgorithmMismatchException]). The content half lives
 * in [XtraEncryptedProvider]; the CLI wires this decorator below the cipher.
 */
class XtraPlaintextListings(
    private val inner: CloudProvider,
    private val strategy: XtraEncryptionStrategy,
) : CloudProvider by inner {
    override suspend fun listChildren(path: String): List<CloudItem> = inner.listChildren(path).map { it.plaintextSized(strategy) }

    override suspend fun getMetadata(path: String): CloudItem = inner.getMetadata(path).plaintextSized(strategy)

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((Int) -> Unit)?,
        scanContext: ScanContext?,
    ): DeltaPage =
        inner.delta(cursor, onPageProgress, scanContext).let { page ->
            page.copy(items = page.items.map { it.plaintextSized(strategy) })
        }

    override suspend fun deltaWithShared(cursor: String?): CapabilityResult<DeltaPage> =
        when (val result = inner.deltaWithShared(cursor)) {
            is CapabilityResult.Success ->
                CapabilityResult.Success(result.value.copy(items = result.value.items.map { it.plaintextSized(strategy) }))
            is CapabilityResult.Unsupported -> result
        }

    override suspend fun deltaFromLatest(scanContext: ScanContext?): CapabilityResult<DeltaPage> =
        when (val result = inner.deltaFromLatest(scanContext)) {
            is CapabilityResult.Success ->
                CapabilityResult.Success(result.value.copy(items = result.value.items.map { it.plaintextSized(strategy) }))
            is CapabilityResult.Unsupported -> result
        }

    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem = inner.move(fromPath, toPath, ifMatchETag).plaintextSized(strategy)

    override suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem = inner.moveById(remoteId, fromPath, toPath, ifMatchETag).plaintextSized(strategy)

    override suspend fun listTrash(): CapabilityResult<List<TrashItem>> = inner.listTrash().map { items -> items.map { it.plaintextSizedTrash(strategy) } }

    override suspend fun listVersions(
        remotePath: String,
        remoteId: String?,
    ): CapabilityResult<List<org.krost.unidrive.RemoteVersion>> =
        inner.listVersions(remotePath, remoteId).map { versions -> versions.map { v -> v.copy(size = v.size?.let { strategy.plaintextSizeOf(it) ?: it }) } }
}

// The plaintext size (see the class KDoc); a folder and a size no well-formed file could have go through unchanged.
internal fun CloudItem.plaintextSized(strategy: XtraEncryptionStrategy): CloudItem =
    strategy.plaintextSizeOf(size)?.let { copy(size = it) } ?: this

internal fun TrashItem.plaintextSizedTrash(strategy: XtraEncryptionStrategy): TrashItem {
    val size = sizeBytes ?: return this
    if (isFolder) return this
    return copy(sizeBytes = strategy.plaintextSizeOf(size) ?: size)
}
