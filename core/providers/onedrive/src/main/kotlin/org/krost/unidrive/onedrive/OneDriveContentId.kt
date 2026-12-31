package org.krost.unidrive.onedrive

import org.krost.unidrive.onedrive.model.FileHashes

/**
 * The name of a OneDrive file's bytes ([org.krost.unidrive.CloudItem.contentId]): the content hash in `file.hashes`, tagged
 * with its algorithm, and the size. A rename or move changes the item's `lastModifiedDateTime` and `eTag` (observed live),
 * and the engine's listings carry no `cTag`, so only a content hash stays the same for the same bytes.
 *
 * The order is that of `CloudItem.hash` (quickXor, sha256), then sha1, which a personal drive adds. Null when Graph gives
 * none (a draft or unfinished item): the engine then judges the row by hash, version and size. A later listing with another
 * algorithm reads as other bytes: that can cost a download and never serves old bytes.
 */
internal fun oneDriveContentId(
    hashes: FileHashes?,
    size: Long,
): String? {
    if (hashes == null) return null
    val named =
        hashes.quickXorHash.usable()?.let { "quickxor:$it" }
            ?: hashes.sha256Hash.usable()?.let { "sha256:$it" }
            ?: hashes.sha1Hash.usable()?.let { "sha1:$it" }
            ?: return null
    return "$named|$size"
}

private fun String?.usable(): String? = this?.takeIf { it.isNotBlank() }
