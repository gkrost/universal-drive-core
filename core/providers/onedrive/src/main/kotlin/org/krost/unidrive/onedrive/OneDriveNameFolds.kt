package org.krost.unidrive.onedrive

import org.krost.unidrive.NameRefusedException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.onedrive.model.DriveItem
import java.text.Normalizer
import java.util.Locale
import org.krost.unidrive.io.LogPath

/**
 * Names OneDrive folds onto a single entry; creating one returns 409 `nameAlreadyExists`.
 * Fold rules (measured on OneDrive Personal):
 * - NFKC (`U+FB01` = `fi`)
 * - full case mapping down, up, down (`Straße` = `STRASSE` = `STRAẞE`, `ς` = `Σ`)
 * - drop zero-width/joiners (U+200B..U+200D, U+2060, U+FEFF) and variation selectors (U+FE00..U+FE0F, U+E0100..U+E01EF)
 *
 * Only consulted after a 409 to name the conflicting sibling ([OneDriveServerNames]).
 */
internal object OneDriveNameFolds {
    fun key(name: String): String {
        val kept = StringBuilder(name.length)
        Normalizer.normalize(name, Normalizer.Form.NFKC).codePoints().forEach { cp ->
            if (!ignorable(cp)) kept.appendCodePoint(cp)
        }
        return kept.toString().lowercase(Locale.ROOT).uppercase(Locale.ROOT).lowercase(Locale.ROOT)
    }

    private fun ignorable(cp: Int): Boolean =
        cp in 0x200B..0x200D || cp == 0x2060 || cp == 0xFEFF || cp in 0xFE00..0xFE0F || cp in 0xE0100..0xE01EF

    fun hasExact(name: String, siblings: List<String>): Boolean {
        val nfc = Normalizer.normalize(name, Normalizer.Form.NFC)
        return siblings.any { Normalizer.normalize(it, Normalizer.Form.NFC) == nfc }
    }

    /** Smallest sibling with the same fold key as [name], or null if none or an exact match exists. */
    fun foldedSibling(name: String, siblings: List<String>): String? {
        if (hasExact(name, siblings)) return null
        val mine = key(name)
        return siblings.filter { key(it) == mine }.minOrNull()
    }
}

private val foldLog = org.slf4j.LoggerFactory.getLogger(OneDriveNameFolds::class.java)

/**
 * Classifies a 409 `nameAlreadyExists`: returns null for an exact-name sibling, throws [NameRefusedException] (`similar_name`)
 * for a folded name, or throws retryable [ProviderException] if the listing fails or is empty.
 */
internal suspend fun GraphApiService.refuseFoldedName(
    path: String,
    refused: GraphApiException,
    list: (suspend () -> List<DriveItem>)? = null,
): Nothing? {
    val parent = path.substringBeforeLast('/', "").ifEmpty { "/" }
    val name = path.substringAfterLast('/')
    val names = listedNames(path, refused, list ?: { listChildren(parent) })
    if (names.isEmpty()) {
        throw ProviderException(
            "OneDrive answered 409 nameAlreadyExists for '$path' but its folder lists nothing: the item that conflicted is gone or not " +
                "listed yet, so this is no fold; not keeping a copy, the operation is retried",
            cause = refused,
            requestId = refused.requestId,
        )
    }
    if (OneDriveNameFolds.hasExact(name, names)) return null
    val sibling = OneDriveNameFolds.foldedSibling(name, names)
    if (sibling == null) {
        foldLog.warn(
            "OneDrive answered 409 for '{}' but the folder lists no sibling of that name and none the fold key matches; refusing it as " +
                "similar_name.",
            LogPath.of(path),
        )
        foldLog.debug(
            "OneDrive answered 409 for '{}' but the folder lists no sibling of that name and none the fold key matches; refusing it as " +
                "similar_name (other names there: {}).",
            path,
            names.take(20).joinToString(", ") { "'$it'" },
        )
    }
    throw NameRefusedException(
        "OneDrive treats the name of '$path' as identical to ${sibling?.let { "'$it'" } ?: "another item"} in the same folder and refuses it (409 nameAlreadyExists): ${refused.message}",
        reason = NameRefusedException.SIMILAR_NAME,
        sibling = sibling,
        cause = refused,
        requestId = refused.requestId,
    )
}

private suspend fun listedNames(
    path: String,
    refused: GraphApiException,
    list: suspend () -> List<DriveItem>,
): List<String> =
    try {
        list().mapNotNull { it.name }
    } catch (e: GraphApiException) {
        throw listingFailed(path, refused, e)
    } catch (e: java.io.IOException) {
        throw listingFailed(path, refused, e)
    }

private fun listingFailed(path: String, refused: GraphApiException, listing: Exception): ProviderException =
    ProviderException(
        "OneDrive answered 409 nameAlreadyExists for '$path' and the folder listing that tells a duplicate from a folded name failed " +
            "(${listing.message}); not keeping a copy, the upload is retried",
        cause = listing,
        requestId = refused.requestId,
        httpStatus = (listing as? GraphApiException)?.statusCode?.takeIf { it > 0 },
    )
