package org.krost.unidrive.onedrive

import org.krost.unidrive.NameRefusedException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.onedrive.model.DriveItem
import java.text.Normalizer
import java.util.Locale
import org.krost.unidrive.io.LogPath

/**
 * Names OneDrive judges as one although a local file system keeps them apart. A create of such a name answers 409
 * `nameAlreadyExists` "Name already exists", as a true duplicate does, and the keep-both `rename` would then land the file as
 * "<sibling> 1.ext"; the folded name is refused instead, naming the sibling.
 *
 * The fold key, from folds measured against a OneDrive Personal profile (2026-11-24, gkrost/unidrive-cli#950) and Graph's
 * case-insensitive names:
 *  - NFKC (`U+FB01` ligature fi = `fi`);
 *  - full case mapping down, up and down (`Straße` = `STRASSE` = `STRAẞE`, `ς` = `Σ`);
 *  - zero-width and joiner code points U+200B..U+200D, U+2060, U+FEFF dropped;
 *  - variation selectors U+FE00..U+FE0F and U+E0100..U+E01EF dropped (`U+2764` = `U+2764 U+FE0F`).
 *
 * The key never decides alone: it is consulted only after the drive answered 409, to name the sibling. The drive's full set of
 * folds is not documented ([OneDriveServerNames]).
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

    /** Whether a name of [siblings] is exactly [name] (NFC, case-sensitive): a true duplicate, not a fold. */
    fun hasExact(name: String, siblings: List<String>): Boolean {
        val nfc = Normalizer.normalize(name, Normalizer.Form.NFC)
        return siblings.any { Normalizer.normalize(it, Normalizer.Form.NFC) == nfc }
    }

    /**
     * The smallest sibling with the key of [name]. Null when there is none, and when a sibling bears exactly [name]: that is a
     * true duplicate, which keeps its own handling.
     */
    fun foldedSibling(name: String, siblings: List<String>): String? {
        if (hasExact(name, siblings)) return null
        val mine = key(name)
        return siblings.filter { key(it) == mine }.minOrNull()
    }
}

private val foldLog = org.slf4j.LoggerFactory.getLogger(OneDriveNameFolds::class.java)

/**
 * The drive answered a create or a rename 409. When the folder's listing ([list], by default the path's parent in the caller's
 * own drive) holds no sibling of exactly that name, the drive folded the name onto something: it is refused as `similar_name`,
 * naming the sibling the fold key matches, or none when the key does not know the fold. Never a silent " 1" copy. An exact-name
 * sibling returns null.
 *
 * A listing that fails or is EMPTY (the conflicting sibling is gone, or the listing lags) decides nothing: a retryable
 * [ProviderException], so a later attempt decides.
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
        // The path and the siblings' names go out hashed; the clear text stays at DEBUG.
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
