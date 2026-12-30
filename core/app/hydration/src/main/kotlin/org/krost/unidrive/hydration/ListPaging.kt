package org.krost.unidrive.hydration

import org.krost.unidrive.sync.PathNormalizer
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.StandardCharsets
import java.util.Base64

/** The entries of a folder a page needs: the first [atMost] in path order (String order) after the path [after], null from the start. */
data class ListWindow(
    val after: String?,
    val atMost: Int,
)

/**
 * `hydration.list` one page at a time (gkrost/unidrive-cli#445 item 14; ipc-write-protocol.md, `hydration.list_paging`).
 * A request that names neither `limit` nor `cursor` (or names them null) is not paged: [of] is null and the reply is the
 * whole folder, as before. A paged request is answered with the entries in path order (String order, UTF-16 code units)
 * after the cursor's path, at most `limit` of them, and `next_cursor` while more follow.
 *
 * Keyset on path: every page lists the folder afresh and keeps the entries whose path sorts after the last path the
 * previous page answered. A row created or deleted between two pages moves no other row from one page to another, so an
 * unchanged row is answered exactly once; a row created before the cursor's path is not answered (it is in the next
 * listing), one after it is. The paths of one listing are unique (live state rows have a unique index on path, a view
 * names its entries apart with `ViewNames.assign`), and the filter relies on it: two entries of one path would be
 * dropped at a page boundary.
 *
 * The cursor is opaque to a client: base64url of the format version, the folder it pages and the last path answered. A
 * cursor that does not decode, of another version, or of another folder is refused with [INVALID_CURSOR] before the
 * folder is listed.
 */
internal sealed interface ListPaging {
    data class Refused(val token: String) : ListPaging

    class Page(
        private val folder: String,
        private val after: String?,
        private val limit: Int,
    ) : ListPaging {
        // One more than the page, to know whether another follows.
        val window get() = ListWindow(after, limit + 1)

        fun reply(r: ListResult.Ok): String {
            val rest = r.entries.sortedBy { it.path }.let { all -> if (after == null) all else all.filter { it.path > after } }
            val page = rest.take(limit)
            val next = if (rest.size > limit) encodeCursor(folder, page.last().path) else null
            return serialiseListEntries(page, r.complete, r.listedAtMs, next)
        }
    }

    companion object {
        const val DEFAULT_LIMIT = 1000
        const val MAX_LIMIT = 10_000
        const val INVALID_CURSOR = "invalid_cursor"
        const val INVALID_LIMIT = "invalid_limit"
        private const val CURSOR_VERSION = "1"
        private const val SEPARATOR = '\u0000' // a logical path holds no control character

        /** The paging [request] asks for on the folder [prefix] (already validated); null for an unpaged request. */
        fun of(
            request: HydrationRequest,
            prefix: String,
        ): ListPaging? {
            val limitGiven = request.given("limit")
            val cursorGiven = request.given("cursor")
            if (!limitGiven && !cursorGiven) return null
            val limit = if (limitGiven) request.count("limit", DEFAULT_LIMIT, 1..MAX_LIMIT) ?: return Refused(INVALID_LIMIT) else DEFAULT_LIMIT
            val folder = folderKey(prefix)
            val after =
                if (cursorGiven) {
                    request.string("cursor")?.let { decodeCursor(it, folder) } ?: return Refused(INVALID_CURSOR)
                } else {
                    null
                }
            return Page(folder, after, limit)
        }

        // "/" and "" are the root, a trailing slash names the same folder, either Unicode spelling the same folder.
        private fun folderKey(prefix: String): String = PathNormalizer.nfc(prefix.trimEnd('/'))

        internal fun encodeCursor(
            folder: String,
            lastPath: String,
        ): String =
            Base64.getUrlEncoder().withoutPadding()
                .encodeToString("$CURSOR_VERSION$SEPARATOR$folder$SEPARATOR$lastPath".toByteArray(StandardCharsets.UTF_8))

        // The last path answered, or null for a cursor this folder did not hand out.
        private fun decodeCursor(
            cursor: String,
            folder: String,
        ): String? {
            val bytes =
                try {
                    Base64.getUrlDecoder().decode(cursor)
                } catch (_: IllegalArgumentException) {
                    return null
                }
            val text =
                try {
                    StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString()
                } catch (_: CharacterCodingException) {
                    return null
                }
            val parts = text.split(SEPARATOR)
            return parts.takeIf { it.size == 3 && it[0] == CURSOR_VERSION && it[1] == folder && it[2].isNotEmpty() }?.get(2)
        }
    }
}
