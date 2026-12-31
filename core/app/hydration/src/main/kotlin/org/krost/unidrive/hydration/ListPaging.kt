package org.krost.unidrive.hydration

import org.krost.unidrive.sync.PathNormalizer
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.StandardCharsets
import java.util.Base64

/** The first [atMost] entries of a folder in String order after the path [after] (null: from the start). */
data class ListWindow(
    val after: String?,
    val atMost: Int,
)

/**
 * `hydration.list` paging (ipc-write-protocol.md, `hydration.list_paging`); [of] is null for an unpaged request.
 *
 * Keyset on path, so changes between pages move no other row. The filter relies on unique paths (a unique index on live
 * rows, `ViewNames.assign` in views): two entries of one path would be dropped at a page boundary.
 */
internal sealed interface ListPaging {
    data class Refused(val token: String) : ListPaging

    class Page(
        private val folder: String,
        private val after: String?,
        private val limit: Int,
    ) : ListPaging {
        val window get() = ListWindow(after, atMost = limit + 1) // one more tells whether a page follows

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

        /** [prefix] is validated; null for an unpaged request. */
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

        // "/" and "" are the root; a trailing slash or other Unicode spelling is the same folder.
        private fun folderKey(prefix: String): String = PathNormalizer.nfc(prefix.trimEnd('/'))

        internal fun encodeCursor(
            folder: String,
            lastPath: String,
        ): String =
            Base64.getUrlEncoder().withoutPadding()
                .encodeToString("$CURSOR_VERSION$SEPARATOR$folder$SEPARATOR$lastPath".toByteArray(StandardCharsets.UTF_8))

        // Null for a cursor this folder did not hand out.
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
