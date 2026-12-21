package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.TrashItem
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.TrashListItem
import org.krost.unidrive.ipc.TrashListReply
import org.krost.unidrive.sync.PathNormalizer
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.StandardCharsets
import java.util.Base64

/**
 * The `trash.list` verb (gkrost/unidrive-cli#664): the items of the provider's own trash whose original path is `prefix` or
 * below it, one page at a time, so a client can offer to restore what it deleted from a folder. READ class: it changes nothing.
 *
 * - The request: `prefix` (optional string, an absolute folder or file path; `""` and `/` name the whole drive; absent lists
 *   every item, also those whose path the provider cannot name), `limit` (1..[MAX_LIMIT], default [DEFAULT_LIMIT]) and
 *   `cursor` (the `next_cursor` of the previous page of the same `prefix`).
 * - The match is by path segment: `/Docs` matches `/Docs` and `/Docs/a.txt`, never `/Docs2/a.txt`. Both sides are compared
 *   NFC-normalised. An item whose original path the provider cannot name is not listed for a prefix.
 * - The reply: `{"ok":true,"items":[{"id","name","is_folder","original_path","deleted_at_ms","size","parent_live"}],
 *   "total":N,"next_cursor":...}`; `total` counts every item under the prefix at this listing (contract level 34), so the
 *   first page tells a caller the `expected_count` of `trash.empty` without walking the rest. Items come in order of
 *   original path then id (keyset: a page lists the trash afresh and keeps what sorts after the cursor, so an item
 *   restored between two pages moves no other item). A member the provider does not report is
 *   null; `parent_live` is whether the folder the item came from is live (a restore lands only there). `id` is what
 *   `trash.restore` takes.
 * - Refusals: `unsupported` (the provider declares no [Capability.RemoteTrash]; `daemon.status` then does not list the
 *   capability), `invalid_prefix`, `invalid_limit`, `invalid_cursor`, `provider_error` with the redacted message.
 */
class TrashListRpcHandler(
    private val provider: CloudProvider,
    private val io: CoroutineDispatcher = Dispatchers.IO,
) {
    @Suppress("TooGenericExceptionCaught", "ReturnCount") // the provider's own code: whatever it throws is provider_error
    suspend fun handle(jsonRequest: String): String {
        if (Capability.RemoteTrash !in provider.capabilities()) return refusal("unsupported")
        val body = jsonRequest.asJsonObjectOrNull()
        val prefix = (member(body, "prefix")?.let { text(it)?.let(::prefixKey) ?: return refusal("invalid_prefix") })
        val limit =
            member(body, "limit")?.let { (it as? JsonPrimitive)?.takeIf { p -> !p.isString }?.content?.toIntOrNull()?.takeIf { n -> n in 1..MAX_LIMIT } ?: return refusal("invalid_limit") }
                ?: DEFAULT_LIMIT
        val after = member(body, "cursor")?.let { text(it)?.let { c -> decodeCursor(c, prefix) } ?: return refusal("invalid_cursor") }
        val items =
            try {
                withContext(io) {
                    val listed = provider.listTrash() as? CapabilityResult.Success ?: return@withContext null
                    provider.resolveTrashPaths(listed.value)
                } ?: return refusal("unsupported")
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val reason = e.message?.let(UrlRedaction::redact) ?: e.javaClass.simpleName
                return ErrorReply(error = IpcErrorTokens.ProviderError.token, message = reason).encode()
            }
        val order = compareBy<TrashItem>({ it.originalPath.orEmpty() }, { it.id })
        val matching = items.filter { prefix == null || matches(it.originalPath, prefix) }.sortedWith(order)
        val rest = if (after == null) matching else matching.filter { order.compare(it, after) > 0 }
        val page = rest.take(limit)
        return TrashListReply(
            items = page.map(::wire),
            total = matching.size,
            nextCursor = if (rest.size > limit) encodeCursor(prefix, page.last()) else null,
        ).encode()
    }

    private fun wire(item: TrashItem) =
        TrashListItem(item.id, item.name, item.isFolder, item.originalPath, item.deletedAtMs, item.sizeBytes, item.originalParentLive)

    companion object {
        /** The verb, and the `daemon.status` capability that says the daemon's provider can serve it. */
        const val VERB = "trash.list"
        const val DEFAULT_LIMIT = 200
        const val MAX_LIMIT = 1000
        private const val CURSOR_VERSION = "1"
        private const val SEPARATOR = '\u0000' // a logical path holds no control character

        private fun refusal(error: String) = ErrorReply(error = error).encode()

        // A member that is present and not null; an absent member and a null one both mean "not given".
        private fun member(
            body: JsonObject?,
            name: String,
        ) = body?.get(name)?.takeIf { it !is JsonNull }

        private fun text(element: kotlinx.serialization.json.JsonElement): String? = (element as? JsonPrimitive)?.takeIf { it.isString }?.content

        // "/" and "" name the whole drive (an empty key); a trailing slash names the same folder; a prefix is absolute.
        private fun prefixKey(prefix: String): String? = if (prefix.isEmpty() || prefix.startsWith('/')) PathNormalizer.nfc(prefix.trimEnd('/')) else null

        private fun matches(
            originalPath: String?,
            prefix: String,
        ): Boolean {
            val path = originalPath?.let(PathNormalizer::nfc) ?: return false
            return prefix.isEmpty() || path == prefix || path.startsWith("$prefix/")
        }

        private fun encodeCursor(
            prefix: String?,
            last: TrashItem,
        ): String =
            Base64.getUrlEncoder().withoutPadding()
                .encodeToString("$CURSOR_VERSION$SEPARATOR${prefix ?: "*"}$SEPARATOR${last.originalPath.orEmpty()}$SEPARATOR${last.id}".toByteArray(StandardCharsets.UTF_8))

        // The item (only its path and id are set) the previous page ended at, or null for a cursor this prefix did not hand out.
        private fun decodeCursor(
            cursor: String,
            prefix: String?,
        ): TrashItem? {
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
            if (parts.size != 4 || parts[0] != CURSOR_VERSION) return null
            if (parts[1] != (prefix ?: "*") || parts[3].isEmpty()) return null
            return TrashItem(id = parts[3], isFolder = false, name = "", originalPath = parts[2])
        }
    }
}
