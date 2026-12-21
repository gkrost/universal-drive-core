package org.krost.unidrive.dropbox

import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import org.krost.unidrive.CloudItem
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * Turns Dropbox metadata into [CloudItem]s. Paths are case-insensitive: `path_lower` is the key, and `path_display`
 * has the right case only in its last component, so an item's display path is its parent's (if seen) plus its `name`.
 *
 * A deleted entry carries an empty id on purpose: a deletion means "nothing is at this path now" and the engine pairs
 * it by path; a remembered id could name an item since replaced there. The exception is one delta walk (a list_folder
 * and its continues): an item created and deleted within it gets the id seen earlier in the walk, so the engine reads
 * the two as one item instead of a gone file next to a live one.
 */
internal class DropboxItems {
    private val displayByLower = ConcurrentHashMap<String, String>()

    private val walkIds = ConcurrentHashMap<String, String>()

    fun beginWalk() = walkIds.clear()

    fun endWalk() = walkIds.clear()

    val walkSize: Int get() = walkIds.size

    /** [inWalk]: a delta page's entry, whose id and deletion go through the walk's map; a probe or a write never does. */
    fun toCloudItem(
        meta: JsonObject,
        inWalk: Boolean = false,
    ): CloudItem {
        val tag = meta.str(".tag") ?: "file"
        val name = meta.str("name") ?: ""
        val lower = meta.str("path_lower") ?: ""
        val path = displayPath(lower, name, meta.str("path_display"))
        if (tag == "deleted") {
            displayByLower.remove(lower)
            val seen = if (inWalk) walkIds.remove(lower) else null
            return CloudItem(seen ?: "", name, path, 0, isFolder = false, modified = null, created = null, hash = null, mimeType = null, deleted = true)
        }
        val id = meta.str("id") ?: ""
        if (lower.isNotEmpty()) {
            if (inWalk && id.isNotEmpty()) walkIds[lower] = id
            if (tag == "folder") displayByLower[lower] = path
        }
        return if (tag == "folder") {
            CloudItem(id, name, path, 0, isFolder = true, modified = null, created = null, hash = null, mimeType = null, parentId = null)
        } else {
            CloudItem(
                id = id,
                name = name,
                path = path,
                size = meta["size"]?.jsonPrimitive?.longOrNull ?: 0,
                isFolder = false,
                // client_modified is the mtime the uploader gave; server_modified is when Dropbox received it.
                modified = (meta.str("client_modified") ?: meta.str("server_modified"))?.let(::parseInstant),
                created = null,
                hash = meta.str("content_hash"),
                mimeType = null,
            )
        }
    }

    /** The version token Dropbox's conditional writes take. */
    fun rev(meta: JsonObject): String? = meta.str("rev")

    fun contentHash(meta: JsonObject): String? = meta.str("content_hash")

    fun isFolder(meta: JsonObject): Boolean = meta.str(".tag") == "folder"

    private fun displayPath(
        lower: String,
        name: String,
        display: String?,
    ): String {
        if (lower.isEmpty()) return display?.ifEmpty { "/" } ?: "/"
        val parentLower = lower.substringBeforeLast('/', "")
        val parentDisplay = if (parentLower.isEmpty()) "" else displayByLower[parentLower]
        return when {
            parentDisplay != null && name.isNotEmpty() -> "$parentDisplay/$name"
            display != null -> display
            else -> lower
        }
    }

    private fun JsonObject.str(key: String): String? = this[key]?.jsonPrimitive?.contentOrNull

    private fun parseInstant(text: String): Instant? = runCatching { Instant.parse(text) }.getOrNull()

    companion object {
        /** The API's form of an engine path: the root is the empty string, every other path starts with `/` and has no trailing `/`. */
        fun apiPath(path: String): String {
            val trimmed = path.trim('/')
            return if (trimmed.isEmpty()) "" else "/$trimmed"
        }

        /** Names the API refuses with `disallowed_name` (the desktop client's ignore list): Office lock/temp files, Windows and macOS system files. */
        fun isIgnoredName(name: String): Boolean {
            val lower = name.lowercase()
            return lower.startsWith("~$") ||
                lower.startsWith(".~") ||
                (lower.startsWith("~") && lower.endsWith(".tmp")) ||
                lower in IGNORED_NAMES
        }

        private val IGNORED_NAMES = setOf("desktop.ini", "thumbs.db", ".ds_store", "icon\r", ".dropbox", ".dropbox.attr")
    }
}
