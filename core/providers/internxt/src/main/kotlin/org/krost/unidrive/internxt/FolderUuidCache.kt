package org.krost.unidrive.internxt

import java.util.concurrent.ConcurrentHashMap

/**
 * Process-local `(parentUuid, sanitizedName) -> uuid` of folders. A new folder does not show in its parent's listing for
 * about 1-3 s, so a mkdir cascade fails without the uuid the create returned; listings fill it too. No size bound;
 * entries are dropped when a folder is seen gone or changed.
 */
class FolderUuidCache {
    private val map = ConcurrentHashMap<Key, String>()

    fun put(
        parentUuid: String,
        sanitizedName: String,
        uuid: String,
    ) {
        map[Key(parentUuid, sanitizedName)] = uuid
    }

    fun get(
        parentUuid: String,
        sanitizedName: String,
    ): String? = map[Key(parentUuid, sanitizedName)]

        /** Drops one stale entry. */
    fun invalidate(parentUuid: String, sanitizedName: String) { map.remove(Key(parentUuid, sanitizedName)) }

        /** Drops every entry that resolves to [uuid], and those of the folders right below it: the folder is gone in the cloud. */
    fun invalidateFolder(uuid: String) {
        map.entries.removeIf { it.value == uuid || it.key.parentUuid == uuid }
    }

        /** [invalidateFolder] in one pass for the folders a change feed named (renamed, moved or trashed elsewhere). */
    fun invalidateFolders(uuids: Collection<String>) {
        if (uuids.isEmpty()) return
        val gone = uuids.toHashSet()
        map.entries.removeIf { it.value in gone || it.key.parentUuid in gone }
    }

        /** The folder at [segments] is gone: follows the cached walk (no request) and drops what it reaches. */
    fun invalidatePath(rootUuid: String, segments: List<String>) {
        var current = rootUuid
        for (segment in segments) current = get(current, segment) ?: return
        if (segments.isNotEmpty()) invalidateFolder(current)
    }

        /** For tests. */
    fun size(): Int = map.size

        /** For tests. */
    fun clear() = map.clear()

    private data class Key(
        val parentUuid: String,
        val sanitizedName: String,
    )
}
