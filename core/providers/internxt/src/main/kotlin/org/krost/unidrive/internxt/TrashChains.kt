package org.krost.unidrive.internxt

import org.krost.unidrive.internxt.InternxtProvider.Companion.isLive
import org.krost.unidrive.internxt.model.InternxtFolder

/**
 * Which items of a listing sit in the trash. Internxt trashes a folder and leaves what is in it: items below keep
 * reporting `EXISTS`, so a live listing carries them. A folder is **in the trash** when it or a folder above it is not
 * `EXISTS` (a trashed folder's meta answers 200 like a live one); an item when its parent folder is.
 * [trashedFolders] collects the non-live folders items hang below, which the trash namespace needs.
 */
internal class TrashChains(
    private val folderMap: Map<String, InternxtFolder>,
    private val rootUuid: String,
) {
    private val memo = HashMap<String, Boolean>()
    private val above = LinkedHashMap<String, InternxtFolder>()

        /** The non-live folders some asked item hangs below. */
    val trashedFolders: Collection<InternxtFolder> get() = above.values

        /** False for a folder this map does not hold. */
    fun contains(folderUuid: String?): Boolean {
        val chain = ArrayList<String>()
        val seen = HashSet<String>()
        var uuid = folderUuid
        var inTrash = false
        while (uuid != null && uuid != rootUuid) {
            val known = memo[uuid]
            if (known != null) {
                inTrash = known
                break
            }
            val folder = folderMap[uuid]
            // A parent chain that comes back to itself is damage; it is not walked twice.
            if (folder == null || !seen.add(uuid)) break
            chain.add(uuid)
            uuid = folder.parentUuid
        }
                // Top down: in the trash when not live or the one above is.
        for (member in chain.asReversed()) {
            val folder = folderMap.getValue(member)
            if (!folder.isLive()) {
                inTrash = true
                above.putIfAbsent(member, folder)
            }
            memo[member] = inTrash
        }
        return inTrash
    }
}
