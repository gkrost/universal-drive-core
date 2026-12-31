package org.krost.unidrive.internxt

/**
 * Parent uuid and kind of items as listings named them, so a delete by id can refuse outside-drive items without a meta
 * round-trip (one call per deleted file instead of two). An item moved since keeps a stale parent; the refusal judges
 * trees of their own, not moves inside the drive. Least recently used past [capacity]; a trashed item is forgotten.
 */
internal class InternxtListedParents(
    private val capacity: Int = MAX_REMEMBERED,
) {
        // Access-ordered; guarded by its own monitor.
    private val parents =
        object : LinkedHashMap<String, ListedParent>(INITIAL_CAPACITY, LOAD_FACTOR, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, ListedParent>?) = size > capacity
        }

    operator fun get(uuid: String): ListedParent? = synchronized(parents) { parents[uuid] }

    fun remember(
        uuid: String,
        parentUuid: String?,
        isFolder: Boolean,
    ) {
        synchronized(parents) { parents[uuid] = ListedParent(parentUuid, isFolder) }
    }

    fun forget(uuid: String) {
        synchronized(parents) { parents.remove(uuid) }
    }

    internal fun size(): Int = synchronized(parents) { parents.size }

    companion object {
                // Room for a large account's tree (264k rows seen).
        internal const val MAX_REMEMBERED = 1 shl 19
        private const val INITIAL_CAPACITY = 1024
        private const val LOAD_FACTOR = 0.75f
    }
}

internal data class ListedParent(
    val parentUuid: String?,
    val isFolder: Boolean,
)
