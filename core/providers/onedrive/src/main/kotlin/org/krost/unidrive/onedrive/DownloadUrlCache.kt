package org.krost.unidrive.onedrive

import org.krost.unidrive.onedrive.model.DriveItem

/**
 * In-memory LRU/TTL cache of item id to a [DriveItem] with a pre-authenticated `@microsoft.graph.downloadUrl`.
 *
 * Measured on a OneDrive Personal drive: children listings include these URLs, delta pages do not.
 * Delta items mark their file as pending, and [claimSiblings] batches them (20 per `$batch`) ahead of downloads.
 * Every listing, delta item, and live read bumps the id's observation stamp; stale publications are dropped.
 */
@Suppress("TooManyFunctions")
class DownloadUrlCache(
    private val clockMillis: () -> Long,
    private val ttlMs: Long = DEFAULT_TTL_MS,
    private val capacity: Int = DEFAULT_CAPACITY,
) {
    /** [revision] is the observation stamp a later publication must match; freshness runs from [readAtMs]. */
    class HeldEntry(val item: DriveItem, val revision: Long, val readAtMs: Long)

    class PendingClaim(val id: String, val revision: Long)

    private class Entry(val item: DriveItem, val readAtMs: Long, var prefetchedUnused: Boolean)

    private val lock = Any()

    private val entries =
        object : LinkedHashMap<String, Entry>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Entry>?): Boolean {
                if (size <= capacity) return false
                if (eldest?.value?.prefetchedUnused == true) prefetchedUnused--
                return true
            }
        }

    // Evicting a stamp only makes a later publication look stale (the safe side).
    private val observed =
        object : LinkedHashMap<String, Long>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?): Boolean = size > capacity
        }
    private var stamp = 0L

    private val parentOf =
        object : LinkedHashMap<String, String>(16, 0.75f, false) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean {
                if (size <= capacity) return false
                eldest?.let { dropFromParentIndex(it.key, it.value) }
                return true
            }
        }
    private val siblings = HashMap<String, LinkedHashSet<String>>()

    private var prefetchedUnused = 0

    private var reservedPending = 0

    private fun DriveItem.hasUrl() = downloadUrl != null && !isFolder && removed == null && deleted == null

    private fun DriveItem.isLiveFile() = isFile && removed == null && deleted == null

    private fun dropFromParentIndex(
        id: String,
        parent: String,
    ) {
        siblings[parent]?.let {
            it.remove(id)
            if (it.isEmpty()) siblings.remove(parent)
        }
    }

    private fun forgetPending(id: String) {
        parentOf.remove(id)?.let { dropFromParentIndex(id, it) }
    }

    private fun dropEntry(id: String) {
        entries.remove(id)?.let { if (it.prefetchedUnused) prefetchedUnused-- }
    }

    private fun observe(id: String): Long = stamp.also { observed[id] = stamp++ }

    private fun revisionOf(id: String): Long = observed[id] ?: 0L

    fun revision(id: String): Long = synchronized(lock) { revisionOf(id) }

    /** Records a listing or delta page, bumping every item's observation stamp. */
    fun remember(items: List<DriveItem>) {
        val now = clockMillis()
        synchronized(lock) {
            for (item in items) {
                forgetPending(item.id)
                dropEntry(item.id)
                observe(item.id)
                when {
                    item.hasUrl() -> entries[item.id] = Entry(item, now, false)
                    item.isLiveFile() && item.parentReference?.id != null -> {
                        val parent = item.parentReference.id
                        parentOf[item.id] = parent
                        siblings.getOrPut(parent) { LinkedHashSet() }.add(item.id)
                    }
                }
            }
        }
    }

    /** Publishes batch or live-read items whose observation stamp still matches [expected]. */
    fun put(
        items: List<DriveItem>,
        expected: Map<String, Long>,
        prefetched: Boolean = false,
    ): Map<String, HeldEntry> =
        synchronized(lock) {
            val now = clockMillis()
            val published = HashMap<String, HeldEntry>()
            for (item in items) {
                val expect = expected[item.id] ?: continue
                if (revisionOf(item.id) != expect) continue
                forgetPending(item.id)
                dropEntry(item.id)
                if (item.hasUrl()) {
                    val revision = observe(item.id)
                    entries[item.id] = Entry(item, now, prefetched)
                    if (prefetched) prefetchedUnused++
                    published[item.id] = HeldEntry(item, revision, now)
                }
            }
            if (prefetched) reservedPending = (reservedPending - expected.size).coerceAtLeast(0)
            published
        }

    fun putBack(held: HeldEntry) {
        synchronized(lock) {
            if (revisionOf(held.item.id) != held.revision) return
            dropEntry(held.item.id)
            entries[held.item.id] = Entry(held.item, held.readAtMs, false)
        }
    }

    fun fresh(id: String): HeldEntry? =
        synchronized(lock) {
            val entry = entries[id] ?: return null
            if (clockMillis() - entry.readAtMs >= ttlMs) {
                dropEntry(id)
                return null
            }
            if (entry.prefetchedUnused) {
                entry.prefetchedUnused = false
                prefetchedUnused--
            }
            HeldEntry(entry.item, revisionOf(id), entry.readAtMs)
        }

    fun supersede(id: String): Long = synchronized(lock) { observe(id) }

    fun forget(id: String) = synchronized(lock) { dropEntry(id) }

    /** Drops any held URL and bumps the stamp so an in-flight read cannot restore old bytes. */
    fun invalidate(id: String) =
        synchronized(lock) {
            forgetPending(id)
            dropEntry(id)
            observe(id)
        }

    fun markRead(id: String) = synchronized(lock) { forgetPending(id) }

    fun pendingParent(id: String): String? = synchronized(lock) { parentOf[id] }

    /** Claims up to [max] pending ids in [parent] (excluding [except]) within the [aheadMax] read-ahead budget. */
    fun claimSiblings(
        parent: String,
        except: String,
        max: Int,
        aheadMax: Int,
        minBatch: Int = 1,
    ): List<PendingClaim> =
        synchronized(lock) {
            forgetPending(except)
            val group = siblings[parent] ?: return emptyList()
            if (aheadMax - prefetchedUnused - reservedPending < minBatch) pruneExpired()
            val room = aheadMax - prefetchedUnused - reservedPending
            if (room <= 0) return emptyList()
            val take = minOf(max, room)
            if (take < minBatch && group.size > take) return emptyList()
            val picked = group.take(take)
            reservedPending += picked.size
            picked.forEach { id ->
                parentOf.remove(id)?.let { dropFromParentIndex(id, it) }
            }
            picked.map { PendingClaim(it, revisionOf(it)) }
        }

    fun releaseClaims(claims: List<PendingClaim>) =
        synchronized(lock) {
            reservedPending = (reservedPending - claims.size).coerceAtLeast(0)
        }

    private fun pruneExpired() {
        val now = clockMillis()
        entries.keys.toList().forEach { id ->
            entries[id]?.let { if (now - it.readAtMs >= ttlMs) dropEntry(id) }
        }
    }

    companion object {
        const val DEFAULT_TTL_MS = 45L * 60 * 1000
        const val DEFAULT_CAPACITY = 20_000
    }
}
