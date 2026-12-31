package org.krost.unidrive.onedrive

import org.krost.unidrive.onedrive.model.DriveItem

/**
 * In memory: item id to an item that carries a pre-authenticated `@microsoft.graph.downloadUrl`, so a download with a fresh
 * entry skips `GET /items/{id}`.
 *
 * Measured on a OneDrive Personal drive (gkrost/unidrive-cli#417): a children listing carries these URLs, a delta page does NOT.
 * Delta items only mark their file as needing one, and [claimSiblings] hands those out to be fetched 20 per `$batch` ahead of
 * the downloads.
 *
 * Bounded in size (LRU) and age: the URL's token lasts about an hour. A download does not consume an entry.
 *
 * Every listing item, delta item and published live read bumps its id's observation stamp. A publication that names an older
 * stamp is dropped, so a download or batch that finishes late never puts an older version back. Reuse neither bumps the stamp
 * nor refreshes the fetch time.
 */
@Suppress("TooManyFunctions") // one small cache: each listing/claim/publish/borrow step is its own guarded operation
class DownloadUrlCache(
    private val clockMillis: () -> Long,
    private val ttlMs: Long = DEFAULT_TTL_MS,
    private val capacity: Int = DEFAULT_CAPACITY,
) {
    /** [revision] is the observation a later publication of this id must still match; freshness runs from [readAtMs]. */
    class HeldEntry(val item: DriveItem, val revision: Long, val readAtMs: Long)

    /** A pending id taken for a batch, with the observation ([revision]) that batch publishes against. */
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

    // Newest observation stamp per id. Losing one to eviction only makes a later publication look stale, the safe side.
    private val observed =
        object : LinkedHashMap<String, Long>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?): Boolean = size > capacity
        }
    private var stamp = 0L

    // Files a delta page named without a URL: id -> parent folder id, and the same grouped by parent in arrival order.
    private val parentOf =
        object : LinkedHashMap<String, String>(16, 0.75f, false) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean {
                if (size <= capacity) return false
                eldest?.let { dropFromParentIndex(it.key, it.value) }
                return true
            }
        }
    private val siblings = HashMap<String, LinkedHashSet<String>>()

    // Prefetched entries no download has used yet: the run-ahead half of the read-ahead budget.
    private var prefetchedUnused = 0

    // Claims a batch holds count against the read-ahead budget already.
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

    /**
     * Takes a listing page: an item with a URL is kept; a live file without one (every delta item) drops the older entry and is
     * noted as needing a URL; anything else is forgotten. Every item bumps its id's observation.
     */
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

    /**
     * Stores items a batch or live metadata GET brought. [expected] holds the stamps captured before the read: an id observed
     * anew meanwhile is left out, its newer pending mark preserved. [prefetched] items end the reservations of their claims,
     * published or not. Answers the entries held for the published ids.
     */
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
            // Every claim's reservation ends here; throttled and stale ones give the room back.
            if (prefetched) reservedPending = (reservedPending - expected.size).coerceAtLeast(0)
            published
        }

    /** Puts a downloaded item back after its transfer, with its original fetch time, unless a newer observation superseded it. */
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

    /** Retires any batch claim for [id] and answers the new stamp, which a direct read of the id publishes against. */
    fun supersede(id: String): Long = synchronized(lock) { observe(id) }

    fun forget(id: String) = synchronized(lock) { dropEntry(id) }

    /** A content mutation replaced the file: its held URL would serve the old bytes, and nothing in flight may put them back. */
    fun invalidate(id: String) =
        synchronized(lock) {
            forgetPending(id)
            dropEntry(id)
            observe(id)
        }

    /** [id] is being read by its own download: it needs no prefetch. */
    fun markRead(id: String) = synchronized(lock) { forgetPending(id) }

    fun pendingParent(id: String): String? = synchronized(lock) { parentOf[id] }

    /**
     * Up to [max] ids in [parent] that need a URL, without [except] (the caller reads that itself). They leave the pending set,
     * so two prefetches never ask for the same item, and reserve read-ahead room: unused entries plus unanswered claims stay
     * within [aheadMax]. Expired entries are dropped first, so run-ahead spent on one folder never blocks a later one.
     */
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
            // Swept only when a full batch does not fit: every call would cost a pass over the cache per download.
            if (aheadMax - prefetchedUnused - reservedPending < minBatch) pruneExpired()
            val room = aheadMax - prefetchedUnused - reservedPending
            if (room <= 0) return emptyList()
            val take = minOf(max, room)
            // Less than a full batch is sent only when it is all the folder has left.
            if (take < minBatch && group.size > take) return emptyList()
            val picked = group.take(take)
            reservedPending += picked.size
            picked.forEach { id ->
                parentOf.remove(id)?.let { dropFromParentIndex(id, it) }
            }
            picked.map { PendingClaim(it, revisionOf(it)) }
        }

    /** Gives back the reservations of claims no batch will answer. */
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
