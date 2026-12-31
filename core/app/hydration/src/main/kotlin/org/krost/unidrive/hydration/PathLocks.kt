package org.krost.unidrive.hydration

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * One [Mutex] per path, in the map only while held or waited for, so paths do not accumulate over the daemon's life. The
 * user count changes under the map's monitor, so an arriving caller never gets a removed entry. One monitor instead of
 * a concurrent map: each section is a lookup and a counter, and it is never held while a mutex is acquired.
 */
internal class PathLocks {
    @PublishedApi
    internal class Entry {
        val mutex = Mutex()

        // Guarded by [entries]' monitor.
        var users = 0
    }

    @PublishedApi
    internal val entries = HashMap<String, Entry>()

    @PublishedApi
    internal fun enter(key: String): Entry =
        synchronized(entries) {
            entries.getOrPut(key) { Entry() }.also { it.users++ }
        }

    @PublishedApi
    internal fun leave(
        key: String,
        entry: Entry,
    ) {
        synchronized(entries) {
            if (--entry.users == 0) entries.remove(key)
        }
    }

    /** Holding the lock of [key]. */
    suspend inline fun <T> withLock(
        key: String,
        block: () -> T,
    ): T {
        val entry = enter(key)
        try {
            return entry.mutex.withLock { block() }
        } finally {
            leave(key, entry)
        }
    }

    /** Paths held or waited for. */
    val size: Int get() = synchronized(entries) { entries.size }
}
