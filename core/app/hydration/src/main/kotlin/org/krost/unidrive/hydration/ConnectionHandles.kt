package org.krost.unidrive.hydration

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentMap

/** Admission includes unfinished opens. No lock is held during IO. */
internal class ConnectionHandles(private val limit: Int = 1024) {
    val paths = ConcurrentHashMap<String, ConcurrentMap<String, String>>()
    private val renamed = RenamedHandles()
    internal val renamedCount: Int @Synchronized get() = renamed.size
    private val pending = mutableMapOf<String, MutableMap<String, Int>>()
    private val reads = mutableSetOf<Pair<String, String>>()
    private val ambiguous = mutableSetOf<String>()

    suspend fun <T> admit(connection: String, id: String?, refused: (HydrationError) -> T, open: suspend () -> T): T {
        if (id == null) return open()
        val reservations = synchronized(this) {
            val current = pending.getOrPut(connection) { mutableMapOf() }
            val held = paths[connection]
            if (id !in current && held?.containsKey(id) != true &&
                (held?.size ?: 0) + current.keys.count { held?.containsKey(it) != true } >= limit
            ) {
                if (current.isEmpty()) pending.remove(connection)
                return refused(HydrationError.TooManyHandles)
            }
            current[id] = (current[id] ?: 0) + 1
            current
        }
        try {
            return open()
        } finally {
            synchronized(this) {
                val left = reservations.getValue(id) - 1
                if (left == 0) reservations.remove(id) else reservations[id] = left
                if (reservations.isEmpty() && pending[connection] === reservations) pending.remove(connection)
            }
        }
    }

    @Synchronized
    fun register(connection: String, id: String, path: String, read: Boolean = false) {
        if (pending[connection]?.containsKey(id) != true) return // disconnected during IO
        val held = paths.computeIfAbsent(connection) { ConcurrentHashMap() }
        val wasOpen = held.put(id, path) != null
        renamed.registered(connection, id, path)
        val key = connection to id
        if (!read) reads.remove(key) else if (!wasOpen) reads.add(key)
        if (paths.any { (other, entries) -> other != connection && entries.containsKey(id) }) ambiguous.add(id)
    }

    @Synchronized
    fun hasWrite(connection: String, id: String, path: String): Boolean =
        paths[connection]?.get(id) == path && (connection to id) !in reads

    @Synchronized
    fun isOpen(path: String): Boolean =
        renamed.isLeaving(path) || paths.any { (connection, held) -> held.any { (id, opened) -> renamed.nameOf(connection, id, opened) == path } }

    /** The files of the open handles, under their names now; not a copy whose row went on without it. */
    @Synchronized
    fun openPaths(): Set<String> =
        paths.flatMapTo(HashSet()) { (connection, held) ->
            held.filterKeys { !renamed.followsCopyOnly(connection, it) }.map { (id, opened) -> renamed.nameOf(connection, id, opened) }
        }

    @Synchronized
    fun resolve(connection: String, id: String, path: String): String? {
        val owner = ownerOf(connection, id) ?: return path
        return renamed.resolve(owner, id, path)
    }

    /** Runs the [move] of a cache copy or tree; the handles at or below [from] follow it, unless it answers false or throws. */
    fun following(from: String, to: String, move: () -> Boolean): Boolean {
        val handles = synchronized(this) { renamed.Move(from, to, paths) }
        var end = handles::undo
        try {
            return move().also { end = if (it) handles::arrived else handles::stayed }
        } finally {
            synchronized(this) { end() }
        }
    }

    private fun ownerOf(connection: String, id: String): String? =
        when {
            paths[connection]?.containsKey(id) == true -> connection
            id in ambiguous -> null
            else -> paths.entries.singleOrNull { it.value.containsKey(id) }?.key
        }

    @Synchronized
    fun close(connection: String, id: String, ownReadOnly: Boolean): String? {
        if (ownReadOnly && (connection to id) !in reads) return null
        val owner = ownerOf(connection, id)?.takeIf { it == connection || !ownReadOnly } ?: return null
        reads.remove(owner to id)
        val path = paths[owner]?.remove(id)?.let { renamed.forget(owner, id) ?: it }
        if (paths.values.none { it.containsKey(id) }) ambiguous.remove(id)
        return path
    }

    @Synchronized
    fun disconnect(connection: String): Map<String, String>? {
        pending.remove(connection)
        val held = paths.remove(connection) ?: return null
        for (id in held.keys) {
            reads.remove(connection to id)
            if (paths.values.none { it.containsKey(id) }) ambiguous.remove(id)
        }
        return held.mapValues { (id, opened) -> renamed.forget(connection, id) ?: opened }
    }
}
