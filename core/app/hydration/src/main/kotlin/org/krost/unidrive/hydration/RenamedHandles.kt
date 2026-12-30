package org.krost.unidrive.hydration

private typealias Handle = Pair<String, String>

// #1754, #1759: where the file of a handle is now, once it was renamed while open. Guarded by the monitor of [ConnectionHandles].
internal class RenamedHandles {
    private class Entry(val now: String, val before: Set<String>, val rowGone: Boolean = false)

    private val entries = HashMap<Handle, Entry>()

    private val leaving = ArrayList<Set<String>>()

    val size: Int get() = entries.size

    fun nameOf(connection: String, id: String, opened: String): String = if (entries.isEmpty()) opened else entries[connection to id]?.now ?: opened

    fun followsCopyOnly(connection: String, id: String): Boolean = entries[connection to id]?.rowGone == true

    fun isLeaving(path: String): Boolean = leaving.any { path in it }

    fun forget(connection: String, id: String): String? = entries.remove(connection to id)?.now

    fun registered(connection: String, id: String, path: String) {
        if (entries[connection to id]?.let { it.now == path && !it.rowGone } != true) forget(connection, id)
    }

    /** The file the handle means by [path], a name it may have had before; null when the row went on without its copy. */
    fun resolve(connection: String, id: String, path: String): String? {
        val entry = entries[connection to id] ?: return path
        return if (path != entry.now && path !in entry.before) path else entry.now.takeUnless { entry.rowGone }
    }

    /** One move of the files of [open] at or below [from]. Until [arrived], [stayed] or [undo] both names are in use. */
    inner class Move(from: String, to: String, open: Map<String, Map<String, String>>) {
        private val old = HashMap<Handle, String>()
        private val known = HashMap<Handle, Entry?>()

        init {
            for ((connection, held) in open) {
                for ((id, opened) in held) {
                    val handle = connection to id
                    val entry = entries[handle]
                    val name = entry?.now ?: opened
                    if (entry?.rowGone == true || (name != from && !name.startsWith("$from/"))) continue
                    old[handle] = name
                    known[handle] = entry
                    entries[handle] = Entry(to + name.removePrefix(from), entry?.before.orEmpty() + name)
                }
            }
            leaving += names()
        }

        private fun names() = old.values.toSet()

        fun arrived() {
            leaving -= names()
        }

        fun stayed() {
            for ((handle, name) in old) entries.computeIfPresent(handle) { _, entry -> Entry(name, entry.before + entry.now, rowGone = true) }
            leaving -= names()
        }

        fun undo() {
            for ((handle, entry) in known) if (handle in entries) if (entry == null) entries.remove(handle) else entries[handle] = entry
            leaving -= names()
        }
    }
}
