package org.krost.unidrive.hydration

// #1754: where the file of a handle is now, for the handles whose file was renamed since it was opened under the name
// [ConnectionHandles.paths] keeps. An entry goes with its handle. Guarded by the monitor of the [ConnectionHandles] that owns it.
internal class RenamedHandles {
    private val now = HashMap<Pair<String, String>, String>()

    val size: Int get() = now.size

    fun nameOf(connection: String, id: String, opened: String): String =
        if (now.isEmpty()) opened else now[connection to id] ?: opened

    fun forget(connection: String, id: String): String? = now.remove(connection to id)

    /** Answers what was known of the moved ones before, for [restore]. */
    fun move(from: String, to: String, open: Map<String, Map<String, String>>): Map<Pair<String, String>, String?> {
        val before = HashMap<Pair<String, String>, String?>()
        for ((connection, held) in open) {
            for ((id, opened) in held) {
                val name = nameOf(connection, id, opened)
                if (name != from && !name.startsWith("$from/")) continue
                before[connection to id] = now[connection to id]
                now[connection to id] = to + name.removePrefix(from)
            }
        }
        return before
    }

    fun restore(before: Map<Pair<String, String>, String?>) {
        for ((handle, name) in before) {
            if (handle in now) if (name == null) now.remove(handle) else now[handle] = name
        }
    }
}
