package org.krost.unidrive.xtra

import java.util.concurrent.ConcurrentHashMap

interface XtraDirIdCache {
    fun get(cleartextDirPath: String): String?

    fun put(
        cleartextDirPath: String,
        dirId: String,
    )

    fun invalidateSubtree(cleartextDirPath: String)

    fun renameSubtree(
        oldPath: String,
        newPath: String,
    )
}

class InMemoryXtraDirIdCache : XtraDirIdCache {
    private val map = ConcurrentHashMap<String, String>()

    override fun get(cleartextDirPath: String): String? = map[normalizeDirPath(cleartextDirPath)]

    override fun put(
        cleartextDirPath: String,
        dirId: String,
    ) {
        map[normalizeDirPath(cleartextDirPath)] = dirId
    }

    override fun invalidateSubtree(cleartextDirPath: String) {
        val target = normalizeDirPath(cleartextDirPath)
        if (target == "/") {
            map.clear()
            return
        }
        val prefix = "$target/"
        map.keys.removeIf { it == target || it.startsWith(prefix) }
    }

    override fun renameSubtree(
        oldPath: String,
        newPath: String,
    ) {
        val src = normalizeDirPath(oldPath)
        val dst = normalizeDirPath(newPath)
        if (src == dst) return
        val prefix = "$src/"
        val moved =
            map.entries
                .filter { it.key == src || it.key.startsWith(prefix) }
                .associate { (k, v) -> (if (k == src) dst else dst + k.removePrefix(src)) to v }
        map.keys.removeIf { it == src || it.startsWith(prefix) }
        map.putAll(moved)
    }

    internal companion object {
        fun normalizeDirPath(path: String): String {
            val trimmed = path.trim().trimEnd('/')
            return if (trimmed.isEmpty()) "/" else if (trimmed.startsWith('/')) trimmed else "/$trimmed"
        }
    }
}
