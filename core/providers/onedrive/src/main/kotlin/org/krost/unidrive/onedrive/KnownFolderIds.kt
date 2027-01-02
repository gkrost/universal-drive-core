package org.krost.unidrive.onedrive

import org.krost.unidrive.onedrive.model.DriveItem
import java.util.concurrent.ConcurrentHashMap

/** Path -> folder item id for folders whose id the provider observed (delta, listings, creates, lookups), so calls go by `/items/{id}/...` and folders OneDrive refuses by path stay usable (#1852). */
internal class KnownFolderIds {
    private val ids = ConcurrentHashMap<String, String>()

    operator fun get(path: String): String? = key(path)?.let { ids[it] }

    fun remember(
        path: String,
        item: DriveItem,
    ) {
        if (!item.isFolder || item.id.isBlank() || SharedItemId.isShared(item.id)) return
        val k = key(path) ?: return
        if (ids.size > MAX) ids.clear()
        ids.entries.filter { it.value == item.id && it.key != k }.map { it.key }.forEach(::forgetPath)
        ids[k] = item.id
    }

    fun forgetPath(path: String) {
        val k = key(path)
        if (k == null) {
            ids.clear()
            return
        }
        ids.remove(k)
        ids.keys.removeIf { it.startsWith("$k/") }
    }

    fun forgetId(id: String) {
        if (id.isBlank()) return
        ids.entries.filter { it.value == id }.map { it.key }.forEach(::forgetPath)
    }

    fun clear() = ids.clear()

    private fun key(path: String): String? = ("/" + path.trim('/')).takeIf { it != "/" }

    private companion object {
        const val MAX = 100_000
    }
}

internal suspend fun GraphApiService.listKnownChildren(
    path: String,
    ids: KnownFolderIds,
): List<DriveItem> {
    val folderId = ids[path]
    val items =
        if (folderId != null) {
            try {
                listChildrenById(folderId)
            } catch (e: GraphApiException) {
                if (e.statusCode != 404 || e.isPathIncompatibleWithSimilarName()) throw e
                ids.forgetPath(path)
                listChildren(path)
            }
        } else {
            listChildren(path)
        }
    val parentKey = "/" + path.trim('/')
    for (item in items) {
        val childName = item.name ?: continue
        if (item.isFolder) ids.remember(if (parentKey == "/") "/$childName" else "$parentKey/$childName", item)
    }
    return items
}
