package org.krost.unidrive.internxt

import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.withPermit
import org.krost.unidrive.CloudItem
import org.krost.unidrive.internxt.InternxtProvider.Companion.PER_FOLDER_REQUESTS_IN_FLIGHT
import org.krost.unidrive.internxt.InternxtProvider.Companion.sanitizeName
import org.krost.unidrive.internxt.InternxtProvider.Companion.toResumedFolder
import org.krost.unidrive.internxt.model.InternxtFile
import org.krost.unidrive.internxt.model.InternxtFolder
import java.util.concurrent.atomic.AtomicInteger

// The folder-path resolution of a listing or delta pass: a folder uuid to its absolute path.

// The path of a folder by walking [folderMap]: "" for [rootUuid], null when an ancestor is missing (a delta page can
// return a changed leaf without its unchanged ancestors). The caller must drop the item and report `complete=false`:
// rooting it at `/` produced about 84k duplicate `remote_id` rows.
internal fun buildFolderPath(
    uuid: String,
    folderMap: Map<String, InternxtFolder>,
    rootUuid: String,
): String? {
    if (uuid == rootUuid) return ""
    val folder = folderMap[uuid] ?: return null
    val parentPath: String =
        when (val parentUuid = folder.parentUuid) {
            null -> ""
            else -> buildFolderPath(parentUuid, folderMap, rootUuid) ?: return null
        }
    val name = sanitizeName(folder.plainName ?: folder.name ?: "")
    return "$parentPath/$name"
}

// [buildFolderPath] that fetches a missing ancestor and puts it into [folderMap]; else an unchanged remote repeats the
// same drop on every pass, the gather never completes and the engine suppresses deletes for ever. A folder is first
// looked up in [ancestors] (trashed folders the listing saw). One fetch per uuid per pass: a failed one is kept in
// [unfetchable]. Null as [buildFolderPath]: below a gone folder the item is unreachable ([goneAncestorOf]), else the
// pass stays incomplete.
internal suspend fun buildFolderPathFetching(
    uuid: String,
    folderMap: MutableMap<String, InternxtFolder>,
    rootUuid: String,
    unfetchable: MutableSet<String>,
    fetchFolder: suspend (String) -> InternxtFolder?,
    ancestors: Map<String, InternxtFolder> = emptyMap(),
): String? {
    if (uuid == rootUuid) return ""
    if (uuid in unfetchable) return null
    val folder =
        knownFolder(uuid, folderMap, ancestors) ?: run {
            val fetched = fetchFolder(uuid)
            if (fetched == null) {
                unfetchable.add(uuid)
                return null
            }
            folderMap[uuid] = fetched
            fetched
        }
    val parentPath: String =
        when (val parentUuid = folder.parentUuid) {
            null -> ""
            else ->
                buildFolderPathFetching(parentUuid, folderMap, rootUuid, unfetchable, fetchFolder, ancestors)
                    ?: return null
        }
    val name = sanitizeName(folder.plainName ?: folder.name ?: "")
    return "$parentPath/$name"
}

// The first unresolved folder above an item decides: returned when it is [gone] (404/410), so the item is
// unreachable; null when it may be over by the next pass, or nothing is unresolved.
internal fun goneAncestorOf(
    parentUuid: String?,
    folderMap: Map<String, InternxtFolder>,
    ancestors: Map<String, InternxtFolder>,
    rootUuid: String,
    unfetchable: Set<String>,
    gone: Set<String>,
): String? {
    var uuid = parentUuid
        // A cycle is damage; it is not walked twice.
    val seen = HashSet<String>()
    while (uuid != null && uuid != rootUuid && seen.add(uuid)) {
        if (uuid in unfetchable) return uuid.takeIf { it in gone }
        val folder = folderMap[uuid] ?: ancestors[uuid] ?: return null
        uuid = folder.parentUuid
    }
    return null
}

// The top of a tree of its own ([tops]) above [parentUuid]; null at the drive root or an unknown folder.
internal fun treeTopOf(
    parentUuid: String?,
    folderMap: Map<String, InternxtFolder>,
    rootUuid: String,
    tops: Set<String>,
): String? {
    var uuid = parentUuid
    val seen = HashSet<String>()
    while (uuid != null && uuid != rootUuid && seen.add(uuid)) {
        if (uuid in tops) return uuid
        uuid = folderMap[uuid]?.parentUuid
    }
    return null
}

// From what the listing holds: its folders, then the ancestor-only rows. Null when only a request can tell.
private fun knownFolder(
    uuid: String,
    folderMap: MutableMap<String, InternxtFolder>,
    ancestors: Map<String, InternxtFolder>,
): InternxtFolder? = folderMap[uuid] ?: ancestors[uuid]?.also { folderMap[uuid] = it }

// The folders above the delivered items that state.db tracks, as rows used in place of a request. What the pass knows
// ([folderMap], [ancestors]) wins. A row is taken only along an edge state.db confirms (the item is tracked under that
// very parent); an unconfirmed or moved edge means the folder is asked for, and stays out of the result even if another
// edge confirmed it, so a row never overrules the remote. A non-folder or untracked row ends the climb. Trashed folders
// are asked for too: a purged folder can leave re-delivered children with no new child to challenge its row.
internal fun trackedAncestorRows(
    files: Collection<InternxtFile>,
    folders: Collection<InternxtFolder>,
    folderMap: Map<String, InternxtFolder>,
    ancestors: Map<String, InternxtFolder>,
    rootUuid: String,
    tracked: (String) -> CloudItem?,
): Map<String, InternxtFolder> {
    val rows = HashMap<String, CloudItem?>()

    fun row(id: String): CloudItem? = if (id in rows) rows[id] else tracked(id).also { rows[id] = it }
    val found = LinkedHashMap<String, InternxtFolder>()
    val ask = HashSet<String>()
    val climbed = HashSet<String>()

    fun climb(
        item: String,
        parent: String?,
    ) {
        var below = item
        var uuid = parent
        while (uuid != null && uuid != rootUuid) {
            val certain = folderMap[uuid] ?: ancestors[uuid]
            val confirmed = certain != null || row(below)?.parentId == uuid
            if (!confirmed) ask.add(uuid)
            val folder =
                certain
                    ?: found[uuid].takeIf { confirmed }
                    ?: row(uuid)?.takeIf { confirmed && it.isFolder && !it.trashed }?.toResumedFolder()?.also { found[uuid] = it }
            if (folder == null || !climbed.add(uuid)) return
            below = uuid
            uuid = folder.parentUuid
        }
    }
    files.forEach { climb(it.uuid, it.folderUuid) }
    folders.forEach { climb(it.uuid, it.parentUuid) }
    found.keys.removeAll(ask)
    return found
}

/** Folders the listing did not return: from ancestor-only rows, by request, or not at all. */
internal class AncestorResolution(
    val fromRows: Int,
    val fetched: Int,
    val unfetchable: Int,
) {
    val needed: Int get() = fromRows + fetched + unfetchable
}

// Puts every folder on a path of the items, which the listing did not return, into [folderMap] before any path is built,
// at most [PER_FOLDER_REQUESTS_IN_FLIGHT] requests at once (one at a time was 949 requests in a row on a large drive).
// A fetched folder may hang below another missing one, so rounds repeat and the total grows.
internal suspend fun resolveAncestors(
    parents: Sequence<String?>,
    folderMap: MutableMap<String, InternxtFolder>,
    ancestors: Map<String, InternxtFolder>,
    rootUuid: String,
    unfetchable: MutableSet<String>,
    fetchFolder: suspend (String) -> InternxtFolder?,
    onProgress: ((done: Int, total: Int) -> Unit)? = null,
): AncestorResolution {
    val visited = HashSet<String>()
    val missing = LinkedHashSet<String>()
    var fromRows = 0

    fun climb(start: String?) {
        var uuid = start
        while (uuid != null && uuid != rootUuid && visited.add(uuid)) {
            val fromAncestors = uuid !in folderMap && uuid in ancestors
            val folder = knownFolder(uuid, folderMap, ancestors)
            if (folder == null) {
                if (uuid !in unfetchable) missing.add(uuid)
                return
            }
            if (fromAncestors) fromRows++
            uuid = folder.parentUuid
        }
    }
    parents.forEach(::climb)

    val permits = kotlinx.coroutines.sync.Semaphore(PER_FOLDER_REQUESTS_IN_FLIGHT)
    val done = AtomicInteger(0)
    val total = AtomicInteger(0)
    var fetched = 0
    var gone = 0
    while (missing.isNotEmpty()) {
        val round = missing.toList()
        missing.clear()
        total.addAndGet(round.size)
        onProgress?.invoke(done.get(), total.get())
        val answers =
            coroutineScope {
                round
                    .map { uuid ->
                        async {
                            val folder = permits.withPermit { fetchFolder(uuid) }
                            onProgress?.invoke(done.incrementAndGet(), total.get())
                            uuid to folder
                        }
                    }.awaitAll()
            }
        for ((uuid, folder) in answers) {
            if (folder == null) {
                unfetchable.add(uuid)
                gone++
            } else {
                folderMap[uuid] = folder
                fetched++
                climb(folder.parentUuid)
            }
        }
    }
    return AncestorResolution(fromRows = fromRows, fetched = fetched, unfetchable = gone)
}
