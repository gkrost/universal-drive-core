package org.krost.unidrive.internxt

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.krost.unidrive.CloudItem
import org.krost.unidrive.internxt.model.InternxtFile
import org.krost.unidrive.internxt.model.InternxtFolder
import java.time.Instant

internal const val TREE_MARKER_STRATEGY: String = "tree"

// Staged rows record no strategy and survive a switch of it, so the tree walk tags its rows and resumes from those only.
// A folder row is [TREE_STAGED_TAG] while its own listing is outstanding, [TREE_DONE_TAG] once stored; a folder's
// listing, its children's rows and its done tag are one transaction, so a pending folder never has children staged. A
// file row carries the server's modification time string as the tag's suffix, for the version token.
internal const val TREE_STAGED_TAG: String = "tree-listing"
internal const val TREE_DONE_TAG: String = "tree-listing|done"
internal const val TREE_FILE_PREFIX: String = "tree-listing|"

internal fun treeFileTag(file: InternxtFile): String = stagedFileTag(TREE_FILE_PREFIX, file)

internal fun isTreeStaged(row: CloudItem): Boolean = row.hash == TREE_STAGED_TAG || row.hash?.startsWith(TREE_FILE_PREFIX) == true

/**
 * The tree walk's scan marker: the instant the walk began (the final page's cursor), the scope roots, and the start
 * folders whose listing is stored (they have no staged row of their own). [takenOverFrom] is the marker of the listing
 * that failed server-side: the scan has one marker, so the walk carries it along, and a walk that cannot resume hands
 * the scan back to that listing.
 */
@Serializable
internal data class TreeMarker(
    val strategy: String,
    val startedAt: String,
    val roots: List<String>,
    val startsDone: List<String> = emptyList(),
    val takenOverFrom: String? = null,
)

// A walk that took over from nothing writes no takenOverFrom key.
private val treeMarkerJson =
    Json {
        encodeDefaults = true
        explicitNulls = false
    }

internal fun treeMarker(
    startedAt: String,
    roots: List<String>,
    startsDone: Collection<String>,
    takenOverFrom: String? = null,
): String =
    treeMarkerJson.encodeToString(
        TreeMarker.serializer(),
        TreeMarker(TREE_MARKER_STRATEGY, startedAt, roots, startsDone.toList(), takenOverFrom),
    )

/** The other listing's marker a walk carries along: the one a walk's marker holds, or [previous] itself. */
internal fun listingMarkerToCarry(previous: String?): String? {
    if (previous.isNullOrBlank()) return null
    val walk = decodeTreeMarker(previous)
    return if (walk != null) walk.takenOverFrom else previous
}

internal fun decodeTreeMarker(raw: String?): TreeMarker? {
    if (raw.isNullOrBlank()) return null
    val marker =
        try {
            treeMarkerJson.decodeFromString<TreeMarker>(raw)
        } catch (_: IllegalArgumentException) {
            return null
        }
    if (marker.strategy != TREE_MARKER_STRATEGY) return null
    if (runCatching { Instant.parse(marker.startedAt) }.isFailure) return null
    return marker
}

/** The staged rows, the listed folders and the listed start folders. */
internal class TreeResume(
    val marker: TreeMarker,
    val files: List<InternxtFile>,
    val folders: List<InternxtFolder>,
    val listedFolders: Set<String>,
)

/** As [treeResumeOf], without building the maps. */
internal fun hasResumableTreeWalk(
    marker: String?,
    staged: Iterable<CloudItem>,
    scopeRoots: List<String>,
): Boolean {
    val decoded = decodeTreeMarker(marker) ?: return false
    if (decoded.roots != scopeRoots) return false
        // Null only when a finished start folder has no tree row to show for it.
    return decoded.startsDone.isEmpty() || staged.any(::isTreeStaged)
}

/**
 * Null when the walk must start over: no tree marker, other scope roots, or a finished start folder claimed with no row
 * of this strategy there. Resuming then would leave items out of a listing that looks complete, which the engine reads
 * as deletions. [staged] is every row of the scan.
 */
internal fun treeResumeOf(
    marker: String?,
    staged: Iterable<CloudItem>,
    scopeRoots: List<String>,
): TreeResume? {
    val decoded = decodeTreeMarker(marker) ?: return null
    if (decoded.roots != scopeRoots) return null
        // One pass; the rows are not kept.
    val files = mutableListOf<InternxtFile>()
    val folders = mutableListOf<InternxtFolder>()
    val listedFolders = HashSet<String>()
    for (row in staged) {
        if (!isTreeStaged(row)) continue
        if (!row.isFolder) {
            files += row.toTreeResumedFile()
            continue
        }
        folders += with(InternxtProvider) { row.toResumedFolder() }
        if (row.hash == TREE_DONE_TAG) listedFolders += row.id
    }
    if (decoded.startsDone.isNotEmpty() && files.isEmpty() && folders.isEmpty()) return null
    return TreeResume(marker = decoded, files = files, folders = folders, listedFolders = listedFolders + decoded.startsDone)
}

private fun CloudItem.toTreeResumedFile(): InternxtFile = with(InternxtProvider) { toResumedFile() }
