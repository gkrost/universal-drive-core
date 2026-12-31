package org.krost.unidrive.internxt

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.TrashItem
import org.krost.unidrive.TrashRestoreOutcome
import org.krost.unidrive.internxt.InternxtProvider.Companion.sanitizeName
import org.krost.unidrive.internxt.model.InternxtFolder
import org.krost.unidrive.internxt.model.InternxtTrashRow
import org.krost.unidrive.internxt.model.tryParseInternxtInstant

// The name is rebuilt as the listing does (plainName plus type), so `--path` matches what the user sees. A row's
// `parent` is the folder it was trashed from; without one (also for an item at the top of the drive, indistinguishable
// from a gone parent) it is not restorable in place and counts as not live.
internal fun InternxtTrashRow.toTrashItem(isFolder: Boolean): TrashItem {
    val baseName = sanitizeName(plainName ?: name ?: uuid)
    val name =
        if (isFolder) {
            baseName
        } else {
            val cleanType = type?.let { sanitizeName(it) }
            if (!cleanType.isNullOrEmpty() && !baseName.endsWith(".$cleanType")) "$baseName.$cleanType" else baseName
        }
    return TrashItem(
        id = uuid,
        isFolder = isFolder,
        name = name,
        sizeBytes = size,
        deletedAtMs = (tryParseInternxtInstant(deletedAt) ?: tryParseInternxtInstant(updatedAt))?.toEpochMilli(),
        originalParentId = parent?.uuid,
        originalParentLive = parent?.uuid != null && parent.status == "EXISTS",
    )
}

/**
 * Internxt has no restore route: a restore is a move out of the trash, `PATCH /files|folders/{uuid}` with
 * `destinationFolder`. A folder comes back with its content; an item trashed on its own before its folder stays. Measured
 * (docs/dev/research/664-internxt-trash-restore.md, "Observed live"):
 *
 * - 409: the name is taken in the destination. A live item moved to its own folder is a 409 too, so the caller
 *   ([org.krost.unidrive.restoreTrashItem]) checks the trash listing first.
 * - 404: the destination is trashed. The listing's `parent.status` says so, and such an item is refused without a call.
 * - 422: deleted for good or unknown, not in the trash.
 */
internal suspend fun restoreInternxtTrashItem(
    api: InternxtApiService,
    item: TrashItem,
    rootUuid: suspend () -> String,
): TrashRestoreOutcome {
    val parent = item.originalParentId
    if (parent == null || item.originalParentLive != true) return TrashRestoreOutcome.ParentGone
    try {
        if (item.isFolder) api.moveFolder(item.id, parent) else api.moveFile(item.id, parent)
    } catch (e: InternxtApiException) {
        return when (e.statusCode) {
            HTTP_CONFLICT -> TrashRestoreOutcome.NameTaken
            HTTP_NOT_FOUND -> TrashRestoreOutcome.ParentGone
            HTTP_UNPROCESSABLE -> TrashRestoreOutcome.NotInTrash
            else -> throw e
        }
    }
        // The folder is live again: it must not be waited out as one this provider trashed.
    if (item.isFolder) api.trashedFolders.forget(item.id)
    val parentPath = restoredParentPath(api, parent, rootUuid)
    return TrashRestoreOutcome.Restored(parentPath?.let { "$it/${item.name}" })
}

// An unreadable folder leaves the path unnamed.
@Suppress("TooGenericExceptionCaught", "SwallowedException") // any failure only costs the path; the restore has landed
private suspend fun restoredParentPath(
    api: InternxtApiService,
    parent: String,
    rootUuid: suspend () -> String,
): String? =
    try {
        buildFolderPathFetching(parent, HashMap(), rootUuid(), HashSet(), api::getFolderMeta)
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        null
    }

/**
 * [items] with the path each was trashed from, one lookup per distinct folder. An unreadable or unnamed parent leaves no
 * path. A trashed parent still has one; `originalParentLive` says whether a restore can land there.
 */
internal suspend fun resolveInternxtTrashPaths(
    api: InternxtApiService,
    items: List<TrashItem>,
    rootUuid: suspend () -> String,
): List<TrashItem> {
    val root = rootUuid()
    val folders = HashMap<String, InternxtFolder>()
    val unfetchable = HashSet<String>()
    val parentPaths = HashMap<String, String?>()
        // A failed lookup is recorded, so no folder is asked for twice.
    val fetch: suspend (String) -> InternxtFolder? = { uuid ->
        try {
            api.getFolderMeta(uuid)
        } catch (e: CancellationException) {
            throw e
        } catch (@Suppress("TooGenericExceptionCaught", "SwallowedException") e: Exception) {
            null
        }
    }
    return items.map { item ->
        val parent = item.originalParentId ?: return@map item
                // containsKey: a stored null (failed lookup) must not be asked again.
        if (!parentPaths.containsKey(parent)) {
            parentPaths[parent] = buildFolderPathFetching(parent, folders, root, unfetchable, fetch)
        }
        val parentPath = parentPaths[parent]
        if (parentPath == null) item else item.copy(originalPath = "$parentPath/${item.name}")
    }
}

private const val HTTP_CONFLICT = 409
private const val HTTP_NOT_FOUND = 404
private const val HTTP_UNPROCESSABLE = 422
