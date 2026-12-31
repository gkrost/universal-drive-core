package org.krost.unidrive.hydration

import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.engine.FileEvents
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger

/**
 * An applied mount rename leaves one INFO line and one `file_event phase=rename` with both paths, so a mix-up can be
 * read from the daemon log alone. Refusals and no-ops write nothing; a rename whose cache copy could not follow yet is
 * reported as `cache_pending`, since the cloud has the new name. A folder is one line; the parking of a replaced
 * destination is not reported.
 */
internal suspend fun reportedRename(
    log: Logger,
    renames: RenameRollForward,
    oldNorm: String,
    newNorm: String,
    source: SyncEntry,
    replace: Boolean,
    move: suspend () -> RenameResult,
): RenameResult {
    val result = move()
    // The cloud and the row moved, the copy did not yet: the rename stands (answered Ok, or failed for a never-uploaded file).
    val cachePending = renames.owedByOldPath[oldNorm] != null
    if (result != RenameResult.Ok && !cachePending) return result
    val stage = if (cachePending) "cache_pending" else null
    val kind = if (source.isFolder) "folder" else "file"
    LogPath.info(log,
        "rename applied through the mount: {} {} -> {}{}{}",
        kind,
        LogPath.hashed(oldNorm, CachePaths.forLog(oldNorm)),
        LogPath.hashed(newNorm, CachePaths.forLog(newNorm)),
        if (replace) " (replacing the file there)" else "",
        if (stage != null) " (its cache copy follows later)" else "",
    )
    FileEvents.event(
        FileEvents.Phase.RENAME,
        newNorm,
        extra = listOf("from" to oldNorm, "kind" to kind, "via" to "mount", "replace" to replace.takeIf { it }, "stage" to stage),
    )
    return result
}
