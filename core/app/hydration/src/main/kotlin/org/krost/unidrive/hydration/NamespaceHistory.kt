package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.telemetry.TransferDirection
import org.krost.unidrive.telemetry.TransferResult

// History rows of unlink, rmdir, rename and mkdir, written once the verb has its answer. None for answers the caller
// acts on (busy, missing or wrong kind, not empty, exists, name taken, missing parent), for a cancelled request, or for
// a kept-local item with no cloud copy pending.


private sealed interface Ending {
    data object Done : Ending

    data class Refused(val token: String, val message: String? = null) : Ending
}

private fun refused(error: HydrationError): Ending? =
    when (error) {
        HydrationError.Busy, HydrationError.UnknownPath, HydrationError.PathIsFile, HydrationError.PathIsFolder, HydrationError.Cancelled -> null
        else -> error.toWire().let { Ending.Refused(it.error.substringBefore(':'), it.message ?: it.error) }
    }

internal suspend fun HydrationImpl.recordingUnlink(
    path: String,
    verb: suspend () -> UnlinkResult,
): UnlinkResult =
    recording(TransferDirection.DELETE, path, { keptLocalOnly(path) }, verb) { result ->
        when (result) {
            UnlinkResult.Ok -> Ending.Done
            is UnlinkResult.Failed -> refused(result.error)
            UnlinkResult.Busy, UnlinkResult.PathIsFolder -> null
        }
    }

internal suspend fun HydrationImpl.recordingRmdir(
    path: String,
    verb: suspend () -> RmdirResult,
): RmdirResult =
    recording(TransferDirection.DELETE, path, { keptLocalOnly(path) }, verb) { result ->
        when (result) {
            RmdirResult.Ok -> Ending.Done
            is RmdirResult.Failed -> refused(result.error)
            is RmdirResult.NotEmpty, RmdirResult.Busy, RmdirResult.PathIsFile -> null
        }
    }

/** The row carries the new path: the name the item has now. */
internal suspend fun HydrationImpl.recordingRename(
    oldPath: String,
    newPath: String,
    verb: suspend () -> RenameResult,
): RenameResult {
    val same = normalised(oldPath) == normalised(newPath)
    val localOnly = { same || (keptLocalOnly(oldPath) && mount.isExcludedPath(normalised(newPath))) }
    return recording(TransferDirection.RENAME, newPath, localOnly, verb) { result ->
        when (result) {
            RenameResult.Ok -> Ending.Done
            is RenameResult.Failed -> refused(result.error)
            RenameResult.NewPathExists, RenameResult.NewParentNotFound, RenameResult.OldPathNotFound -> null
        }
    }
}

internal suspend fun HydrationImpl.recordingMkdir(
    path: String,
    verb: suspend () -> MkdirResult,
): MkdirResult =
    recording(TransferDirection.MKDIR, path, { mount.isExcludedPath(normalised(path), isDir = true) }, verb) { result ->
        when (result) {
            // A folder the drive refuses by its name is accepted here, kept local and blocked: no success in the cloud.
            MkdirResult.Ok -> stateDb.nameBlock(normalised(path))?.let { Ending.Refused("name_refused", it.reason) } ?: Ending.Done
            is MkdirResult.Failed -> refused(result.error)
            MkdirResult.ParentNotFound, MkdirResult.Existed -> null
        }
    }

private fun normalised(path: String): String = path.trimEnd('/').ifEmpty { "/" }

// Whether a never-uploaded row's item may still be in the cloud, so the verb probes first. A kept-local folder was never
// created there; a file keeps the probe unless its row proves none is owed: never submitted, never failed (a failure may
// have landed), kept local now (rules are not a history).
internal fun HydrationImpl.probeOwedFor(entry: org.krost.unidrive.sync.model.SyncEntry, normalised: String): Boolean =
    if (entry.isFolder) {
        !mount.isExcludedPath(normalised, isDir = true)
    } else {
        !mount.isExcludedPath(normalised) || entry.lastErrorAt != null || !stateDb.neverSubmitted(normalised)
    }

private fun HydrationImpl.keptLocalOnly(path: String): Boolean {
    val at = normalised(path)
    val row = stateDb.getEntry(at)
    // A kept-local folder stays local; a file only when no ghost probe is owed.
    return (row == null || row.remoteId == null) &&
        mount.isExcludedPath(at, isDir = row?.isFolder == true) &&
        (row == null || row.isFolder || !probeOwedFor(row, at))
}

// [localOnly] is asked first, since a delete takes the row that answers it. A failure costs the history row, not the verb.
@Suppress("TooGenericExceptionCaught")
private suspend fun <R> HydrationImpl.recording(
    direction: TransferDirection,
    path: String,
    localOnly: () -> Boolean,
    verb: suspend () -> R,
    ending: (R) -> Ending?,
): R {
    val history = history
    if (history == null || runCatching(localOnly).getOrDefault(true)) return verb()
    val row = history.begin(direction, normalised(path))
    val result =
        try {
            verb()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            row.finishRefused("${e.javaClass.simpleName}:${e.message}", e.javaClass.simpleName, e.message)
            throw e
        }
    // A retried refusal stays one row.
    when (val end = runCatching { ending(result) }.getOrNull()) {
        Ending.Done -> row.finish(TransferResult.SUCCESS)
        is Ending.Refused -> row.finishRefused("${end.token}:${end.message}", end.token, end.message)
        null -> Unit
    }
    return result
}
