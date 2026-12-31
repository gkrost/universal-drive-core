@file:Suppress("MatchingDeclarationName") // AtPath is the one type; the file also holds the helpers that answer and mark a row

package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.RemoteErrors
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger
import java.time.Instant

/**
 * A row whose download by id answered gone: what the provider shows at its path decides. A file that can stand in is
 * read and the row takes its id; nothing is `not_found`; anything else is `unresolvable_row`, and the row is marked for
 * `unidrive doctor`. The provider is only read.
 */
internal sealed interface AtPath {
    /** The read takes it. */
    data class Replacement(val item: CloudItem) : AtPath

    /** Gone in the cloud: stays `not_found`. */
    data object Nothing : AtPath

    /** Cannot stand in, or the provider could not say; [reason] names no file. */
    data class Unusable(val reason: String) : AtPath
}

// The file at [remotePath] that can stand in for [path]'s gone [staleId]: not a folder or deleted, under an id no row
// holds. Providers fail closed on two items of one name, so a twin is never picked.
internal suspend fun CloudProvider.fileStandingInFor(
    remotePath: String,
    staleId: String,
    db: StateDatabase,
    path: String,
    log: Logger,
): AtPath {
    val live =
        try {
            getMetadata(remotePath)
        } catch (e: CancellationException) {
            throw e
        } catch (@Suppress("TooGenericExceptionCaught") e: Exception) { // whatever the lookup throws, the answer is Unusable (Nothing for not-found)
            if (RemoteErrors.isNotFound(e)) {
                log.debug("#796: {} is not found by path either", path)
                return AtPath.Nothing
            }
            log.debug("#796: {} could not be looked up by path: {}", path, e.javaClass.simpleName)
            return AtPath.Unusable(UnresolvableRowException.LOOKUP_FAILED)
        }
    return when {
        live.deleted -> AtPath.Nothing
        live.isFolder -> AtPath.Unusable(UnresolvableRowException.FOLDER)
        live.id.isEmpty() || live.id == staleId -> AtPath.Unusable(UnresolvableRowException.SAME_ID)
        db.getEntryByRemoteId(live.id) != null -> AtPath.Unusable(UnresolvableRowException.ANOTHER_ROWS_ID)
        else -> AtPath.Replacement(live)
    }
}

// Marks an unhealed row until a read or a delivery changes it. [reason] null: nothing at the path.
internal fun StateDatabase.unresolvedRow(
    path: String,
    staleId: String,
    byId: Exception,
    reason: String?,
    log: Logger,
): Exception {
    setDownloadQuarantine(staleId, Instant.now())
    log.warn(
        "#40: {} is listed but its remote id is gone and {}; run 'unidrive refresh' (see 'unidrive doctor')",
        LogPath.of(path),
        reason ?: "nothing is at its path in the cloud",
    )
    log.debug(
        "#40: {} is listed but its remote id is gone and {}; run 'unidrive refresh' (see 'unidrive doctor')",
        path,
        reason ?: "nothing is at its path in the cloud",
    )
    return if (reason == null) byId else UnresolvableRowException(reason)
}

// An upload failure's last_error_at carries no quarantine and stays.
internal fun SyncEntry.endingDownloadQuarantine(): SyncEntry =
    if (downloadQuarantined) copy(downloadQuarantined = false, lastErrorAt = null) else this
