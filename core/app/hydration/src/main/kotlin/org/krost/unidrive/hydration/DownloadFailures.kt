package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.RemoteObjectMissingDownloadException
import org.krost.unidrive.UnsupportedRemoteObjectDownloadException
import org.krost.unidrive.engine.RemoteErrors
import org.krost.unidrive.telemetry.TransferHandle
import org.krost.unidrive.telemetry.TransferResult

/** Whether a failed download says the remote item is gone (`not_found`); shared by the read path and the by-path re-resolve. */
internal object DownloadFailures {
    // Gone: the typed PermanentDownloadFailureException itself (a subtype is another cause), or an HTTP 404 on it or its
    // cause (RemoteErrors).
    fun isNotFound(e: Throwable): Boolean =
        when (e) {
            // A short stored object is quarantined like one but is not gone.
            is RemoteIncompleteDownloadException, is RemoteObjectMissingDownloadException -> false
            // Refused or unreadable content exists in the cloud.
            is RemoteContentRefusedDownloadException, is UnsupportedRemoteObjectDownloadException -> false
            is PermanentDownloadFailureException -> true
            else -> RemoteErrors.hasHttpStatus404(e)
        }
}

// Ends a download's history row. A warm read or a pause refusal never started one; an aborted download ends interrupted.
internal fun TransferHandle?.endDownload(bytes: Long) {
    if (this != null && hasStarted) finish(TransferResult.SUCCESS, bytesDone = bytes)
}

internal fun TransferHandle?.endDownloadFailed(e: Exception) {
    if (this == null || !hasStarted) return
    when (e) {
        is TransferPausedException -> finish(TransferResult.INTERRUPTED, errorClass = "paused")
        is CancellationException -> finish(TransferResult.INTERRUPTED, errorClass = "cancelled")
        else -> finish(TransferResult.FAILED, errorClass = e.javaClass.simpleName, message = e.message)
    }
}

/**
 * The file at the row's path cannot stand in for the gone id. [reason] names no file. No cause on purpose: the by-id
 * failure is a 404 and the not-found rules walk causes, so it would read as gone again.
 */
internal class UnresolvableRowException(
    val reason: String,
) : Exception("unresolvable row: $reason") {
    companion object {
        const val SAME_ID = "the cloud shows the same id at the path"
        const val FOLDER = "a folder is at the path"
        const val ANOTHER_ROWS_ID = "the file at the path is another row's"
        const val LOOKUP_FAILED = "the path could not be looked up"
    }
}

// One classification for open_read and hydrate; reasons name no file.
internal fun downloadFailureOf(e: Exception, fallback: String): HydrationError = when {
    // Paused, not a failure.
    e is TransferPausedException -> HydrationError.Paused
    e is StreamRestartedException -> HydrationError.VersionChanged // the bytes a streamed read saw may be another attempt's
    e is RemoteIncompleteDownloadException -> HydrationError.RemoteIncomplete(e.storedBytes, e.declaredBytes)
    e is RemoteObjectMissingDownloadException -> HydrationError.RemoteObjectMissing
    e is RemoteContentRefusedDownloadException -> HydrationError.ContentRefused(e.reason)
    e is UnsupportedRemoteObjectDownloadException -> HydrationError.UnsupportedObject(e.reason)
    // The state and the cloud disagree; not gone.
    e is UnresolvableRowException -> HydrationError.UnresolvableRow(e.reason)
    DownloadFailures.isNotFound(e) -> HydrationError.NotFound
    else -> HydrationError.Generic(e.message ?: fallback)
}
