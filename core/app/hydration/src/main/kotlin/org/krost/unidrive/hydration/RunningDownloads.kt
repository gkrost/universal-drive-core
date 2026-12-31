package org.krost.unidrive.hydration

import java.util.concurrent.ConcurrentHashMap

/**
 * The cold downloads running now, one per path: the transfer that measures them ([progress]) and the staging file they
 * write ([staging]).
 */
internal class RunningDownloads {
    private val transfers = ConcurrentHashMap<String, PauseGate.Transfer>()
    private val stagings = ConcurrentHashMap<String, StagedDownload>()

    /** Runs [block] as the download of [path]: registered for its length, removed when it ends however it ends. */
    suspend fun <T> track(
        path: String,
        transfer: PauseGate.Transfer,
        staging: StagedDownload,
        block: suspend () -> T,
    ): T {
        transfers[path] = transfer
        stagings[path] = staging
        try {
            return staging.countingDrops(block) // a streamed read counts the writers' drops
        } finally {
            transfers.remove(path, transfer)
            stagings.remove(path, staging)
        }
    }

    /** Bytes done and expected of the download of [path], null when none runs. */
    fun progress(path: String): MountEngine.DownloadProgress? = transfers[path]?.let { MountEngine.DownloadProgress(it.bytesDone(), it.bytesTotal) }

    /** The staging of the download of [path], null when none runs. */
    fun staging(path: String): StagedDownload? = stagings[path]
}
