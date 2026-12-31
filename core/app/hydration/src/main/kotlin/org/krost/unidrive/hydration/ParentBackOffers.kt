package org.krost.unidrive.hydration

import kotlinx.coroutines.launch
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.RefusedRow
import org.krost.unidrive.sync.forgetParentGoneAcknowledgement
import org.krost.unidrive.sync.refusedParentGone

/**
 * Ends a final `parent_gone` refusal without the user: evidence that the folder exists again clears the refusals of its
 * rows and offers each once. Evidence: a listing shows it alive ([onEnumerated]), an upload into or below it succeeds
 * ([onUploaded]), or it or a folder below is listed ([onFolderListed]). Only events, no timer, so it cannot loop.
 * offer again, and that refusal is as final as the first.
 */
internal class ParentBackOffers(
    private val impl: HydrationImpl,
) {
    private val log = org.slf4j.LoggerFactory.getLogger(ParentBackOffers::class.java)

    /** Paths the enumeration just changed. */
    fun onEnumerated(paths: Set<String>) {
        offerAll(
            impl.stateDb.refusedParentGone(
                paths.mapNotNull { path ->
                    impl.stateDb.getEntry(path)?.takeIf { it.isFolder && !it.remoteId.isNullOrEmpty() }?.let { it.remotePath ?: it.path }
                },
            ),
        )
    }

    /** Every folder above it exists. */
    fun onUploaded(path: String) = onFolderListed(impl.mount.remotePathOf(path).substringBeforeLast('/', ""))

    /** It and every folder above exist. */
    fun onFolderListed(remotePath: String) {
        val segments = remotePath.split('/').filter { it.isNotEmpty() }
        offerAll(impl.stateDb.refusedParentGone((1..segments.size).map { "/" + segments.take(it).joinToString("/") }))
    }

    /** `uploads.parent_gone.resolve` recreate; returns how many. */
    fun offerRows(rows: List<RefusedRow>): Int = rows.distinctBy { it.path }.also(::offerAll).size

    private fun offerAll(refused: List<RefusedRow>) {
        if (refused.isEmpty()) return
        impl.recoveryUploadScope.launch { refused.distinctBy { it.path }.forEachIndexed { i, row -> offer(row, i + 1) } }
    }

    private suspend fun offer(
        row: RefusedRow,
        n: Int,
    ) {
        val path = row.path
        val entry = impl.stateDb.getEntry(path) ?: return
        val waiting = if (entry.remoteId == null) entry.isHydrated else impl.isDirtyReplayCandidate(entry)
        if (!waiting || impl.isUploading(path) || !impl.replayable(path)) return
        if (!impl.stateDb.clearUploadRefusal(path, ifStamp = row.stamp)) return // offered by another event, or a newer refusal
        // A folder the user kept local is live again.
        row.stamp.substringAfter("|parent_gone: ", "").ifEmpty { null }?.let(impl.stateDb::forgetParentGoneAcknowledgement)
        LogPath.info(log, "upload of {}: its folder exists in the cloud again, offered once", LogPath.hashed(path))
        val cachePath = impl.mount.resolveCachePath(path)
        val handleId = "engine-parent-back-$n"
        if (entry.remoteId == null) {
            impl.launchSerializedUpload(path, cachePath, handleId, baseEtag = null)
        } else {
            impl.launchDirtyReplay(entry, cachePath, handleId)
        }
    }
}
