package org.krost.unidrive.hydration

import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.acknowledgedParentGone
import org.krost.unidrive.sync.parentGoneRefusalCounts

/** One cloud folder that is gone, with the number of uploads refused for it. */
data class ParentGoneFolder(
    val path: String,
    val count: Int,
)

/**
 * The uploads whose cloud folder is gone: [count] every such row, [folders] the [PARENT_GONE_FOLDERS_CAP] with most.
 */
data class ParentGoneUploads(
    val count: Int = 0,
    val folders: List<ParentGoneFolder> = emptyList(),
)

const val PARENT_GONE_FOLDERS_CAP = 10

/** Taken with the upload snapshot (one aggregate query), never per status request. [skips] names the paths the mount keeps local: not in the queue, so not counted. */
internal fun StateDatabase.parentGoneUploads(cap: Int = PARENT_GONE_FOLDERS_CAP, skips: (String) -> Boolean = { false }): ParentGoneUploads {
    val acknowledged = acknowledgedParentGone() // the folders the user chose to keep local
    val counts = parentGoneRefusalCounts(skips).filterKeys { it !in acknowledged }
    val top = counts.map { ParentGoneFolder(it.key, it.value) }.sortedWith(compareBy({ -it.count }, { it.path })).take(cap)
    return ParentGoneUploads(counts.values.sum(), top)
}
