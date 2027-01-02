package org.krost.unidrive

/**
 * Resumable-scan context passed to [CloudProvider.delta].
 * [persistPage] must be idempotent; [resumeMarker] is opaque; [resumedItems] holds rows staged at pass start.
 * [readOnly] forbids persistent side effects; [onProgress] may run concurrently.
 * [creatableRoots] are missing scope roots listed as empty rather than failing.
 */
data class ScanContext(
    val resumeMarker: String?,
    val resumedItems: Iterable<CloudItem>,
    val persistPage: suspend (items: List<CloudItem>, marker: String) -> Unit,
    val scopeRoots: List<String> = emptyList(),
    val creatableRoots: Set<String> = emptySet(),
    val readOnly: Boolean = false,
    val onProgress: ((ScanProgress) -> Unit)? = null,
    val trackedRow: ((remoteId: String) -> CloudItem?)? = null,
    val stagedPage: ((afterId: String?, limit: Int) -> List<CloudItem>)? = null,
    val backups: Boolean = false,
)

/** Progress snapshot of a running listing; a non-null [pathsTotal] indicates path resolution has begun. */
data class ScanProgress(
    val items: Int,
    val foldersDone: Int? = null,
    val foldersKnown: Int? = null,
    val foldersSkipped: Int? = null,
    val listing: String? = null,
    val pathsDone: Int? = null,
    val pathsTotal: Int? = null,
) {
    companion object {
        const val LISTING_ACCOUNT: String = "account"
        const val LISTING_CURSOR: String = "cursor"
        const val LISTING_TREE: String = "tree"
    }
}
