package org.krost.unidrive

/**
 * Resumable-scan plumbing the engine passes to [CloudProvider.delta]. A provider that opts in stages each page through
 * [persistPage], so after a crash mid-scan the next call gets [resumeMarker] (the last persisted boundary) and
 * [resumedItems]. A provider without resume leaves it unset.
 * [resumeMarker] is opaque to the engine (Internxt: stream offsets or cursors, and a marker of one strategy is never
 * resumed by the other; OneDrive's delta tokens subsume it).
 * [resumedItems] rehydrates the staged rows. Only id, parentId, name, isFolder, size, modified and hash are reliable;
 * `path` is a placeholder the provider overwrites. It reads the staging in chunks ([stagedRowsOf]), may be iterated
 * more than once, and holds only the rows staged when the pass began, never ones [persistPage] stores later.
 * [persistPage] is called once per page, one at a time, and MUST be idempotent (a re-issued page must not duplicate
 * rows). Staged rows and marker advance in one SQLite transaction.
 * [scopeRoots] are the tracked remote subtrees; empty means the whole drive. A full enumeration (cursor = null) may
 * enumerate just these; a provider that cannot ignores it and the engine filters.
 * [creatableRoots] are scope roots the engine may create (a local folder with no remote-backed state.db row at or
 * below it): a provider that cannot find one lists it as empty instead of failing. A missing scope root outside this
 * set still fails the listing (the typo case).
 * [readOnly] marks a preview: the provider may read the remote and use its credentials but must leave no persistent
 * side effect, such as a "delta seen" marker.
 * [onProgress] may be called from several coroutines after every page or folder, so it must stay cheap; the receiver
 * throttles.
 * [trackedRow] answers from state.db the row tracked for a remote id: id, name (last path segment), parentId (remote
 * id of the folder row above; null at the top), isFolder, modified, and trashed for a row in the trash namespace. Null
 * without a live row, or one the engine cannot vouch for (folder above untracked or the trash root). It is what the
 * engine knew after its last pass: a provider that uses it to skip asking about an unchanged folder must check it
 * against what the pass delivers and ask the remote where they disagree. A full listing does not use it for its items,
 * but may use it to break a tie between two live folders of one scope-root name, as the gather's winner rule does.
 * [stagedPage] reads staged rows a page at a time: up to `limit` rows with id after `afterId` (null: from the first),
 * in id order, with the limits of [resumedItems]. Null when the pass keeps no staging (a preview, a test): the
 * provider then holds what it needs.
 * [backups]: the engine shows the account's backups read-only, so a provider with [Capability.Backups] lists the
 * backup devices' folders and items, each marked [CloudItem.backup] with its path below the device (`/<device>/...`).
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

/**
 * One progress report of a running listing. [items] is what was gathered so far. [foldersDone] (listed or skipped),
 * [foldersKnown] (a lower bound) and [foldersSkipped] (failed) describe a folder walk, else null. [listing] is one of
 * the LISTING_ constants.
 * [pathsTotal] / [pathsDone] describe path resolution after the listing: folders not listed but hung below are
 * fetched one by one (the total can grow). A report naming [pathsTotal] says the listing is over.
 */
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
        /** Account-wide offset pagination. */
        const val LISTING_ACCOUNT: String = "account"

        /** Account-wide cursor pagination: each stream resumes from the cursor of its last page. */
        const val LISTING_CURSOR: String = "cursor"

        /** Folder-by-folder walk of the tree. */
        const val LISTING_TREE: String = "tree"
    }
}
