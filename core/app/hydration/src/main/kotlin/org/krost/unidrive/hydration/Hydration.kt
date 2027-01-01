package org.krost.unidrive.hydration

import kotlinx.coroutines.flow.Flow
import java.nio.file.Path

/**
 * Verb SPI between the engine and its front-ends. Paths are cloud-side; the cache path the open verbs return is a
 * local file in the profile's hydration cache. Handle ids are caller-supplied strings tracked per IPC connection, so
 * a client crash releases its open set.
 */
interface Hydration {
    suspend fun openForRead(connectionId: String, handleId: String, path: String): OpenResult

    /**
     * Registers a write handle for [path] and uploads [cachePath] in the background. [cachePath] outside the hydration
     * cache folder is refused with [HydrationError.InvalidPath] before any state changes. [baseEtag] is the `etag` the
     * client read from `hydration.list`: a mismatch with the row's token is refused with [HydrationError.Conflict]
     * before anything uploads; null (or a row without a token) skips the guard. [mtimeMillis] re-stamps the cache copy
     * before the upload is queued, so the client's time wins over the copy's own stamp.
     */
    suspend fun openForWrite(
        connectionId: String,
        handleId: String,
        path: String,
        cachePath: Path,
        baseEtag: String? = null,
        mtimeMillis: Long? = null,
    ): OpenResult
    suspend fun closeReadHandle(connectionId: String, handleId: String) {}

    suspend fun closeHandle(connectionId: String, handleId: String)

    /**
     * True when [connectionId] holds [handleId] open on [path]; a retried `open_write` uses it to get the issued id
     * back instead of registering another.
     */
    fun hasRegisteredWriteHandle(connectionId: String, handleId: String, path: String): Boolean = false

    /**
     * Cancels every queued or running upload for [path]; each reports a Completed with `cancelled`. False when nothing
     * was in flight. Cooperative: a provider may still have committed a partial object, so the caller follows with
     * unlink or rename.
     */
    suspend fun cancelUpload(path: String): Boolean

    /**
     * Stops waiting for the download of [path]: every waiter, or with [handleId] only that `open_read`. Each answers
     * [HydrationError.Cancelled]; the download stops once nobody waits, leaving the row as it was. True when a wait
     * was ended.
     */
    suspend fun cancelDownload(
        path: String,
        handleId: String? = null,
    ): Boolean = false

    suspend fun hydrate(path: String): HydrateResult

    /**
     * [hydrate] for an IPC connection: its closing ends the wait like a [cancelDownload].
     */
    suspend fun hydrate(
        path: String,
        connectionId: String,
    ): HydrateResult = hydrate(path)
    suspend fun dehydrate(path: String): DehydrateResult
    suspend fun lastSynced(path: String): LastSyncedResult
    suspend fun list(prefix: String): ListResult

    /** [list] for one page: with a [window] it may leave out entries, but none of the window's. */
    suspend fun list(
        prefix: String,
        window: ListWindow?,
    ): ListResult = list(prefix)

    /**
     * The row of [path] exactly as [list] answers it, from state alone: [StatResult.Unknown] when there is none,
     * including a row the first scan has not brought in.
     */
    suspend fun stat(path: String): StatResult = StatResult.Unknown("not_supported")

    /**
     * Where the items with the given remote ids are now, one answer per id in request order. The state is the
     * provider's by-id answer; the path is the one the rows hold and may lag a move by another client. A provider that
     * cannot answer by id falls back to the rows.
     */
    suspend fun locate(remoteIds: List<String>): LocateResult =
        LocateResult.Failed(HydrationError.NotSupported)

    /**
     * Whether [localPath] holds the bytes of the cloud copy of [path], proven without downloading it.
     * [MatchesLocalResult.Unknown] is "no proof", never a difference: fall back to a download and compare.
     * [MatchesLocalResult.Failed] means the request cannot be answered.
     */
    suspend fun matchesLocal(
        path: String,
        localPath: java.nio.file.Path,
    ): MatchesLocalResult = MatchesLocalResult.Unknown("not_supported")

    /**
     * Records that the client does not upload [path] because [sibling] in its folder is the same name after NFC: a row
     * blocked with [HydrationError.NAME_COLLIDES_TOKEN], so status and listing show why. Idempotent.
     */
    suspend fun refuseName(
        path: String,
        sibling: String?,
    ): RefuseNameResult = RefuseNameResult.Failed(HydrationError.NotSupported)

    /**
     * Ends the refusal: a row that was only the refusal goes; one with bytes waits for its upload again.
     */
    suspend fun clearNameRefusal(path: String): Boolean = false

    /**
     * One page of the read-only view [kind] (`recents`, ...), as real rows (ipc-write-protocol.md section 4.2).
     */
    suspend fun viewPage(
        kind: String,
        offset: Int,
        limit: Int,
    ): ViewPageResult = ViewPageResult.UnknownView

    suspend fun mkdir(path: String): MkdirResult

    /**
     * `mkdir -p`: a folder already there answers [MkdirResult.Existed]; a file in the way is `path_is_file`.
     * Concurrent calls for one path share one run.
     */
    suspend fun mkdirParents(path: String): MkdirResult = mkdir(path)

    /**
     * [create] that first makes the folders above [path] as [mkdirParents] does.
     */
    suspend fun createCreatingParents(connectionId: String, handleId: String, path: String): CreateResult = create(connectionId, handleId, path)

    /** [rename] that first makes the folders above [newPath]. */
    suspend fun renameCreatingParents(oldPath: String, newPath: String, replace: Boolean = false): RenameResult = rename(oldPath, newPath, replace)

    /** [permanent] bypasses the provider's trash; needs [org.krost.unidrive.Capability.PermanentDelete]. */
    suspend fun unlink(
        path: String,
        permanent: Boolean = false,
    ): UnlinkResult

    /** Whether the file at [path] holds bytes the cloud has not seen. */
    fun holdsUnsyncedBytesAt(path: String): Boolean = false

    /**
     * After an NFC upload of [path] landed beside the name the cloud held as [oldRemotePath] (item [previousId]):
     * deletes that old object, to the trash where there is one. False when nothing was deleted.
     */
    suspend fun deleteStaleSpelling(
        oldRemotePath: String,
        previousId: String,
        path: String,
    ): Boolean = false

    /** [permanent] bypasses the provider's trash. */
    suspend fun rmdir(
        path: String,
        recursive: Boolean = false,
        permanent: Boolean = false,
    ): RmdirResult

    /**
     * A recursive [rmdir] for a caller that vouches the user deleted the local copies below: bytes only this computer
     * has are discarded with the tree. An upload below is still busy.
     */
    suspend fun rmdirDiscardingLocal(
        path: String,
        permanent: Boolean = false,
    ): RmdirResult = rmdir(path, recursive = true, permanent = permanent)
    suspend fun create(connectionId: String, handleId: String, path: String): CreateResult
    suspend fun openWriteBegin(connectionId: String, path: String, handleId: String? = null): OpenResult
    /**
     * With [replace] (rename(2) overwrite) an existing FILE destination is first deleted by the `unlink` path, so it
     * can be recovered from the trash; a folder is never replaced. Without it an existing destination is
     * [RenameResult.NewPathExists]. Delete and move are not atomic: a crash between leaves the destination in the trash
     * and the source intact.
     */
    suspend fun rename(oldPath: String, newPath: String, replace: Boolean = false): RenameResult

    val events: Flow<HydrationEvent>

    /**
     * Sends [event] on [events] behind every event sent before. False without such a stream; the caller then hands the
     * event out itself.
     */
    suspend fun emitInOrder(event: HydrationEvent): Boolean = false

    /**
     * A connection closed: its open set is cleared and its download waits end. May come while its request still runs.
     */
    fun onConnectionClosed(connectionId: String)

    /** True while [connectionId] holds an open handle, so it is not closed for idling. */
    fun holdsHandles(connectionId: String): Boolean = false

    /**
     * `history.retry`: runs the admission checks of an upload round and, if all hold, queues it in place of the pending
     * one, with the outcome stored under [requestId] first ([payloadOperationId], the failed row the request named, is
     * the idempotency payload). Acceptance means queued; execution checks again.
     */
    fun retryUpload(
        path: String,
        payloadOperationId: String,
        requestId: String,
    ): HistoryRetryOutcome = HistoryRetryOutcome.Refused("retry_unavailable")

    /** The begun writes the daemon still holds (`uploads.attempts`, ipc-write-protocol.md 3.3); none where nothing stages writes. */
    fun writeAttempts(): WriteAttemptReport = WriteAttemptReport()

    /** `uploads.attempts.drop`: drops the attempt [attemptId] as it stood at revision [rev]. */
    suspend fun dropWriteAttempt(
        attemptId: String,
        rev: Int?,
    ): DropAttemptResult = DropAttemptResult.Unknown
}

/** What `uploads.attempts` lists: the writes the daemon accepted, and those kept for recovery. */
data class WriteAttemptReport(
    val accepted: List<Attempt> = emptyList(),
    val acceptedMore: Int = 0,
    val recoverable: List<Attempt> = emptyList(),
    val recoverableMore: Int = 0,
) {
    data class Attempt(
        val id: String,
        val rev: Int,
        val path: String,
        val state: String,
        val reason: String?,
        val base: String?,
        val startedAtMs: Long,
        val bytes: Long,
        val file: String?,
    )
}

sealed class DropAttemptResult {
    object Dropped : DropAttemptResult()

    object Unknown : DropAttemptResult()

    object Stale : DropAttemptResult()

    object Busy : DropAttemptResult()
}

/** The answer of [Hydration.retryUpload]; [Refused] carries one of the verb's error tokens verbatim. */
sealed class HistoryRetryOutcome {
    /** The round is queued in the place of the pending one; the new row carries this operation id. */
    data class Admitted(val newOperationId: String) : HistoryRetryOutcome()

    /** The admission refused; the token goes on the wire as the verb's `error` member. */
    data class Refused(val token: String) : HistoryRetryOutcome()
}

sealed class OpenResult {
    data class Ok(
        val cachePath: Path,
        // Keep-local (exclude_patterns): accepted, never uploaded. On the wire only when true.
        val excluded: Boolean = false,
        // open_read only: names the bytes served, where they are provably the row's version. On the wire only when set.
        val contentId: String? = null,
        // open_read only: the row's write token, by the rule of [contentId].
        val etag: String? = null,
        // open_read only: size of the file at [cachePath].
        val size: Long? = null,
    ) : OpenResult()
    data class Failed(val error: HydrationError) : OpenResult()
}

sealed class HydrateResult {
    data object Ok : HydrateResult()
    data class Failed(val error: HydrationError) : HydrateResult()
}

sealed class DehydrateResult {
    data object Ok : DehydrateResult()
    data object Busy : DehydrateResult()
    data class Failed(val error: HydrationError) : DehydrateResult()
}

sealed class LastSyncedResult {
    data class Ok(val mtimeEpochMillis: Long) : LastSyncedResult()
    data class Unknown(val reason: String) : LastSyncedResult()
}

/**
 * [Same] and [Differs] come only from a real comparison; [method] says which, never a hash value. [Unknown] carries a
 * [reason] token and is not evidence of a difference.
 */
sealed class MatchesLocalResult {
    data class Same(val method: String) : MatchesLocalResult()

    data class Differs(val method: String) : MatchesLocalResult()

    data class Unknown(val reason: String) : MatchesLocalResult()

    data class Failed(val error: HydrationError) : MatchesLocalResult()
}

sealed class ViewPageResult {
    /**
     * [skipped]: references without a row. [nextOffset]: null when the list ends. [state]: `ok`, `stale` or
     * `unavailable`, with the fetch time [asOfMs].
     */
    data class Ok(
        val kind: String,
        val offset: Int,
        val entries: List<ListResult.Entry>,
        val skipped: Int,
        val nextOffset: Int?,
        val state: String,
        val asOfMs: Long?,
    ) : ViewPageResult()

    /** The profile shows no view of that kind. Wire token `unknown_view`. */
    data object UnknownView : ViewPageResult()

    data class Failed(val error: HydrationError) : ViewPageResult()
}

sealed class ListResult {
    /**
     * [complete]: whether the entries are the whole folder as the cloud held it at [listedAtMs]
     * ([MountEngine.listingCoverage]). Null (a view's folder) is absent on the wire.
     */
    data class Ok(
        val entries: List<Entry>,
        val complete: Boolean? = null,
        val listedAtMs: Long? = null,
    ) : ListResult()
    data class Failed(val error: HydrationError) : ListResult()

    data class Entry(
        val path: String,
        val size: Long,
        val mtimeEpochMillis: Long,
        val isHydrated: Boolean,
        val isFolder: Boolean,
        // The provider's modified time; [mtimeEpochMillis] is the local watermark. Null for never-uploaded rows.
        val remoteModifiedEpochMillis: Long? = null,
        // Null while the upload is pending. Lets a mirroring client recognise a remote rename as the same item.
        val remoteId: String? = null,
        // The row's write token, which a client hands back as open_write's base_etag. Null where the provider has none.
        val etag: String? = null,
        // Names the bytes of the row's version (Internxt: `<fileId>|<size>`): a rename keeps it where [etag] and the
        // time change. Null for a folder or when unknown.
        val contentId: String? = null,
        // Holds local bytes whose upload has not completed.
        val pendingUpload: Boolean = false,
        // The last upload attempt failed (state.db last_error_at).
        val hasError: Boolean = false,
        // Keep-local row, never uploaded. On the wire only when true.
        val excluded: Boolean = false,
        // `similar_name` (refused by the drive) or `blocked_by_parent`.
        val blocked: String? = null,
        // In the trash, backups or a view namespace: readable, every write refused with `read_only`, so a client can
        // refuse before asking.
        val readOnly: Boolean = false,
        // The trash namespace's root (remote id `unidrive:trash`), for its own label and icon.
        val trashRoot: Boolean = false,
        // The backups namespace's root (`unidrive:backups`).
        val backupsRoot: Boolean = false,
        // The view's wire name for its root and entries; their `remoteId` is the view's synthetic key, not the item's.
        val view: String? = null,
        // For a view entry: the path of the real item, to which reads resolve.
        val viewTarget: String? = null,
        // Who last changed the row, `remote` (delivered) or `local` (uploaded), with [changedAtMs]. Null when unknown.
        val changedBy: String? = null,
        val changedAtMs: Long? = null,
    )
}

/** One row as [ListResult] writes it, or no row. */
sealed class StatResult {
    /** The same fields and shapes as [ListResult.Ok]'s entry. */
    data class Ok(val entry: ListResult.Entry) : StatResult()

    /** [reason] is the wire token (`unknown_path`). */
    data class Unknown(val reason: String) : StatResult()

    data class Failed(val error: HydrationError) : StatResult()
}

/** One [Located] per requested id, in request order. */
sealed class LocateResult {
    data class Ok(val items: List<Located>) : LocateResult()

    data class Failed(val error: HydrationError) : LocateResult()
}

/** The state is the provider's; a [LocatedItem.Listed] path is what the rows hold. */
data class Located(
    val remoteId: String,
    val found: LocatedItem,
)

sealed class LocatedItem {
    /** [path] is null when no row holds it; [isFolder] is the provider's or the rows' word. */
    data class Listed(
        val path: String?,
        val isFolder: Boolean?,
    ) : LocatedItem()

    /** In the provider's trash. */
    data class Trashed(val isFolder: Boolean?) : LocatedItem()

    /** The provider cannot tell or has no such item, and no live row says otherwise. */
    data object Unknown : LocatedItem()
}

sealed class MkdirResult {
    data object Ok : MkdirResult()
    data class Failed(val error: HydrationError) : MkdirResult()
    data object ParentNotFound : MkdirResult()

    /** `"existed":true` of a mkdir with parents. */
    data object Existed : MkdirResult()
}

sealed class UnlinkResult {
    data object Ok : UnlinkResult()
    data class Failed(val error: HydrationError) : UnlinkResult()
    data object PathIsFolder : UnlinkResult()

    /**
     * The file's upload is queued or in flight: deleting under it would orphan the cloud copy it creates. The client
     * cancels ([Hydration.cancelUpload]) or retries after `completed`. Wire token `busy`.
     */
    data object Busy : UnlinkResult()
}

sealed class RmdirResult {
    data object Ok : RmdirResult()
    data class Failed(val error: HydrationError) : RmdirResult()
    data object PathIsFile : RmdirResult()

    // [reason] and one [child] where the refusal knows them.
    data class NotEmpty(
        val reason: String? = null,
        val child: String? = null,
    ) : RmdirResult()

    /**
     * An upload below the folder is queued or in flight. Wire token `busy`.
     */
    data object Busy : RmdirResult()
}

sealed class CreateResult {
    data class Ok(
        val cachePath: Path,
        val handleId: String,
        // Keep-local: row and cache file exist, content is never uploaded. On the wire only when true.
        val excluded: Boolean = false,
    ) : CreateResult()
    data class Failed(val error: HydrationError) : CreateResult()
    data object ParentNotFound : CreateResult()
    data object PathExists : CreateResult()
}

/** The answer of `hydration.refuse_name`. */
sealed class RefuseNameResult {
    data object Ok : RefuseNameResult()

    /** The cloud has the name: its row is not marked, since a block would make its delete and rename local-only. */
    data object InCloud : RefuseNameResult()

    data object PathIsFolder : RefuseNameResult()

    data object ParentNotFound : RefuseNameResult()

    data class Failed(val error: HydrationError) : RefuseNameResult()
}

sealed class RenameResult {
    data object Ok : RenameResult()
    data class Failed(val error: HydrationError) : RenameResult()
    data object OldPathNotFound : RenameResult()
    data object NewParentNotFound : RenameResult()
    data object NewPathExists : RenameResult()
}
