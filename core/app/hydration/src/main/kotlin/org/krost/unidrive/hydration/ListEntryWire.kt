package org.krost.unidrive.hydration

import org.krost.unidrive.ipc.ListEntry
import org.krost.unidrive.ipc.ListReply
import org.krost.unidrive.ipc.UnsaidListReply

internal fun serialiseListEntries(
    entries: List<ListResult.Entry>,
    complete: Boolean? = null,
    listedAtMs: Long? = null,
    nextCursor: String? = null,
): String {
    val wire = entries.map { it.toWire() }
    // complete and listed_at_ms only where the listing says (listed_at_ms null while incomplete); next_cursor on a paged
    // reply that has a next page.
    return if (complete == null) UnsaidListReply(entries = wire, nextCursor = nextCursor).encode() else ListReply(entries = wire, complete = complete, listedAtMs = listedAtMs, nextCursor = nextCursor).encode()
}

// Additive fields are left out where unset: [ListEntry] defaults them.
internal fun ListResult.Entry.toWire(): ListEntry =
    ListEntry(
        path = path,
        size = size,
        mtimeMs = mtimeEpochMillis,
        hydrated = isHydrated,
        folder = isFolder,
        remoteModifiedMs = remoteModifiedEpochMillis,
        remoteId = remoteId,
        etag = etag,
        contentId = contentId,
        pendingUpload = pendingUpload,
        error = hasError,
        excluded = excluded,
        readOnly = readOnly,
        trashRoot = trashRoot,
        backupsRoot = backupsRoot,
        blocked = blocked,
        view = view,
        viewTarget = viewTarget,
        changedBy = changedBy,
        changedAtMs = changedAtMs,
    )
