package org.krost.unidrive.hydration

import org.krost.unidrive.ipc.OpenReply
import org.krost.unidrive.ipc.ViewPageReply

// The typed replies from the results of the hydration seam.

// Additive fields are omitted when unset, so the common reply keeps its bytes: `excluded` only when true, `handle_id`
// only for an issued id, `content_id` and `etag` only where open_read names the bytes served (also an async read's
// completed).
internal fun OpenResult.Ok.toWire(issuedHandleId: String? = null): OpenReply =
    OpenReply(cachePath = cachePath.toString(), handleId = issuedHandleId, excluded = excluded, contentId = contentId, etag = etag, size = size)

internal fun CreateResult.Ok.toWire(): OpenReply = OpenReply(cachePath = cachePath.toString(), handleId = handleId, excluded = excluded)

// view.page's reply: the page's place in the list, its entries as hydration.list writes them, and how far to trust it.
internal fun ViewPageResult.Ok.toWire(): ViewPageReply =
    ViewPageReply(kind = kind, offset = offset, entries = entries.map { it.toWire() }, skipped = skipped, nextOffset = nextOffset, end = nextOffset == null, state = state, asOfMs = asOfMs)
