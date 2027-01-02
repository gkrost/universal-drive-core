package org.krost.unidrive.hydration

import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.ipc.CompletedEvent
import org.krost.unidrive.ipc.DehydratedEvent
import org.krost.unidrive.ipc.DownloadingEvent
import org.krost.unidrive.ipc.FailedEvent
import org.krost.unidrive.ipc.HydratedEvent
import org.krost.unidrive.ipc.HydratingEvent
import org.krost.unidrive.ipc.HydrationEventLine
import org.krost.unidrive.ipc.MovedPath
import org.krost.unidrive.ipc.PausedEvent
import org.krost.unidrive.ipc.QueuedEvent
import org.krost.unidrive.ipc.ResumedEvent
import org.krost.unidrive.ipc.ScopeChangedEvent
import org.krost.unidrive.ipc.SkippedEvent
import org.krost.unidrive.ipc.StreamReadyEvent
import org.krost.unidrive.ipc.UploadingEvent
import org.krost.unidrive.ipc.ViewInvalidatedEvent

/**
 * The wire line of a hydration event (the `hydration.subscribe` stream, docs/dev/specs/ipc-write-protocol.md section 4): the typed
 * [HydrationEventLine] of the event, numbered with [seq] where the stream numbers it.
 */
fun serialiseHydrationEvent(e: HydrationEvent, seq: Long? = null): String = e.toLine(seq).encode()

private fun HydrationEvent.toLine(seq: Long?): HydrationEventLine =
    when (this) {
        is HydrationEvent.Hydrating -> HydratingEvent(seq = seq, path = path)
        is HydrationEvent.Hydrated -> HydratedEvent(seq = seq, path = path, bytes = bytes)
        is HydrationEvent.Dehydrated -> DehydratedEvent(seq = seq, path = path)
        is HydrationEvent.Skipped -> SkippedEvent(seq = seq, path = path)
        is HydrationEvent.Queued -> QueuedEvent(seq = seq, path = path, handleId = handleId)
        is HydrationEvent.Uploading -> UploadingEvent(seq = seq, path = path, handleId = handleId, bytesDone = bytesDone, bytesTotal = bytesTotal)
        is HydrationEvent.Downloading -> DownloadingEvent(seq = seq, path = path, handleId = handleId, bytesDone = bytesDone, bytesTotal = bytesTotal)
        is HydrationEvent.StreamReady -> StreamReadyEvent(seq = seq, path = path, handleId = handleId, stagingPath = stagingPath, size = size)
        is HydrationEvent.Failed -> failedLine(seq)
        is HydrationEvent.Completed -> completedLine(seq)
        is HydrationEvent.Paused -> PausedEvent(seq = seq, reason = reason, sinceMs = sinceMs, auto = auto, untilMs = untilMs)
        is HydrationEvent.Resumed -> ResumedEvent(seq = seq, reason = reason)
        is HydrationEvent.ScopeChanged -> ScopeChangedEvent(seq = seq, included = included, version = version)
        is HydrationEvent.ViewInvalidated ->
            if (full) {
                ViewInvalidatedEvent(seq = seq, full = true)
            } else {
                // The rename hint, the rows and the gone paths are additive: left out when empty, so a consumer written before it reads the line unchanged.
                ViewInvalidatedEvent(
                    seq = seq,
                    paths = paths,
                    moved = moved.takeIf { it.isNotEmpty() }?.map { MovedPath(it.from, it.to) },
                    rows = rows.takeIf { it.isNotEmpty() }?.map { it.toWire() },
                    gone = gone.takeIf { it.isNotEmpty() },
                )
            }
    }

// Through the replies' render boundary (toWire): a bare token stays bare, a parameterised one keeps "<token>: <payload>", and a
// Generic failure answers provider_error with the redacted text in message.
private fun HydrationEvent.Failed.failedLine(seq: Long?): FailedEvent {
    val wire = error.toWire()
    return FailedEvent(seq = seq, path = path, error = errorText(wire.error), message = wire.message?.let(::errorText), retryScheduled = retryScheduled)
}

private fun HydrationEvent.Completed.completedLine(seq: Long?): CompletedEvent {
    val wireDirection = if (direction == HydrationEvent.Completed.Direction.UPLOAD) "upload" else "download"
    if (!ok) {
        return CompletedEvent(seq = seq, path = path, handleId = handleId, direction = wireDirection, ok = false, error = errorText(error?.message ?: "unknown"))
    }
    return CompletedEvent(
        seq = seq,
        path = path,
        handleId = handleId,
        direction = wireDirection,
        ok = true,
        skipped = skipped,
        cachePath = served?.cachePath?.toString(),
        excluded = served?.excluded ?: false,
        contentId = served?.contentId ?: landedContentId,
        etag = served?.etag,
        size = served?.size,
        entry = entry?.toWire(),
        landedEtag = landedEtag,
    )
}

// The error text of an event: a provider's exception message can quote a request URL whose query is a credential
// (a pre-authenticated download or upload URL). The stable tokens (`not_found`, `busy`, ...) pass unchanged.
private fun errorText(s: String): String = UrlRedaction.redact(s)
