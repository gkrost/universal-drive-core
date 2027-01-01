@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/**
 * The lines of the `hydration.subscribe` stream (docs/dev/specs/ipc-write-protocol.md section 4). Every event is `event`, then
 * `seq` where the stream numbers it (the sync.subscribe copy of the same event has none), then its own members.
 */
sealed interface HydrationEventLine : IpcLine {
    val seq: Long?
}

@Serializable
data class HydratingEvent(
    @EncodeDefault val event: String = "hydrating",
    override val seq: Long? = null,
    val path: String,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class HydratedEvent(
    @EncodeDefault val event: String = "hydrated",
    override val seq: Long? = null,
    val path: String,
    val bytes: Long,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class DehydratedEvent(
    @EncodeDefault val event: String = "dehydrated",
    override val seq: Long? = null,
    val path: String,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class SkippedEvent(
    @EncodeDefault val event: String = "skipped",
    override val seq: Long? = null,
    val path: String,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class QueuedEvent(
    @EncodeDefault val event: String = "queued",
    override val seq: Long? = null,
    val path: String,
    @SerialName("handle_id") val handleId: String? = null,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class UploadingEvent(
    @EncodeDefault val event: String = "uploading",
    override val seq: Long? = null,
    val path: String,
    @SerialName("handle_id") val handleId: String,
    @SerialName("bytes_done") val bytesDone: Long,
    @SerialName("bytes_total") val bytesTotal: Long,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** [handleId] is absent for a `hydrate`'s progress; [bytesTotal] is 0 where the size is unknown. */
@Serializable
data class DownloadingEvent(
    @EncodeDefault val event: String = "downloading",
    override val seq: Long? = null,
    val path: String,
    @SerialName("handle_id") val handleId: String? = null,
    @SerialName("bytes_done") val bytesDone: Long,
    @SerialName("bytes_total") val bytesTotal: Long,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** #1407: the staging file of a streamed `open_read` can be read up to its length; [size] is the row's (0: unknown). */
@Serializable
data class StreamReadyEvent(
    @EncodeDefault val event: String = "stream_ready",
    override val seq: Long? = null,
    val path: String,
    @SerialName("handle_id") val handleId: String,
    @SerialName("staging_path") val stagingPath: String,
    val size: Long,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** [message] carries the provider's redacted text beside `provider_error`; [retryScheduled] is an upload's. */
@Serializable
data class FailedEvent(
    @EncodeDefault val event: String = "failed",
    override val seq: Long? = null,
    val path: String,
    val error: String,
    val message: String? = null,
    @SerialName("retry_scheduled") val retryScheduled: Boolean? = null,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/**
 * A handle-scoped transfer's end. A success may carry [skipped], an upload's [entry], or what an async `open_read` served
 * ([cachePath] and the members after it, as its synchronous reply writes them); a failure carries [error].
 */
@Serializable
data class CompletedEvent(
    @EncodeDefault val event: String = "completed",
    override val seq: Long? = null,
    val path: String,
    @SerialName("handle_id") val handleId: String,
    val direction: String,
    val ok: Boolean,
    val skipped: Boolean = false,
    @SerialName("cache_path") val cachePath: String? = null,
    val excluded: Boolean = false,
    @SerialName("content_id") val contentId: String? = null,
    val etag: String? = null,
    val size: Long? = null,
    val entry: ListEntry? = null,
    @SerialName("landed_etag") val landedEtag: String? = null,
    val error: String? = null,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encodeWithFreeTextError(serializer(), this)
}

/** [untilMs] only for a timed pause. */
@Serializable
data class PausedEvent(
    @EncodeDefault val event: String = "paused",
    override val seq: Long? = null,
    val reason: String,
    @SerialName("since_ms") val sinceMs: Long,
    val auto: Boolean,
    @SerialName("until_ms") val untilMs: Long? = null,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ResumedEvent(
    @EncodeDefault val event: String = "resumed",
    override val seq: Long? = null,
    val reason: String? = null,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ScopeChangedEvent(
    @EncodeDefault val event: String = "scope.changed",
    override val seq: Long? = null,
    val included: List<String>,
    val version: String,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class MovedPath(
    val from: String,
    val to: String,
)

/** Either [full] (too many changed paths to list) or [paths], with [moved] where there is a rename and [rows] and [gone] after a small change. */
@Serializable
data class ViewInvalidatedEvent(
    @EncodeDefault val event: String = "view.invalidated",
    override val seq: Long? = null,
    val paths: List<String>? = null,
    val full: Boolean = false,
    val moved: List<MovedPath>? = null,
    val rows: List<ListEntry>? = null,
    val gone: List<String>? = null,
) : HydrationEventLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
