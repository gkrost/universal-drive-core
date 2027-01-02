@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** `hydration.subscribe` events (`docs/dev/specs/ipc-write-protocol.md` section 4); `seq` is omitted on `sync.subscribe`. */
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

/** [handleId] is absent for `hydrate`; [bytesTotal] is 0 when unknown. */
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

/** Staging file of a streamed `open_read` is readable up to its length; [size] is 0 when unknown. */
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

/** [message] holds redacted provider text for `provider_error`; [retryScheduled] is upload-only. */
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

/** Handle-scoped transfer end; success may include [skipped], [entry], or async `open_read` fields. */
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

/** Either [full] or [paths], with optional [moved], [rows], and [gone]. */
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
