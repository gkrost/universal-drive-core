@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonContentPolymorphicSerializer
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject

/** `stale_marker: true` is written only when the vault write committed but the sealing marker could not be removed. */
@Serializable
data class InternxtPasswordSetReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("stale_marker") val staleMarker: Boolean = false,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** [staleMarker] matches [InternxtPasswordSetReply]. */
@Serializable
data class InternxtPasswordClearReply(
    @EncodeDefault val ok: Boolean = true,
    val removed: Boolean,
    @SerialName("stale_marker") val staleMarker: Boolean = false,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** [untilMs] is set only for a timed pause. */
@Serializable
data class PausedState(
    val reason: String,
    @SerialName("since_ms") val sinceMs: Long,
    val auto: Boolean,
    @SerialName("until_ms") val untilMs: Long? = null,
)

@Serializable
data class PauseReply(
    @EncodeDefault val ok: Boolean = true,
    val paused: PausedState,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `null` where no attempt provided a value. */
@Serializable
data class MetricsPercentiles(
    val p50: Long?,
    val p95: Long?,
)

@Suppress("LongParameterList")
@Serializable
data class MetricsSeriesRow(
    @SerialName("minute_ms") val minuteMs: Long,
    val partial: Boolean,
    val provider: String,
    @SerialName("endpoint_class") val endpointClass: String,
    val attempts: Int,
    val outcomes: Map<String, Int>,
    val throttled: Int,
    val retries: Int,
    @SerialName("headers_ms") val headersMs: MetricsPercentiles,
    @SerialName("total_ms") val totalMs: MetricsPercentiles,
    @SerialName("bytes_up") val bytesUp: Long?,
    @SerialName("bytes_down") val bytesDown: Long?,
)

@Suppress("LongParameterList")
@Serializable
data class MetricsQueryReply(
    @EncodeDefault val ok: Boolean = true,
    val recording: Boolean,
    @SerialName("from_ms") val fromMs: Long,
    @SerialName("to_ms") val toMs: Long,
    @SerialName("step_ms") val stepMs: Long,
    @SerialName("has_data") val hasData: Boolean,
    val truncated: Boolean,
    @SerialName("incomplete_since_ms") val incompleteSinceMs: Long?,
    @SerialName("oldest_minute_ms") val oldestMinuteMs: Long?,
    @SerialName("endpoint_classes") val endpointClasses: List<String>,
    val series: List<MetricsSeriesRow>,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class EnumerateStartedReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("job_id") val jobId: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** Single-path replies set [ok] `true`; batch items omit it. */
@Suppress("LongParameterList")
@Serializable
data class IgnoreVerdict(
    val ok: Boolean? = null,
    val path: String,
    val excluded: Boolean,
    val ignored: Boolean,
    val layer: String?,
    val file: String?,
    val line: Int?,
    val pattern: String?,
    @SerialName("decided_at") val decidedAt: String?,
    val reason: String?,
    @SerialName("exclude_pattern") val excludePattern: String?,
) : IgnoreBatchItem

@Serializable
data class IgnoreItemRefusal(
    val path: String?,
    val error: String,
) : IgnoreBatchItem

@Serializable(with = IgnoreBatchItemSerializer::class)
sealed interface IgnoreBatchItem : IpcLine {
    override fun encode(): String =
        when (this) {
            is IgnoreVerdict -> IpcWire.encode(IgnoreVerdict.serializer(), this)
            is IgnoreItemRefusal -> IpcWire.encode(IgnoreItemRefusal.serializer(), this)
        }
}

object IgnoreBatchItemSerializer : JsonContentPolymorphicSerializer<IgnoreBatchItem>(IgnoreBatchItem::class) {
    override fun selectDeserializer(element: JsonElement): DeserializationStrategy<IgnoreBatchItem> =
        if ("error" in (element as JsonObject)) IgnoreItemRefusal.serializer() else IgnoreVerdict.serializer()
}

@Serializable
data class IgnoreBatchReply(
    @EncodeDefault val ok: Boolean = true,
    val results: List<IgnoreBatchItem>,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class TooManyPathsReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = "too_many_paths",
    val max: Int,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** [revoked] is `null` when nothing was asked of the provider. */
@Serializable
data class AuthLogoutReply(
    @EncodeDefault val ok: Boolean = true,
    val revoked: Boolean?,
    val revocation: String,
    @SerialName("credentials_removed") val credentialsRemoved: Boolean,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class UploadsPendingReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = "uploads_pending",
    val pending: Int,
    val failed: Int,
    val paths: List<String>,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
