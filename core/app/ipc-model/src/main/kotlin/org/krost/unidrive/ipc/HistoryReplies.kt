@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject

/** Unmeasured values are written as `null`, never 0; host-report fields (`source`..`firstPaths`) are omitted on engine rows. */
@Suppress("LongParameterList")
@Serializable
data class HistoryRowWire(
    @SerialName("operation_id") val operationId: String,
    val direction: String,
    val path: String,
    @SerialName("queued_at_ms") val queuedAtMs: Long,
    @SerialName("started_at_ms") val startedAtMs: Long?,
    @SerialName("finished_at_ms") val finishedAtMs: Long?,
    @SerialName("queue_wait_ms") val queueWaitMs: Long?,
    @SerialName("transfer_ms") val transferMs: Long?,
    @SerialName("bytes_total") val bytesTotal: Long?,
    @SerialName("bytes_done") val bytesDone: Long?,
    val result: String,
    @SerialName("error_class") val errorClass: String?,
    @SerialName("error_message") val errorMessage: String?,
    val attempts: Int?,
    @SerialName("max_attempts") val maxAttempts: Int?,
    @SerialName("next_try_at_ms") val nextTryAtMs: Long?,
    val source: String? = null,
    val operation: String? = null,
    val count: Int? = null,
    @SerialName("space_reason") val spaceReason: String? = null,
    @SerialName("first_paths") val firstPaths: List<String>? = null,
)

fun HistoryRowWire.toJsonObject(): JsonObject = IpcWire.json.encodeToJsonElement(HistoryRowWire.serializer(), this) as JsonObject

@Serializable
data class HistoryOrderWire(
    val field: String,
    val direction: String,
)

/** [order] and [liveKeyset] appear only when the request named an order; [nextCursor] is `null` on the last page. */
@Suppress("LongParameterList")
@Serializable
data class HistoryListReply(
    @EncodeDefault val ok: Boolean = true,
    val rows: List<HistoryRowWire>,
    val order: HistoryOrderWire? = null,
    @SerialName("live_keyset") val liveKeyset: Boolean? = null,
    @SerialName("next_cursor") val nextCursor: String?,
    @SerialName("tail_seq") val tailSeq: Long,
    val incomplete: Boolean,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class HistorySubscribedReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("tail_seq") val tailSeq: Long,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class HistoryRetryAcceptedReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val accepted: Boolean = true,
    @SerialName("operation_id") val operationId: String,
    @SerialName("request_id") val requestId: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class HistoryRecordedReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val recorded: Boolean = true,
    @SerialName("operation_id") val operationId: String,
    @SerialName("request_id") val requestId: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class RequestRefusalReply(
    @EncodeDefault val ok: Boolean = false,
    val error: String,
    @SerialName("request_id") val requestId: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class HistoryUnavailableReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = "history_unavailable",
    val reason: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
