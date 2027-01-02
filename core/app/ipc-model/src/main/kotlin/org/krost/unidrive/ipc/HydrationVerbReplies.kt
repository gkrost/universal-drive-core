@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject

@Serializable
data class LastSyncedReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("mtime_ms") val mtimeMs: Long,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** [mtimeMs] is the cloud's stored time, which may differ from the request (e.g. OneDrive rounding, S3 copy time). */
@Serializable
data class SetTimesReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("mtime_ms") val mtimeMs: Long,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `same`/`differs` set [method]; `unknown` sets [reason]. */
@Serializable
data class MatchesLocalReply(
    @EncodeDefault val ok: Boolean = true,
    val result: String,
    val method: String? = null,
    val reason: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** Success reply for `open_read`, `open_write`, and `hydration.create`. */
@Serializable
data class OpenReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("cache_path") val cachePath: String,
    @SerialName("handle_id") val handleId: String? = null,
    val excluded: Boolean = false,
    @SerialName("content_id") val contentId: String? = null,
    val etag: String? = null,
    val size: Long? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ClearedReply(
    @EncodeDefault val ok: Boolean = true,
    val cleared: Boolean,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class CancelledReply(
    @EncodeDefault val ok: Boolean = true,
    val cancelled: Boolean,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `state` is `unknown` or `done` (with the final `completed` event line). */
@Serializable
data class HandleStatusReply(
    @EncodeDefault val ok: Boolean = true,
    val state: String,
    val completed: JsonElement? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ParentGoneResolvedReply(
    @EncodeDefault val ok: Boolean = true,
    val folder: String,
    val action: String,
    val offered: Int? = null,
    val acknowledged: Int? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class SpentReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val spent: Boolean = true,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class WriteAttemptsReply(
    @EncodeDefault val ok: Boolean = true,
    val accepted: List<WriteAttemptItem>,
    @SerialName("accepted_more") val acceptedMore: Int,
    val recoverable: List<WriteAttemptItem>,
    @SerialName("recoverable_more") val recoverableMore: Int,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class WriteAttemptItem(
    @SerialName("attempt_id") val attemptId: String,
    val rev: Int,
    val path: String,
    val state: String,
    val reason: String? = null,
    val base: String? = null,
    @SerialName("started_at_ms") val startedAtMs: Long,
    val bytes: Long,
    val file: String? = null,
)

/**
 * A refused sweep delete whose unspend write failed; the item stays spent (`sweep_item_not_landed` on retry).
 * [refused] is the original refusal token and [reply] preserves its detail object.
 */
@Serializable
data class SweepUnspendFailedReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = "sweep_unspend_failed",
    val refused: String,
    val reply: JsonObject,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** hydration.rmdir's `not_empty` refusal; `reason`, `child` and `changed_fields` ride on it where the refusal knows them. */
@Serializable
data class NotEmptyReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = "not_empty",
    val reason: String? = null,
    val child: String? = null,
    @SerialName("changed_fields") val changedFields: List<String>? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class NameClashReply(
    @EncodeDefault val ok: Boolean = false,
    val error: String,
    val sibling: String? = null,
    val reason: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class QueuedReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val queued: Boolean = true,
    @SerialName("handle_id") val handleId: String,
    val path: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class SweepBeganReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("sweep_id") val sweepId: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class SweepAddedReply(
    @EncodeDefault val ok: Boolean = true,
    val sealed: Boolean,
    val received: Int? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class SubscribedReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("tail_seq") val tailSeq: Long,
    @SerialName("run_id") val runId: String,
    val replay: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** [listedAtMs] is `null` while incomplete; omit [complete] via [UnsaidListReply] when unknown. */
@Serializable
data class ListReply(
    @EncodeDefault val ok: Boolean = true,
    val entries: List<ListEntry>,
    val complete: Boolean,
    @SerialName("listed_at_ms") val listedAtMs: Long?,
    @SerialName("next_cursor") val nextCursor: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class UnsaidListReply(
    @EncodeDefault val ok: Boolean = true,
    val entries: List<ListEntry>,
    @SerialName("next_cursor") val nextCursor: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ViewPageReply(
    @EncodeDefault val ok: Boolean = true,
    val kind: String,
    val offset: Int,
    val entries: List<ListEntry>,
    val skipped: Int,
    @SerialName("next_offset") val nextOffset: Int? = null,
    val end: Boolean = false,
    val state: String,
    @SerialName("as_of_ms") val asOfMs: Long?,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
