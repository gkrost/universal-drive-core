@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject

/** hydration.last_synced's success: when the file was last synced. */
@Serializable
data class LastSyncedReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("mtime_ms") val mtimeMs: Long,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/**
 * hydration.set_times's success (#968): [mtimeMs] is the time the cloud now holds for the file, which the next hydration.list
 * lists. It can differ from the time asked: a provider rounds it (OneDrive to the second), and S3 lists the copy's own time.
 */
@Serializable
data class SetTimesReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("mtime_ms") val mtimeMs: Long,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** hydration.matches_local's success: `same` and `differs` name the [method] that decided, `unknown` the [reason] it could not. */
@Serializable
data class MatchesLocalReply(
    @EncodeDefault val ok: Boolean = true,
    val result: String,
    val method: String? = null,
    val reason: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/**
 * The success of an open (open_read, open_write) and of hydration.create: where the bytes are. `handle_id` only for an id the
 * daemon issued, `excluded` only when true, `content_id`, `etag` and `size` only where the open names the bytes it served.
 */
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

/** hydration.refuse_name's `"clear":true` success. */
@Serializable
data class ClearedReply(
    @EncodeDefault val ok: Boolean = true,
    val cleared: Boolean,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** hydration.cancel's success: whether anything was in flight. */
@Serializable
data class CancelledReply(
    @EncodeDefault val ok: Boolean = true,
    val cancelled: Boolean,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** hydration.handle_status: `unknown` (nothing recorded), or `done` with the `completed` event line the open ended with. */
@Serializable
data class HandleStatusReply(
    @EncodeDefault val ok: Boolean = true,
    val state: String,
    val completed: JsonElement? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** uploads.parent_gone.resolve's success: the [offered] or [acknowledged] row count, by [action]. */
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

/** A delete the sweep had already spent: `{"ok":true,"spent":true}`. */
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
 * gkrost/unidrive-cli#1330: a delete under a `sweep_id` was refused (the delete did not complete; a retry continues
 * it), but giving its item back could not be written: the item stays spent (a retry with the same `sweep_id` is
 * refused `sweep_item_not_landed` and deletes nothing, gkrost/unidrive-cli#1356). [refused] is the refusal's own token (`busy`, `not_empty`, `path_is_folder`,
 * `path_is_file`, `name_clash`); [reply] is the refusal this reply replaces, as an object, so its detail survives
 * (`not_empty` keeps its `reason` and `child`, `name_clash` its `sibling` and `reason`).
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

/** The `name_clash` refusal: the spelling it clashed with, and the `reason` where the clash is not a plain one. */
@Serializable
data class NameClashReply(
    @EncodeDefault val ok: Boolean = false,
    val error: String,
    val sibling: String? = null,
    val reason: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** An async open_read accepted: it runs on, and ends with a `completed` event. */
@Serializable
data class QueuedReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val queued: Boolean = true,
    @SerialName("handle_id") val handleId: String,
    val path: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** deletes.sweep_begin's success. */
@Serializable
data class SweepBeganReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("sweep_id") val sweepId: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** deletes.sweep_add's success: `received` while the list is incomplete, none once it is sealed. */
@Serializable
data class SweepAddedReply(
    @EncodeDefault val ok: Boolean = true,
    val sealed: Boolean,
    val received: Int? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** hydration.subscribe's success: where the stream stands, and `replay` (`complete` or `gap`) when `since_seq` asked for one. */
@Serializable
data class SubscribedReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("tail_seq") val tailSeq: Long,
    @SerialName("run_id") val runId: String,
    val replay: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/**
 * hydration.list's success. `complete` and `listed_at_ms` are written together (`listed_at_ms` null while the listing is not
 * complete); a listing that does not say is an [UnsaidListReply]. `next_cursor` only on a paged reply that has a next page.
 */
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

/** A listing that does not say whether it is whole (a view's folder): the entries alone, as before `complete` existed. */
@Serializable
data class UnsaidListReply(
    @EncodeDefault val ok: Boolean = true,
    val entries: List<ListEntry>,
    @SerialName("next_cursor") val nextCursor: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** view.page's success: the page's place, its entries as hydration.list writes them, `next_offset` or `end`, and how far to trust it. */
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
