@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonContentPolymorphicSerializer
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

@Serializable
data class MkdirReply(
    @EncodeDefault val ok: Boolean = true,
    val existed: Boolean = false,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class StatReply(
    @EncodeDefault val ok: Boolean = true,
    val entry: ListEntry,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `remote_modified_ms`, `remote_id`, and `etag` are always written; later optional fields are omitted when unset. */
@Serializable
data class ListEntry(
    val path: String,
    val size: Long,
    @SerialName("mtime_ms") val mtimeMs: Long,
    val hydrated: Boolean,
    val folder: Boolean,
    @SerialName("remote_modified_ms") val remoteModifiedMs: Long?,
    @SerialName("remote_id") val remoteId: String?,
    val etag: String?,
    @SerialName("content_id") val contentId: String? = null,
    @SerialName("pending_upload") val pendingUpload: Boolean,
    val error: Boolean,
    val excluded: Boolean = false,
    @SerialName("read_only") val readOnly: Boolean = false,
    @SerialName("trash_root") val trashRoot: Boolean = false,
    @SerialName("backups_root") val backupsRoot: Boolean = false,
    val blocked: String? = null,
    val view: String? = null,
    @SerialName("view_target") val viewTarget: String? = null,
    @SerialName("changed_by") val changedBy: String? = null,
    @SerialName("changed_at_ms") val changedAtMs: Long? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class LocateReply(
    @EncodeDefault val ok: Boolean = true,
    val items: List<LocateItem>,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** Wire discriminator is `state`; `Listed` always writes `path`. */
@Serializable(with = LocateItemSerializer::class)
sealed interface LocateItem {
    @Serializable
    data class Listed(
        @SerialName("remote_id") val remoteId: String,
        @EncodeDefault val state: String = "listed",
        val path: String?,
        @SerialName("is_folder") val isFolder: Boolean? = null,
    ) : LocateItem

    @Serializable
    data class Trashed(
        @SerialName("remote_id") val remoteId: String,
        @EncodeDefault val state: String = "trashed",
        @SerialName("is_folder") val isFolder: Boolean? = null,
    ) : LocateItem

    @Serializable
    data class Unknown(
        @SerialName("remote_id") val remoteId: String,
        @EncodeDefault val state: String = "unknown",
    ) : LocateItem
}

internal object LocateItemSerializer : JsonContentPolymorphicSerializer<LocateItem>(LocateItem::class) {
    override fun selectDeserializer(element: JsonElement): DeserializationStrategy<LocateItem> =
        when (val state = element.jsonObject["state"]?.jsonPrimitive?.content) {
            "listed" -> LocateItem.Listed.serializer()
            "trashed" -> LocateItem.Trashed.serializer()
            "unknown" -> LocateItem.Unknown.serializer()
            else -> throw IllegalArgumentException("hydration.locate item with unknown state: $state")
        }
}
