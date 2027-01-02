@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject

/** Same members and order as [encode]. */
fun IpcLine.toJsonObject(): JsonObject = IpcWire.json.parseToJsonElement(encode()) as JsonObject

/** [account] is omitted when the provider does not report one. */
@Serializable
data class SignedInReply(
    @EncodeDefault val ok: Boolean = true,
    val profile: String,
    @EncodeDefault val status: String = "authenticated",
    val account: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class SignInPendingReply(
    @EncodeDefault val ok: Boolean = true,
    val profile: String,
    @EncodeDefault val status: String = "pending",
    @SerialName("retry_after_seconds") val retryAfterSeconds: Long,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ShareCreatedReply(
    @EncodeDefault val ok: Boolean = true,
    val url: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class TrashRestoredReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val result: String = "restored",
    val path: String?,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class TrashListItem(
    val id: String,
    val name: String,
    @SerialName("is_folder") val isFolder: Boolean,
    @SerialName("original_path") val originalPath: String?,
    @SerialName("deleted_at_ms") val deletedAtMs: Long?,
    val size: Long?,
    @SerialName("parent_live") val parentLive: Boolean?,
)

/** [total] counts all items under the prefix, not just this page. */
@Serializable
data class TrashListReply(
    @EncodeDefault val ok: Boolean = true,
    val items: List<TrashListItem>,
    val total: Int,
    @SerialName("next_cursor") val nextCursor: String?,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
