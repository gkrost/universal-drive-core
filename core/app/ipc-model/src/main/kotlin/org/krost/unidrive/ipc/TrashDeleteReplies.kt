@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** `trash.empty`'s success: [result] `emptied` or `queued`, [count] the items at listing time. */
@Serializable
data class TrashEmptyReply(
    @EncodeDefault val ok: Boolean = true,
    val result: String,
    val count: Int,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `trash.empty` refused, nothing deleted: the trash holds [count] items and, when `expected_bytes` was sent, [fileBytes]. */
@Serializable
data class TrashChangedReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = IpcErrorTokens.TrashChanged.token,
    val count: Int,
    @SerialName("file_bytes") val fileBytes: Long? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `trash.purge`'s success: [count] items purged, [skipped] no longer in the trash when the provider looked again. */
@Serializable
data class TrashPurgedReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val result: String = "purged",
    val count: Int,
    val skipped: Int,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `trash.purge` refused because [ids] name no single item of the trash; nothing was purged. */
@Serializable
data class TrashNotInTrashReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = IpcErrorTokens.NotInTrash.token,
    val ids: List<String>,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
