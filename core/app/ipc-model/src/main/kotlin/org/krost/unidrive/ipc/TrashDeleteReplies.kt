@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class TrashEmptyReply(
    @EncodeDefault val ok: Boolean = true,
    val result: String,
    val count: Int,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class TrashChangedReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = IpcErrorTokens.TrashChanged.token,
    val count: Int,
    @SerialName("file_bytes") val fileBytes: Long? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class TrashPurgedReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val result: String = "purged",
    val count: Int,
    val skipped: Int,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class TrashNotInTrashReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = IpcErrorTokens.NotInTrash.token,
    val ids: List<String>,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
