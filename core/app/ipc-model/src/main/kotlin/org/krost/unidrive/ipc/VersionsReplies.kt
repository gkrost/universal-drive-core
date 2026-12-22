@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class VersionEntry(
    val id: String,
    val current: Boolean,
    @SerialName("modified_ms") val modifiedMs: Long?,
    @SerialName("size_bytes") val sizeBytes: Long?,
    val author: String?,
    @SerialName("archived_ms") val archivedMs: Long?,
)

@Serializable
data class VersionsListReply(
    @EncodeDefault val ok: Boolean = true,
    val versions: List<VersionEntry>,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class VersionsRestoredReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val result: String = "restored",
    val path: String?,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
