@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class LogLevelGroupState(
    val group: String,
    val level: String,
    val configured: String,
    @EncodeDefault @SerialName("revert_at_ms") val revertAtMs: Long? = null,
)

@Serializable
data class LogLevelReply(
    @EncodeDefault val ok: Boolean = true,
    val groups: List<LogLevelGroupState>,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class DiagReply(
    @EncodeDefault val ok: Boolean = true,
    val action: String,
    val report: String? = null,
    @SerialName("jfr_path") val jfrPath: String? = null,
    @SerialName("stops_at_ms") val stopsAtMs: Long? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
