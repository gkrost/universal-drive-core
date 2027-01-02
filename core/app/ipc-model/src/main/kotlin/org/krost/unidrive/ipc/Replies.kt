@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.Serializable

@Serializable
data class OkReply(
    @EncodeDefault val ok: Boolean = true,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** Refusal reply; provider free text uses [IpcErrorTokens.ProviderError] with redacted text in [message]. */
@Serializable
data class ErrorReply(
    @EncodeDefault val ok: Boolean = false,
    val error: String,
    val message: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
