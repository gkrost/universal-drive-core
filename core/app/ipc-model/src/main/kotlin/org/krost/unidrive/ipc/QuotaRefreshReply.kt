@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement

/** [quota] and [fromCache] are omitted for providers without account quota. */
@Serializable
data class QuotaRefreshReply(
    @EncodeDefault val ok: Boolean = true,
    val quota: JsonElement? = null,
    @SerialName("from_cache") val fromCache: Boolean? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
