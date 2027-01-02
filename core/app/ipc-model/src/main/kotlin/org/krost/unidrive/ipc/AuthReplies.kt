@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** Unauthenticated `daemon.status` reply. */
@Serializable
data class MinimalStatusReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("protocol_version") val protocolVersion: Int,
    @SerialName("engine_version") val engineVersion: String,
    @EncodeDefault @SerialName("auth_required") val authRequired: Boolean = true,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class HelloStepReply(
    @EncodeDefault val ok: Boolean = true,
    @EncodeDefault val step: Int = 1,
    val snonce: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class HelloProofReply(
    @EncodeDefault val ok: Boolean = true,
    val scope: String,
    @SerialName("protocol_version") val protocolVersion: Int,
    val proof: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ForbiddenReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = IpcErrorTokens.Forbidden.token,
    val scope: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `rate_limited` reply; [retryAfterMs] rides in its own field so [IpcErrorTokens.RateLimited] stays bare. */
@Serializable
data class RateLimitedReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = IpcErrorTokens.RateLimited.token,
    @SerialName("retry_after_ms") val retryAfterMs: Long,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** Presence refusal naming [verb]; [enrolled] is set only on `presence_required`. */
@Serializable
data class PresenceRefusalReply(
    @EncodeDefault val ok: Boolean = false,
    val error: String,
    val verb: String,
    val enrolled: Boolean? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class PresenceChallengeReply(
    @EncodeDefault val ok: Boolean = true,
    val nonce: String,
    @SerialName("expires_in_ms") val expiresInMs: Long,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class PresenceEnrolledReply(
    @EncodeDefault val ok: Boolean = true,
    val rotated: Boolean,
    val anchor: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/** `handler_threw` reply; [message] is redacted and sent only to full-scope connections. */
@Serializable
data class HandlerThrewReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = IpcErrorTokens.HandlerThrew.token,
    val verb: String,
    val message: String? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
