@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
data class ScopeGetReply(
    @EncodeDefault val ok: Boolean = true,
    val included: List<String>,
    val version: String,
    val excluded: List<String>? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ScopeVersionConflictReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = "version_conflict",
    val included: List<String>,
    val version: String,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ScopeRemoveLocally(
    val folders: Int,
    val placeholders: Int,
    @SerialName("offline_copies") val offlineCopies: Int,
)

@Serializable
data class ScopeUnsynced(
    val count: Int,
    val paths: List<String>,
)

@Serializable
data class ScopeEffectWire(
    val leaving: List<String>,
    @SerialName("leaving_more") val leavingMore: Int,
    val entering: List<String>,
    @SerialName("remove_locally") val removeLocally: ScopeRemoveLocally,
    val unsynced: ScopeUnsynced,
    @SerialName("re_enumerate") val reEnumerate: Boolean,
)

@Serializable
data class ScopeSetReply(
    @EncodeDefault val ok: Boolean = true,
    val applied: Boolean,
    val included: List<String>,
    val version: String,
    @SerialName("previous_version") val previousVersion: String,
    val effect: ScopeEffectWire,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

@Serializable
data class ScopeRefusedReply(
    @EncodeDefault val ok: Boolean = false,
    @EncodeDefault val error: String = "unsynced_in_removed_scope",
    val effect: ScopeEffectWire,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}
