@file:OptIn(ExperimentalSerializationApi::class)

package org.krost.unidrive.ipc

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonElement

/**
 * daemon.status's success, the largest reply of the wire (gkrost/unidrive-cli#266). The members in the order the
 * corpus pins them; every health object after `enumeration` rides as its pre-built [JsonElement] (the daemon's
 * builders write them member by member), the scalars are typed. A member without a default is always written —
 * `engine_build_time_ms`, `refresh_job_id`, `upload_concurrency` and the `*_limit_kib` members as an explicit `null`
 * where the daemon has no value. A member with a default is written only when set: the optional objects (`quota`,
 * `requests`, `state_recovery`, `trash`, `backups`, `views`, `remote_incomplete`, `delete_sweep`, `paused`,
 * `state_rows`) are absent where the daemon has nothing to report, and `locked` is absent while the vault data is
 * available — the additive omission of the contract, so a reply that does not use a newer member is the line an
 * older client always read.
 */
@Suppress("LongParameterList") // one member per wire field, in the wire's order
@Serializable
data class DaemonStatusReply(
    @EncodeDefault val ok: Boolean = true,
    @SerialName("protocol_version") val protocolVersion: Int,
    @SerialName("contract_level") val contractLevel: Int,
    @SerialName("engine_version") val engineVersion: String,
    @SerialName("engine_build_time_ms") val engineBuildTimeMs: Long?,
    val mode: String,
    val capabilities: List<String>,
    val presence: PresenceStatus,
    @SerialName("uptime_ms") val uptimeMs: Long,
    @SerialName("clients_connected") val clientsConnected: Int,
    @SerialName("refresh_in_flight") val refreshInFlight: Boolean,
    @SerialName("refresh_job_id") val refreshJobId: String?,
    @SerialName("sync_paths") val syncPaths: List<String>,
    val provider: String,
    @SerialName("provider_name") val providerName: String,
    val authenticated: Boolean,
    val enumeration: JsonElement,
    @SerialName("poll_interval_ms") val pollIntervalMs: Long,
    val quota: JsonElement? = null,
    val uploads: JsonElement? = null,
    val cache: JsonElement? = null,
    @SerialName("provider_health") val providerHealth: JsonElement,
    val requests: JsonElement? = null,
    @SerialName("credential_health") val credentialHealth: JsonElement,
    @SerialName("state_recovery") val stateRecovery: JsonElement? = null,
    val auth: JsonElement,
    val notifications: JsonElement,
    val ignore: JsonElement? = null,
    val trash: JsonElement? = null,
    val backups: JsonElement? = null,
    val views: JsonElement? = null,
    @SerialName("remote_incomplete") val remoteIncomplete: JsonElement? = null,
    @SerialName("delete_sweep") val deleteSweep: JsonElement? = null,
    val paused: JsonElement? = null,
    val locked: Boolean = false,
    @SerialName("upload_concurrency") val uploadConcurrency: Int?,
    @SerialName("transfer_budget") val transferBudget: Int,
    @SerialName("upload_budget") val uploadBudget: Int,
    @SerialName("max_clients") val maxClients: Int,
    @SerialName("max_request_bytes") val maxRequestBytes: Int,
    @SerialName("bandwidth_limit_kib") val bandwidthLimitKib: Int?,
    @SerialName("download_limit_kib") val downloadLimitKib: Int?,
    @SerialName("upload_limit_kib") val uploadLimitKib: Int?,
    @SerialName("download_stall_timeout") val downloadStallTimeout: JsonElement,
    val ipc: JsonElement,
    @SerialName("state_rows") val stateRows: StateRows? = null,
) : IpcLine {
    override fun encode(): String = IpcWire.encode(serializer(), this)
}

/**
 * The `presence` member of daemon.status (gkrost/unidrive-cli#798): the policy of the run and whether an anchor is
 * enrolled. Both members are always written.
 */
@Serializable
data class PresenceStatus(
    val policy: String,
    val enrolled: Boolean,
)

/**
 * The `state_rows` member of daemon.status (gkrost/unidrive-cli#607): the live rows and the tombstones of
 * state.db. Present only where a database is open; the read behind it never fails the reply.
 */
@Serializable
data class StateRows(
    val live: Long,
    val dead: Long,
)
