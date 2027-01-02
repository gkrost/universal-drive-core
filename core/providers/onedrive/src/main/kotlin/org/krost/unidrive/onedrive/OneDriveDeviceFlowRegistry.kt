package org.krost.unidrive.onedrive

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/** Per-handle device-flow state; every terminal outcome must remove the handle and close [oauthService]. */
internal data class OneDriveDeviceFlowState(
    val deviceCode: String,
    val expiresAtMillis: Long,
    val oauthService: OAuthService,
    val profileDir: java.nio.file.Path? = null,
    val intervalSeconds: Long = DEFAULT_DEVICE_POLL_INTERVAL_SECONDS,
)

internal object OneDriveDeviceFlowRegistry {
    private val states: ConcurrentHashMap<String, OneDriveDeviceFlowState> = ConcurrentHashMap()

    fun put(state: OneDriveDeviceFlowState): String {
        val handle = UUID.randomUUID().toString()
        states[handle] = state
        return handle
    }

    fun putWithHandle(
        handle: String,
        state: OneDriveDeviceFlowState,
    ) {
        states[handle] = state
    }

    fun get(handle: String): OneDriveDeviceFlowState? = states[handle]

    fun remove(handle: String): OneDriveDeviceFlowState? = states.remove(handle)

    internal fun sizeForTest(): Int = states.size
}

/** Persisted device-code flow shared between `auth begin` and `auth complete` via CredentialStore; deleted on terminal outcome. */
@kotlinx.serialization.Serializable
internal data class PendingDeviceFlow(
    val handle: String,
    val deviceCode: String,
    val expiresAtMillis: Long,
    // Null in older files defaults to the personal authority / default app registration / RFC poll interval.
    val authEndpoint: String? = null,
    val intervalSeconds: Long? = null,
    val applicationId: String? = null,
)

internal const val PENDING_DEVICE_FLOW_FILE = "device-flow.json"
