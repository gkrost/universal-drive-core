package org.krost.unidrive.onedrive

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * Per-handle device-flow state for OneDrive's interactive auth, owned by the provider because it owns the OAuthService
 * (and its HttpClient). Every terminal outcome of a registered handle (success, any failure, cancel) must
 * [OneDriveDeviceFlowRegistry.remove] it and close its oauthService; only Pending keeps the state.
 */
internal data class OneDriveDeviceFlowState(
    val deviceCode: String,
    val expiresAtMillis: Long,
    val oauthService: OAuthService,
    /** The profile folder holding the flow's [PendingDeviceFlow] file, so a cancel can delete it too. */
    val profileDir: java.nio.file.Path? = null,
    /** The wait between polls: the server's interval, raised by each `slow_down` (RFC 8628 section 3.5). */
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

    /** Test only: asserts that no state stays behind after a terminal outcome. */
    internal fun sizeForTest(): Int = states.size
}

/**
 * The device-code flow across processes (`auth begin` and `auth complete` are separate ones), kept in the profile folder
 * through [org.krost.unidrive.auth.CredentialStore] (atomic, owner-only) and deleted at every terminal outcome. The device
 * code is the secret that redeems the token once the user has approved the sign-in.
 */
@kotlinx.serialization.Serializable
internal data class PendingDeviceFlow(
    val handle: String,
    val deviceCode: String,
    val expiresAtMillis: Long,
    // The device code is valid only at the authority the flow began at, even if the profile's has changed. Null (an older
    // file): the personal authority.
    val authEndpoint: String? = null,
    // Keeps a server's slow_down across processes. Null (an older file): the RFC's default.
    val intervalSeconds: Long? = null,
    // The code was issued to this app registration, so poll with it. Null (an older file): the default registration.

    val applicationId: String? = null,
)

internal const val PENDING_DEVICE_FLOW_FILE = "device-flow.json"
