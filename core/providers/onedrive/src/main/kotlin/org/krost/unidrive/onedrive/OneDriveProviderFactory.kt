package org.krost.unidrive.onedrive

import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.AccountName
import org.krost.unidrive.AccountOwner
import org.krost.unidrive.BeginAuthResult
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CompleteAuthResult
import org.krost.unidrive.ConfigurationException
import org.krost.unidrive.CredentialHealth
import org.krost.unidrive.ProviderFactory
import org.krost.unidrive.ProviderMetadata
import org.krost.unidrive.auth.CredentialLockedException
import org.krost.unidrive.auth.CredentialProtector
import org.krost.unidrive.auth.CredentialProtectors
import org.krost.unidrive.auth.CredentialStore
import org.krost.unidrive.auth.JwtExtractor
import org.krost.unidrive.auth.KeyedCredentialProtector
import org.krost.unidrive.http.SlowStreamPolicy
import org.krost.unidrive.onedrive.model.Drive
import org.krost.unidrive.onedrive.model.Token
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant

/**
 * [credentialProtector] keeps token.json and the pending device flow protected at rest: the vault-key seal (inert until
 * `vault seal-credentials on`) over the host's default (DPAPI, the macOS Keychain, on Linux the Secret Service where one
 * answers, else the owner-only file). A token file written before is rewritten protected on its first load.
 */
@Suppress("TooManyFunctions") // the interface's bare + properties overload pairs, and the device flow's own guarded steps; none of them hides another
open class OneDriveProviderFactory(
    private val credentialProtector: CredentialProtector? = CredentialProtectors.sealableAtRestDefault(),
) : ProviderFactory {
    override val id = "onedrive"

    private val retiredKeyWarned = java.util.concurrent.atomic.AtomicBoolean()

    override fun describeConnection(
        properties: Map<String, String?>,
        profileDir: Path,
    ): String {
        val tokenFile = profileDir.resolve("token.json")
        if (!Files.exists(tokenFile)) return "onedrive (no token)"
        return try {
            val token = storedToken(profileDir, credentialProtector) ?: return "onedrive (token unreadable)"
            val parts = mutableListOf<String>()
            // Email or UPN from the access token's JWT payload.
            val email =
                JwtExtractor.extractClaim(token.accessToken, "preferred_username")
                    ?: JwtExtractor.extractClaim(token.accessToken, "upn")
            if (email != null) parts += email
            val expiresAt = java.time.Instant.ofEpochMilli(token.expiresAt)
            val now = java.time.Instant.now()
            if (now.isAfter(expiresAt)) {
                parts += "token expired (refresh available)"
            } else {
                val minutes =
                    java.time.Duration
                        .between(now, expiresAt)
                        .toMinutes()
                parts += "token expires in ${minutes}m"
            }
            "onedrive (${parts.joinToString(", ")})"
        } catch (e: CredentialLockedException) {
            "onedrive (token locked: ${e.message})"
        } catch (_: Exception) {
            "onedrive (token unreadable)"
        }
    }

    override val metadata =
        ProviderMetadata(
            id = "onedrive",
            displayName = "Microsoft OneDrive",
            description = "Microsoft 365 personal and business cloud storage",
            authType = "OAuth2 (browser)",
            encryption = "Server-side (Microsoft-managed keys)",
            jurisdiction = "USA (with EU Data Boundary option)",
            gdprCompliant = true,
            cloudActExposure = true,
            signupUrl = null,
            tier = "Global",
            userRating = 4.5,
            benchmarkGrade = "A",
            maxConcurrentTransfers = 8,
            // The same 8 as the Graph client's throttle budget, stated so the size-aware download budget does not depend on the default.
            maxConcurrentSmallDownloads = 8,
            // Existing users have ~/OneDrive; title-casing the id would give ~/Onedrive and orphan it.
            syncRootDirName = "OneDrive",
        )

    override fun create(
        properties: Map<String, String?>,
        tokenPath: Path,
    ): CloudProvider {
        val authEndpoint = properties["authority_url"] ?: OneDriveConfig.DEFAULT_AUTH_ENDPOINT
        // The socket.io change channel: absent = on, "false" keeps polling only.
        val remoteNotifications = properties["remote_notifications"]?.toBooleanStrictOrNull() ?: true
        // include_shared is retired: read only to say so, once.
        if (properties["include_shared"] != null && retiredKeyWarned.compareAndSet(false, true)) {
            org.slf4j.LoggerFactory.getLogger(OneDriveProviderFactory::class.java).warn(
                "include_shared is retired and has no effect: add a shortcut to My files in OneDrive to sync a shared item; " +
                    "stored shared: rows stay held, and the local Shared folder can be removed by hand",
            )
        }
        val config =
            scopedConfig(tokenPath, authEndpoint, properties).copy(remoteNotifications = remoteNotifications)
        return OneDriveProvider(config)
    }

    override fun isAuthenticated(
        properties: Map<String, String?>,
        profileDir: Path,
    ): Boolean = Files.exists(profileDir.resolve("token.json"))

    // A token.json sealed under the vault key keeps the profile locked until vault.unlock.
    override fun needsCredentialSeal(profileDir: Path): Boolean = KeyedCredentialProtector.isSealed(profileDir.resolve("token.json"))

    override fun migrateCredentialFiles(profileDir: Path) =
        org.krost.unidrive.auth.CredentialFileMigration.migrate(profileDir, listOf("token.json", PENDING_DEVICE_FLOW_FILE), credentialProtector)

    override fun checkCredentialHealth(
        properties: Map<String, String?>,
        profileDir: Path,
    ): CredentialHealth {
        val tokenFile = profileDir.resolve("token.json")
        if (!Files.exists(tokenFile)) {
            return CredentialHealth.Missing("No token.json")
        }
        return try {
            val token = storedToken(profileDir, credentialProtector) ?: return CredentialHealth.Warning("token.json exists but could not be parsed")
            when {
                token.isExpired && token.refreshToken == null ->
                    // Nothing can renew it: expired, with zero time left (daemon.status reports `expired`).
                    CredentialHealth.ExpiresIn(0, "Access token expired, no refresh token — re-auth required", remainingMs = 0)
                token.isExpired ->
                    CredentialHealth.Ok // expired access token with refresh token is normal; authenticate() will refresh
                token.refreshToken != null ->
                    // A refresh token makes the credential fine: the ~1 h life of an access token is routine.
                    CredentialHealth.Ok
                else -> {
                    val remaining =
                        java.time.Duration.between(
                            java.time.Instant.now(),
                            java.time.Instant.ofEpochMilli(token.expiresAt),
                        )
                    val hoursRemaining = remaining.toHours()
                    if (hoursRemaining < 24) {
                        CredentialHealth.ExpiresIn(hoursRemaining, "${hoursRemaining}h", remainingMs = remaining.toMillis())
                    } else {
                        CredentialHealth.Ok
                    }
                }
            }
        } catch (e: CredentialLockedException) {
            // Locked: neither signed out nor unparseable; the message names the file and vault.unlock.
            CredentialHealth.Warning(e.message ?: "token.json is sealed; unlock the vault")
        } catch (e: org.krost.unidrive.auth.CredentialBackendUnavailableException) {
            // The Secret Service cannot be asked now (a locked keyring): waited for.
            CredentialHealth.Missing(e.message ?: "the Secret Service is unavailable", retryable = true)
        } catch (_: Exception) {
            CredentialHealth.Warning("token.json exists but could not be parsed")
        }
    }

    override fun supportsInteractiveAuth(): Boolean = true

    // The profile's authority_url decides where the device code is asked for (and the token refreshed): the personal authority
    // by default. The properties-less overloads keep that default for callers without profile properties.
    override suspend fun beginInteractiveAuth(profileDir: Path): BeginAuthResult = beginInteractiveAuth(profileDir, emptyMap())

    override suspend fun beginInteractiveAuth(
        profileDir: Path,
        properties: Map<String, String?>,
    ): BeginAuthResult {
        val config = beginConfig(profileDir, properties)
        val oauth = newOAuthServiceForBegin(profileDir, config)
        val deviceCode =
            try {
                oauth.getDeviceCode()
            } catch (e: Exception) {
                // No handle issued yet, so the registry cleanup cannot reach this HttpClient.
                oauth.close()
                throw e
            }

        val state =
            OneDriveDeviceFlowState(
                deviceCode = deviceCode.deviceCode,
                expiresAtMillis = System.currentTimeMillis() + deviceCode.expiresIn * 1000L,
                oauthService = oauth,
                profileDir = profileDir,
                intervalSeconds = deviceCode.interval.coerceAtLeast(1L),
            )
        val handle = OneDriveDeviceFlowRegistry.put(state)
        try {
            // A new flow replaces a pending one, even one sealed under a key this process lacks.
            pendingFlowStore(profileDir).saveReplacingSealed(
                PendingDeviceFlow(handle, state.deviceCode, state.expiresAtMillis, config.authEndpoint, state.intervalSeconds, config.applicationId),
            )
        } catch (e: java.io.IOException) {
            // The flow could not be kept for a later process; do not hand out a handle that cannot be completed.
            OneDriveDeviceFlowRegistry.remove(handle)
            oauth.close()
            throw e
        }

        // A work or school tenant with user consent off refuses the sign-in until its admin consents once, so the front-end
        // shows the admin-consent URL while the user's own wait is still running.
        val fields =
            linkedMapOf(
                "verification_uri" to JsonPrimitive(deviceCode.verificationUri),
                "user_code" to JsonPrimitive(deviceCode.userCode),
                "interval_seconds" to JsonPrimitive(deviceCode.interval),
                "expires_in" to JsonPrimitive(deviceCode.expiresIn),
                "message" to JsonPrimitive(deviceCode.message),
            )
        config.adminConsentUrl()?.let { fields["admin_consent_url"] = JsonPrimitive(it) }

        return BeginAuthResult.of(
            continuationHandle = handle,
            // Typed JsonPrimitive values, so numbers stay JSON numbers on the wire.
            fields = fields,
            expiresAt = Instant.ofEpochMilli(state.expiresAtMillis),
            retryAfterSeconds = deviceCode.interval,
        )
    }

    override suspend fun completeInteractiveAuth(
        profileDir: Path,
        continuationHandle: String,
        secret: String?,
    ): CompleteAuthResult = completeInteractiveAuth(profileDir, continuationHandle, secret, emptyMap())

    override suspend fun completeInteractiveAuth(
        profileDir: Path,
        continuationHandle: String,
        secret: String?,
        properties: Map<String, String?>,
    ): CompleteAuthResult {
        val state =
            OneDriveDeviceFlowRegistry.get(continuationHandle)
                ?: restorePendingFlow(profileDir, continuationHandle)
                ?: return CompleteAuthResult.Failure(
                    "Unknown or expired continuation_handle. Call auth_begin again.",
                    CompleteAuthResult.Reason.UNKNOWN_HANDLE,
                )

        if (System.currentTimeMillis() > state.expiresAtMillis) {
            finishFlow(profileDir, continuationHandle)
            state.oauthService.close()
            return CompleteAuthResult.Failure(
                "Device code expired. Call auth_begin again.",
                CompleteAuthResult.Reason.EXPIRED,
            )
        }

        val oauth = state.oauthService
        // pollOnceForToken catches its own network errors; an exception here is a malformed 2xx body or an unexpected error.
        val outcome: OAuthService.DevicePollOutcome =
            try {
                oauth.pollOnceForToken(state.deviceCode, state.intervalSeconds)
            } catch (e: Exception) {
                finishFlow(profileDir, continuationHandle)
                oauth.close()
                // Only the type: a decode error quotes the response it choked on, and that is a token response.
                return CompleteAuthResult.Failure("The token response could not be read (${e.javaClass.simpleName}). Call auth_begin again.")
            }

        return when (outcome) {
            is OAuthService.DevicePollOutcome.Pending -> {
                if (outcome.retryAfterSeconds != state.intervalSeconds) {
                    keepSlowerInterval(profileDir, continuationHandle, state, outcome.retryAfterSeconds)
                }
                CompleteAuthResult.Pending(outcome.retryAfterSeconds)
            }
            is OAuthService.DevicePollOutcome.Success -> {
                // The owner is read once, BEFORE the token is saved: another user than the one the profile's state belongs to
                // is refused and the stored token stays.
                val drive = fetchIdentity(profileDir, outcome.token)
                val refusal = ownerRefusal(AccountOwner.verdict(profileDir, drive?.accountId()))
                if (refusal != null) {
                    finishFlow(profileDir, continuationHandle)
                    oauth.close()
                    return refusal
                }
                try {
                    oauth.saveToken(outcome.token, signIn = true)
                } catch (e: Exception) {
                    finishFlow(profileDir, continuationHandle)
                    oauth.close()
                    return CompleteAuthResult.Failure("Token received but save failed: ${e.javaClass.simpleName}")
                }
                finishFlow(profileDir, continuationHandle)
                oauth.close()
                AccountOwner.record(profileDir, drive?.accountId())
                // A failed name lookup leaves no name (and drops an earlier account's) instead of failing the sign-in.
                val account = drive?.accountName()
                AccountName.write(profileDir, account)
                CompleteAuthResult.Success(account)
            }
            is OAuthService.DevicePollOutcome.Failed -> {
                finishFlow(profileDir, continuationHandle)
                oauth.close()
                CompleteAuthResult.Failure(outcome.message, outcome.reason)
            }
        }
    }

    override suspend fun cancelInteractiveAuth(continuationHandle: String) {
        val state = OneDriveDeviceFlowRegistry.remove(continuationHandle) ?: return
        state.oauthService.close()
        state.profileDir?.let { dir ->
            try {
                val store = pendingFlowStore(dir)
                if (store.load()?.handle == continuationHandle) store.delete()
            } catch (_: java.io.IOException) {
                // The device code expires on its own; a leftover file is rejected as expired.
            }
        }
    }

    private fun pendingFlowStore(profileDir: Path) =
        CredentialStore(profileDir, PENDING_DEVICE_FLOW_FILE, PendingDeviceFlow.serializer(), protector = credentialProtector)

    /** The flow [handle] began in an earlier process, with the authority it began at; null when there is none for that handle. */
    private fun restorePendingFlow(
        profileDir: Path,
        handle: String,
    ): OneDriveDeviceFlowState? {
        val pending = pendingFlowStore(profileDir).load() ?: return null
        if (pending.handle != handle) return null
        val config =
            OneDriveConfig(
                tokenPath = profileDir,
                authEndpoint = pending.authEndpoint ?: OneDriveConfig.DEFAULT_AUTH_ENDPOINT,
                // The device code was issued to this registration, even if the profile's application_id has changed since.
                applicationId = pending.applicationId ?: OneDriveConfig.DEFAULT_APP_ID,
                credentialProtector = credentialProtector,
            )
        val state =
            OneDriveDeviceFlowState(
                pending.deviceCode,
                pending.expiresAtMillis,
                newOAuthServiceForBegin(profileDir, config),
                profileDir,
                pending.intervalSeconds ?: DEFAULT_DEVICE_POLL_INTERVAL_SECONDS,
            )
        OneDriveDeviceFlowRegistry.putWithHandle(handle, state)
        return state
    }

    /** A `slow_down` raised the interval for every later poll, also of the next `auth complete` (RFC 8628 section 3.5). */
    private fun keepSlowerInterval(
        profileDir: Path,
        handle: String,
        state: OneDriveDeviceFlowState,
        intervalSeconds: Long,
    ) {
        OneDriveDeviceFlowRegistry.putWithHandle(handle, state.copy(intervalSeconds = intervalSeconds))
        try {
            val store = pendingFlowStore(profileDir)
            val pending = store.load()
            if (pending?.handle == handle) store.save(pending.copy(intervalSeconds = intervalSeconds))
        } catch (_: java.io.IOException) {
            // The process that keeps polling holds the raise in memory; only a later process would start lower again.
        }
    }

    private fun finishFlow(
        profileDir: Path,
        handle: String,
    ) {
        OneDriveDeviceFlowRegistry.remove(handle)
        try {
            pendingFlowStore(profileDir).delete()
        } catch (_: java.io.IOException) {
            // The device code expires on its own; a leftover file is rejected as expired.
        }
    }

    /** `GET /me/drive` of [token], for the owner's id and name; null when it cannot be read. Never logged. */
    internal suspend fun fetchIdentity(
        profileDir: Path,
        token: Token,
    ): Drive? =
        try {
            newGraphApiForIdentity(profileDir, token).use { api -> api.getDrive() }
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (_: Exception) {
            null
        }

    /** Test seam for the `/me/drive` lookup at sign-in, as [newOAuthServiceForBegin]. */
    internal open fun newGraphApiForIdentity(
        profileDir: Path,
        token: Token,
    ): GraphApiService = GraphApiService(OneDriveConfig(tokenPath = profileDir, credentialProtector = credentialProtector)) { _, _ -> token.accessToken }

    /** Test seam: tests inject a MockEngine-backed HttpClient. */
    internal open fun newOAuthServiceForBegin(
        profileDir: Path,
        config: OneDriveConfig,
    ): OAuthService = OAuthService(config)

    /** The config the sign-in runs with: the profile's authority_url and application_id, else the personal defaults, over this factory's protector. */
    private fun beginConfig(
        profileDir: Path,
        properties: Map<String, String?>,
    ): OneDriveConfig =
        scopedConfig(
            profileDir,
            properties["authority_url"]?.trim()?.takeIf { it.isNotEmpty() } ?: OneDriveConfig.DEFAULT_AUTH_ENDPOINT,
            properties,
        )

    // Both sign-in paths build on this, so one profile asks one scope set.
    private fun scopedConfig(
        tokenPath: Path,
        authEndpoint: String,
        properties: Map<String, String?>,
    ): OneDriveConfig =
        OneDriveConfig(
            applicationId = applicationIdOf(properties),
            tokenPath = tokenPath,
            authEndpoint = authEndpoint,
            webhookEnabled = properties["webhook"]?.toBoolean() ?: false,
            oauthRedirectHost = OneDriveConfig.resolveRedirectHost(properties[OneDriveConfig.REDIRECT_HOST_KEY]),
            credentialProtector = credentialProtector,
            uploadFragmentMib = OneDriveConfig.resolveUploadFragmentMib(properties[OneDriveConfig.UPLOAD_FRAGMENT_KEY]),
            slowStreamRedial = SlowStreamPolicy.resolve(properties[SlowStreamPolicy.KEY]),
        )

    private fun applicationIdOf(properties: Map<String, String?>): String {
        // A typo would break the sign-in far from where it was typed, so a non-GUID is refused at the first read.
        val raw = properties["application_id"] ?: return OneDriveConfig.DEFAULT_APP_ID
        val value = raw.trim()
        if (value.isEmpty()) return OneDriveConfig.DEFAULT_APP_ID
        if (!APPLICATION_ID_GUID.matches(value)) {
            throw ConfigurationException(id, "'application_id' must be a Microsoft app registration (client) id GUID, got '$raw'")
        }
        return value
    }
}

// A client id is a GUID as Entra issues them.
private val APPLICATION_ID_GUID = Regex("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

private fun storedToken(
    profileDir: Path,
    protector: CredentialProtector?,
): Token? = CredentialStore(profileDir, "token.json", Token.serializer(), protector = protector).load()
