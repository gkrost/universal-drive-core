package org.krost.unidrive.onedrive

import io.ktor.client.*
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.request.*
import io.ktor.client.request.forms.*
import io.ktor.client.statement.*
import io.ktor.http.*
import kotlinx.coroutines.delay
import kotlinx.serialization.json.Json
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CompleteAuthResult
import org.krost.unidrive.HttpDefaults
import org.krost.unidrive.TransientNetworkException
import org.krost.unidrive.auth.CredentialStore
import org.krost.unidrive.auth.Pkce
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.onedrive.model.*
import java.util.concurrent.TimeUnit

/**
 * The OAuth HTTP client. UD-204: HttpTimeout, so a slow-loris OAuth endpoint can't hang the auth flow indefinitely. It uses
 * the same HttpDefaults values as the other Ktor clients in the tree; the four-class metadata/upload/download/auth matrix
 * proposed in the ticket body is deferred to a follow-up that touches all providers together.
 *
 * [engine] replaces only the transport (a test's MockEngine), never the timeouts (the review of gkrost/unidrive-cli#1092).
 */
internal fun oauthHttpClient(engine: HttpClientEngine? = null): HttpClient {
    val configure: HttpClientConfig<*>.() -> Unit = {
        install(HttpTimeout) {
            connectTimeoutMillis = HttpDefaults.CONNECT_TIMEOUT_MS
            socketTimeoutMillis = HttpDefaults.SOCKET_TIMEOUT_MS
            requestTimeoutMillis = HttpDefaults.REQUEST_TIMEOUT_MS
        }
    }
    return if (engine != null) HttpClient(engine, configure) else org.krost.unidrive.http.unidriveHttpClient(configure = configure)
}

class OAuthService(
    private val config: OneDriveConfig,
    // UD-014: this is a default-valued constructor arg so test code can
    // pass a Ktor MockEngine-backed HttpClient (via OneDriveProviderFactory's
    // newOAuthServiceForBegin hook). Production code uses the default.
    private val httpClient: HttpClient = oauthHttpClient(),
) : AutoCloseable {
    private val log = org.slf4j.LoggerFactory.getLogger(OAuthService::class.java)
    private val json = Json { ignoreUnknownKeys = true }

    companion object {
        private const val TOKEN_FILE = "token.json"
    }

    /**
     * The scope string the authorize and device-code requests carry: the OIDC scopes around the Graph scopes the
     * config names ([OneDriveConfig.requestedGraphScopes]).
     */
    internal val scopes: String = (listOf("openid", "offline_access") + config.requestedGraphScopes()).joinToString(" ")

       private val credentialStore: CredentialStore<Token> =
        CredentialStore(
            dir = config.tokenPath,
            fileName = TOKEN_FILE,
            serializer = Token.serializer(),
            validate = { it.hasPlausibleAccessTokenShape() },
            protector = config.credentialProtector,
        )

    suspend fun loadToken(): Token? = credentialStore.load()

    /**
     * [signIn] true for a sign-in: fresh credentials may replace a token.json sealed under a key this process lacks
     * (#797). A refresh keeps the strict save, so a locked process never downgrades a sealed file.
     */
    suspend fun saveToken(
        token: Token,
        signIn: Boolean = false,
    ) {
        if (signIn) credentialStore.saveReplacingSealed(token) else credentialStore.save(token)
    }

    /** Removes the stored token, and its protected copy when [OneDriveConfig.credentialProtector] is set. */
    fun deleteToken() {
        credentialStore.delete()
    }

    /** Returns (authorizationUrl, pkceVerifier). Caller must pass verifier to exchangeCodeForToken(). */
    fun getAuthorizationUrl(state: String): Pair<String, String> {
        val verifier = generateCodeVerifier()
        val challenge = generateCodeChallenge(verifier)
        val url =
            URLBuilder("${config.authEndpoint}/authorize")
                .apply {
                    parameters.append("client_id", config.applicationId)
                    parameters.append("response_type", "code")
                    parameters.append("redirect_uri", config.redirectUri)
                    parameters.append("scope", scopes)
                    parameters.append("state", state)
                    parameters.append("code_challenge", challenge)
                    parameters.append("code_challenge_method", "S256")
                    parameters.append("prompt", "select_account")
                }.buildString()
        return Pair(url, verifier)
    }

    private fun generateCodeVerifier(): String = Pkce.generateVerifier()

    private fun generateCodeChallenge(verifier: String): String = Pkce.generateChallenge(verifier)

    suspend fun exchangeCodeForToken(
        code: String,
        pkceVerifier: String,
    ): Token {
        // UD-311: route through the retry helper so a TLS handshake blip during
        // the browser-callback code-exchange doesn't cost the user a re-auth.
        val response =
            postWithFlakeRetry("exchangeCodeForToken") {
                Parameters
                    .build {
                        append("client_id", config.applicationId)
                        append("code", code)
                        append("redirect_uri", config.redirectUri)
                        append("grant_type", "authorization_code")
                        append("code_verifier", pkceVerifier)
                    }.formUrlEncode()
            }

        if (!response.status.isSuccess()) {
            val error = response.bodyAsText()
            throw AuthenticationException("Failed to exchange code for token: $error")
        }

        val tokenResponse = json.decodeTokenResponse(response.bodyAsText())
        val token = tokenResponse.toToken()
        if (!token.hasPlausibleAccessTokenShape()) {
            throw AuthenticationException(
                "Code-exchange endpoint returned 2xx with a suspiciously short access_token " +
                    "(length=${token.accessToken.length}). UD-312 guard — retry.",
            )
        }
        return token
    }

    suspend fun getDeviceCode(): DeviceCodeResponse {
        val response =
            httpClient.post("${config.authEndpoint}/devicecode") {
                contentType(ContentType.Application.FormUrlEncoded)
                setBody(
                    Parameters
                        .build {
                            append("client_id", config.applicationId)
                            append("scope", scopes)
                        }.formUrlEncode(),
                )
            }

        if (!response.status.isSuccess()) {
            throw AuthenticationException("Failed to get device code: ${response.bodyAsText()}")
        }

        val body = response.bodyAsText()
        val parsed = json.decodeFromString<kotlinx.serialization.json.JsonObject>(body)

        return DeviceCodeResponse(
            deviceCode =
                parsed["device_code"]?.let { (it as kotlinx.serialization.json.JsonPrimitive).content }
                    ?: throw AuthenticationException("Missing device_code"),
            userCode =
                parsed["user_code"]?.let { (it as kotlinx.serialization.json.JsonPrimitive).content }
                    ?: throw AuthenticationException("Missing user_code"),
            verificationUri =
                parsed["verification_uri"]?.let { (it as kotlinx.serialization.json.JsonPrimitive).content }
                    ?: throw AuthenticationException("Missing verification_uri"),
            expiresIn = parsed["expires_in"]?.let { (it as kotlinx.serialization.json.JsonPrimitive).content.toLong() } ?: 0,
            interval = parsed["interval"]?.let { (it as kotlinx.serialization.json.JsonPrimitive).content.toLong() } ?: 5,
            message =
                parsed["message"]?.let { (it as kotlinx.serialization.json.JsonPrimitive).content }
                    ?: "Please visit the verification URI and enter the user code",
        )
    }

    sealed class DevicePollOutcome {
        data class Success(
            val token: Token,
        ) : DevicePollOutcome()

        data class Pending(
            val retryAfterSeconds: Long,
        ) : DevicePollOutcome()

        data class Failed(
            val message: String,
            val reason: CompleteAuthResult.Reason? = null,
        ) : DevicePollOutcome()
    }

    /**
     * One poll of the token endpoint. [intervalSeconds] is the wait the flow is at: the server's `interval` from the
     * device-code response, raised by every `slow_down` so far. A `slow_down` answers it plus 5 s, and the caller keeps
     * that for every later poll (RFC 8628 section 3.5); `authorization_pending` answers it unchanged.
     */
    suspend fun pollOnceForToken(
        deviceCode: String,
        intervalSeconds: Long = DEFAULT_DEVICE_POLL_INTERVAL_SECONDS,
    ): DevicePollOutcome {
        val response =
            try {
                postWithFlakeRetry("pollOnceForToken") {
                    Parameters
                        .build {
                            append("client_id", config.applicationId)
                            append("code", deviceCode)
                            append("grant_type", "urn:ietf:params:oauth:grant-type:device_code")
                        }.formUrlEncode()
                }
            } catch (e: Exception) {
                return DevicePollOutcome.Failed("Network error polling device-code token endpoint: ${e.message}")
            }

        val body = response.bodyAsText()

        if (response.status.isSuccess()) {
            val tokenResponse = json.decodeTokenResponse(body)
            val token = tokenResponse.toToken()
            if (!token.hasPlausibleAccessTokenShape()) {
                return DevicePollOutcome.Failed(
                    "Device-code poll returned 2xx with a suspiciously short access_token " +
                        "(length=${token.accessToken.length}). UD-312 guard — retry.",
                )
            }
            return DevicePollOutcome.Success(token)
        }

        val parsed =
            try {
                json.decodeFromString<kotlinx.serialization.json.JsonObject>(body)
            } catch (_: Exception) {
                return DevicePollOutcome.Failed("Device-code poll failed: $body")
            }
        val error = parsed["error"]?.let { (it as kotlinx.serialization.json.JsonPrimitive).content }

        val interval = intervalSeconds.coerceAtLeast(1L)
        return when (error) {
            "authorization_pending" -> DevicePollOutcome.Pending(interval)
            "slow_down" -> DevicePollOutcome.Pending(slowedDown(interval))
            "expired_token" ->
                DevicePollOutcome.Failed(
                    "Device code expired. Please try again.",
                    CompleteAuthResult.Reason.EXPIRED,
                )
            "access_denied" ->
                DevicePollOutcome.Failed(
                    "Access was denied. Please start a new sign-in if you want to try again.",
                    CompleteAuthResult.Reason.ACCESS_DENIED,
                )
            else -> DevicePollOutcome.Failed("Device code error: $error - $body")
        }
    }

    suspend fun pollForToken(
        deviceCode: String,
        interval: Long,
    ): Token {
        var currentInterval = interval.coerceAtLeast(1L)
        while (true) {
            val response =
                postWithFlakeRetry("pollForToken") {
                    Parameters
                        .build {
                            append("client_id", config.applicationId)
                            append("code", deviceCode)
                            append("grant_type", "urn:ietf:params:oauth:grant-type:device_code")
                        }.formUrlEncode()
                }

            val body = response.bodyAsText()

            if (response.status.isSuccess()) {
                val tokenResponse = json.decodeFromString<TokenResponse>(body)
                val token = tokenResponse.toToken()
                if (!token.hasPlausibleAccessTokenShape()) {
                    throw AuthenticationException(
                        "Device-code poll returned 2xx with a suspiciously short access_token " +
                            "(length=${token.accessToken.length}). UD-312 guard — retry.",
                    )
                }
                return token
            }

            val parsed = json.decodeFromString<kotlinx.serialization.json.JsonObject>(body)
            val error = parsed["error"]?.let { (it as kotlinx.serialization.json.JsonPrimitive).content }

            when (error) {
                "authorization_pending" -> delay(TimeUnit.SECONDS.toMillis(currentInterval))
                "slow_down" -> {
                    // The raised interval holds for every later poll, not just the next one (RFC 8628 section 3.5).
                    currentInterval = slowedDown(currentInterval)
                    delay(TimeUnit.SECONDS.toMillis(currentInterval))
                }
                "expired_token" -> throw AuthenticationException("Device code expired. Please try again.")
                else -> throw AuthenticationException("Device code error: $error - $body")
            }
        }
    }

    suspend fun refreshToken(refreshToken: String): Token {
        val response =
            postWithFlakeRetry("refreshToken") {
                Parameters
                    .build {
                        append("client_id", config.applicationId)
                        append("refresh_token", refreshToken)
                        append("grant_type", "refresh_token")
                    }.formUrlEncode()
            }

        if (!response.status.isSuccess()) refreshRefused(response)

        val tokenResponse = json.decodeTokenResponse(response.bodyAsText())
        val token = tokenResponse.toToken().let { it.copy(refreshToken = it.refreshToken ?: refreshToken) }
        if (!token.hasPlausibleAccessTokenShape()) {
            throw AuthenticationException(
                "Refresh endpoint returned 2xx with a suspiciously short access_token " +
                    "(length=${token.accessToken.length}). UD-312 guard — retry or re-authenticate.",
            )
        }
        return token
    }

    private fun TokenResponse.toToken(): Token =
        Token(
            accessToken = accessToken,
            tokenType = tokenType,
            expiresAt = System.currentTimeMillis() + expiresIn * 1000,
            refreshToken = refreshToken,
            scope = scope,
        )

    override fun close() {
        httpClient.close()
    }

    private suspend fun postWithFlakeRetry(
        label: String,
        bodyProvider: () -> String,
    ): HttpResponse {
        var attempt = 0
        while (true) {
            try {
                return httpClient.post("${config.authEndpoint}/token") {
                    contentType(ContentType.Application.FormUrlEncoded)
                    setBody(bodyProvider())
                }
            } catch (e: kotlinx.coroutines.CancellationException) {
                // UD-300: don't retry on cancellation; propagate cleanly.
                throw e
            } catch (e: Exception) {
                attempt++
                if (attempt >= MAX_AUTH_FLAKE_ATTEMPTS) {
                    LogPath.warn(log, "$label: auth POST failed after {} attempts: {}: {}", attempt, e.nameAndStatus(), LogPath.atDebug(e.message))
                    throw e
                }
                val backoffMs = 2_000L * (1L shl (attempt - 1)) // 2s, 4s
                LogPath.warn(
                    log,
                    "$label: auth POST failed (attempt {}/{}), retrying in {}ms: {}: {}",
                    attempt,
                    MAX_AUTH_FLAKE_ATTEMPTS,
                    backoffMs,
                    e.nameAndStatus(),
                    LogPath.atDebug(e.message),
                )
                delay(backoffMs)
            }
        }
    }
}

private const val MAX_AUTH_FLAKE_ATTEMPTS = 3

/** The poll interval RFC 8628 prescribes when the device-code response names none. */
internal const val DEFAULT_DEVICE_POLL_INTERVAL_SECONDS = 5L

private const val SLOW_DOWN_STEP_SECONDS = 5L

/** RFC 8628 section 3.5: on `slow_down` the client adds 5 seconds to its interval for this and all later polls. */
internal fun slowedDown(intervalSeconds: Long): Long = intervalSeconds.coerceAtLeast(1L) + SLOW_DOWN_STEP_SECONDS

// A decode error's message quotes the JSON it choked on — for a token response that is the access and
// refresh token themselves. Rethrow with the same exception family (callers already classify it) and only
// the shape named (issue#83 E).
private fun Json.decodeTokenResponse(body: String): TokenResponse =
    try {
        decodeFromString<TokenResponse>(body)
    } catch (e: kotlinx.serialization.SerializationException) {
        throw kotlinx.serialization.SerializationException(
            "the token endpoint returned a payload this client cannot read (${org.krost.unidrive.auth.describeDecodeError(e)})",
        )
    }

// 408 / 429 / 5xx say nothing about the refresh token: an outage or a throttle at the token endpoint must not read as
// "expired, re-authenticate" (the daemon would stop). 400 invalid_grant, 401 and 403 are rejections.
private suspend fun refreshRefused(response: HttpResponse): Nothing {
    if (HttpRetryBudget.isTransientHttpStatus(response.status.value)) {
        throw TransientNetworkException("Token refresh failed (HTTP ${response.status.value}); the endpoint is unavailable, not rejecting the token")
    }
    throw AuthenticationException("Failed to refresh token: ${response.bodyAsText()}")
}
