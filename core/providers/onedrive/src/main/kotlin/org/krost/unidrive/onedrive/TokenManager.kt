package org.krost.unidrive.onedrive

import org.krost.unidrive.AccountOwner
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.RefreshTimedOutException
import org.krost.unidrive.SignInConsole
import org.krost.unidrive.TransientNetworkException
import org.krost.unidrive.auth.RefreshableTokenLatch
import org.krost.unidrive.auth.awaitOAuthCallback
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.onedrive.model.Token
import kotlin.time.Duration.Companion.minutes

class TokenManager(
    private val config: OneDriveConfig,
    private val oauthService: OAuthService,
    // Test seam.
    private val refreshLatch: RefreshableTokenLatch = RefreshableTokenLatch(),
    // Who a console sign-in signed in (the drive owner id), read before its token is saved; a test seam.
    private val identityOf: suspend (Token) -> String? = { graphUserId(config, it) },
) {
    private val log = org.slf4j.LoggerFactory.getLogger(TokenManager::class.java)

    // Tests seed it to skip a sign-in.
    @Volatile
    internal var token: Token? = null

    // No health surface reads it: the daemon's credential_health is an offline check of the token files
    // (ProviderFactory.checkCredentialHealth) and holds no TokenManager.
    @Volatile
    var lastRefreshFailure: RefreshFailure? = null
        private set

    // The refreshed token is live in memory but its save failed: the file still holds the older, possibly rotated away,
    // refresh token.
    @Volatile
    private var saveDirty = false

    @Volatile
    private var nextSaveRetryAtMs = 0L

    data class RefreshFailure(
        val timestamp: java.time.Instant,
        val errorClass: String,
        val message: String?,
    )

    val isAuthenticated: Boolean get() = token != null

    suspend fun initialize() {
        val loaded = oauthService.loadToken()
        refreshLatch.replace { token = loaded }
    }

    /** Re-reads the stored token after a sign-in that wrote a new one; the replaced token's failure record goes too. */
    suspend fun reload() {
        val loaded = oauthService.loadToken()
        refreshLatch.replace {
            token = loaded
            lastRefreshFailure = null
            saveDirty = false
        }
    }

    /**
     * Drops the token from memory after a sign-out: [getValidToken] fails from now on, and a refresh still under way stores
     * nothing. The token file is not touched.
     */
    suspend fun forget() {
        refreshLatch.replace {
            token = null
            lastRefreshFailure = null
            saveDirty = false
        }
    }

    suspend fun authenticateWithBrowser(console: SignInConsole): Token {
        val state =
            java.util.UUID
                .randomUUID()
                .toString()
        val (authUrl, pkceVerifier) = oauthService.getAuthorizationUrl(state)

        console.show("Opening browser for authentication...")
        console.show("URL: $authUrl")
        console.show("Waiting up to 5 minutes for authentication...")

        console.openBrowser(authUrl)

        val code =
            awaitOAuthCallback(
                port = config.oauthCallbackPort,
                expectedState = state,
                providerLabel = "Azure",
                timeout = 5.minutes,
                bindFailureHint =
                    "Set ${OneDriveConfig.OAUTH_PORT_ENV} to a free port, or sign in without a browser " +
                        "with `unidrive auth --device-code`.",
            )

        return storeSignIn(oauthService.exchangeCodeForToken(code, pkceVerifier))
    }

    suspend fun authenticateWithDeviceCode(console: SignInConsole): Token {
        val deviceCode = oauthService.getDeviceCode()

        console.show(deviceCode.message)
        console.show("")
        console.show("Waiting for authentication...")

        val fresh = storeSignIn(oauthService.pollForToken(deviceCode.deviceCode, deviceCode.interval))

        console.show("Authentication successful!")

        return fresh
    }

    /** Refuses a user other than the one the profile's state belongs to ([AccountOwner]) before anything is saved. */
    private suspend fun storeSignIn(fresh: Token): Token {
        val user = identityOf(fresh)
        AccountOwner.requireSameUser(config.tokenPath, user)
        oauthService.saveToken(fresh, signIn = true)
        token = fresh
        saveDirty = false
        AccountOwner.record(config.tokenPath, user)
        return fresh
    }

    suspend fun getValidToken(
        forceRefresh: Boolean = false,
        // The token the rejected request carried: if the stored one already differs, another caller's refresh answered the 401
        // and this one must not rotate again. Without it, the token observed at entry decides.
        rejectedToken: String? = null,
    ): Token {
        // Read before the token: a sign-out or reload after this point keeps a retried save from storing a stale token.
        val seenGeneration = refreshLatch.generation()
        val currentToken = token ?: throw AuthenticationException("Not authenticated")

        if (!forceRefresh && !currentToken.isNearExpiry()) {
            if (saveDirty) retryDirtySave(currentToken, seenGeneration)
            return currentToken
        }

        // isAlreadyFresh: without forceRefresh any fresh token serves; with it, only one another caller has rotated meanwhile.
        try {
            return refreshLatch.withRefresh(
                isAlreadyFresh = {
                    val freshToken = token ?: throw AuthenticationException("Not authenticated")
                    val rotated = rejectedToken?.let { freshToken.accessToken != it } ?: (freshToken !== currentToken)
                    when {
                        !forceRefresh && !freshToken.isNearExpiry() -> freshToken
                        forceRefresh && !freshToken.isNearExpiry() && rotated -> freshToken
                        else -> null
                    }
                },
                body = {
                    // Read before the token: a sign-out after this point keeps the refreshed token from being stored.
                    val generation = refreshLatch.generation()
                    val freshToken = token ?: throw AuthenticationException("Not authenticated")
                    val refreshToken = freshToken.refreshToken
                    var signedOut = false
                    if (refreshToken != null) {
                        try {
                            val refreshed = oauthService.refreshToken(refreshToken)
                            // A failed save must not surface as an auth failure: the new token is live in memory, and a later
                            // refresh or getValidToken (retryDirtySave) saves it.
                            val stored =
                                refreshLatch.commitIfCurrent(generation) {
                                    token = refreshed
                                    try {
                                        oauthService.saveToken(refreshed)
                                        lastRefreshFailure = null
                                        saveDirty = false
                                    } catch (e: kotlinx.coroutines.CancellationException) {
                                        throw e
                                    } catch (e: Exception) {
                                        // The token file's path goes out hashed, in the clear at DEBUG.
                                        log.warn(
                                            "The refreshed token could not be saved to {}: {}. It stays in memory; the next refresh or sign-in saves it.",
                                            LogPath.of(config.tokenPath),
                                            e.javaClass.simpleName,
                                        )
                                        log.debug(
                                            "The refreshed token could not be saved to {}: {}: {}. It stays in memory; the next refresh or sign-in saves it.",
                                            config.tokenPath,
                                            e.javaClass.simpleName,
                                            e.message,
                                        )
                                        lastRefreshFailure =
                                            RefreshFailure(
                                                timestamp = java.time.Instant.now(),
                                                errorClass = e.javaClass.simpleName,
                                                message = "saving the refreshed token failed: ${e.message}",
                                            )
                                        saveDirty = true
                                        nextSaveRetryAtMs = 0L
                                    }
                                }
                            if (stored) return@withRefresh refreshed
                            signedOut = true
                        } catch (e: kotlinx.coroutines.CancellationException) {
                            // A cancellation is no verdict on the credential: never a refresh failure or "expired".
                            throw e
                        } catch (e: Exception) {
                            recordRefreshFailure(e)
                        }
                    }
                    if (signedOut) throw AuthenticationException("Not authenticated")
                    throw AuthenticationException("Authentication expired. Please re-authenticate.")
                },
            )
        } catch (e: RefreshTimedOutException) {
            // The latch's deadline on a stalled token endpoint: retryable, not a verdict on the credential.
            lastRefreshFailure =
                RefreshFailure(
                    timestamp = java.time.Instant.now(),
                    errorClass = e.javaClass.simpleName,
                    message = e.message,
                )
            log.warn(
                "OAuth refresh stalled past the latch deadline: {}. Treating as retryable, not expired.",
                e.message,
            )
            throw e
        }
    }

    /**
     * Retries a failed save on [getValidToken]'s fast path, so a process stopped before the next refresh does not lose a
     * rotated refresh token. Nothing is saved after a sign-out or reload since [seenGeneration], or once a refresh replaced
     * [current].
     */
    private suspend fun retryDirtySave(
        current: Token,
        seenGeneration: Long,
    ) {
        val now = System.currentTimeMillis()
        if (now < nextSaveRetryAtMs) return
        refreshLatch.commitIfCurrent(seenGeneration) {
            if (!saveDirty || token !== current) return@commitIfCurrent
            try {
                oauthService.saveToken(current)
                saveDirty = false
                lastRefreshFailure = null
                log.info("The refreshed token was saved to {} on retry.", config.tokenPath)
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                nextSaveRetryAtMs = now + SAVE_RETRY_INTERVAL_MS
                log.debug("Retrying the save of the refreshed token to {} failed: {}: {}", config.tokenPath, e.javaClass.simpleName, e.message)
            }
        }
    }

    suspend fun logout() {
        forget()
        oauthService.deleteToken()
    }

    private companion object {
        const val SAVE_RETRY_INTERVAL_MS = 30_000L
    }

    // A transient network failure during refresh is no proof the token expired: it is surfaced as retryable, so the session
    // is not latched as "re-authenticate". Anything else gets that prompt.
    private fun recordRefreshFailure(e: Exception): Nothing {
        val failure =
            RefreshFailure(
                timestamp = java.time.Instant.now(),
                errorClass = e.javaClass.simpleName,
                message = e.message,
            )
        lastRefreshFailure = failure
        if (isTransientNetworkFailure(e)) {
            log.warn(
                "OAuth refresh hit a transient network failure: {}: {}. Treating as retryable, not expired.",
                failure.errorClass,
                failure.message,
                e,
            )
            throw TransientNetworkException(
                "Transient network failure during token refresh: ${e.message}",
                cause = e,
            )
        }
        log.warn(
            "OAuth refresh failed: {}: {}. User will be prompted to re-authenticate.",
            failure.errorClass,
            failure.message,
            e,
        )
        throw AuthenticationException("Authentication expired. Please re-authenticate.")
    }

    // refreshToken raises AuthenticationException for a non-2xx that is a real auth failure (invalid_grant);
    // anything network-flavoured must be retryable.
    private fun isTransientNetworkFailure(e: Throwable): Boolean {
        if (e is AuthenticationException) return false
        // The token endpoint answered 408/429/5xx: it said nothing about the token.
        if (e is TransientNetworkException) return true
        // Reads the whole cause chain: DNS is UnresolvedAddressException under CIO, UnknownHostException under OkHttp.

        return HttpRetryBudget.isTransientTransportFailure(e)
    }
}
