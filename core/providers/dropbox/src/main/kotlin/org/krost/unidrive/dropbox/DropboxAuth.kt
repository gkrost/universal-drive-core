package org.krost.unidrive.dropbox

import io.ktor.client.HttpClient
import io.ktor.client.request.forms.submitForm
import io.ktor.client.statement.bodyAsText
import io.ktor.http.Parameters
import io.ktor.http.URLBuilder
import io.ktor.http.isSuccess
import org.krost.unidrive.AccountOwner
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.TransientNetworkException
import org.krost.unidrive.auth.CredentialStore
import org.krost.unidrive.auth.Pkce
import org.krost.unidrive.auth.RefreshableTokenLatch
import org.krost.unidrive.auth.awaitOAuthCallback
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.http.truncateErrorBody
import kotlin.time.Duration.Companion.minutes

/**
 * Dropbox sign-in: OAuth 2 authorization code with PKCE (no secret) and `token_access_type=offline`, so the grant
 * carries a refresh token. The browser returns to a loopback callback; Dropbox has no device-code flow.
 */
class DropboxAuth(
    private val config: DropboxConfig,
    private val httpClient: HttpClient,
    // A test seam: a short timeout makes a stalled token endpoint reachable.
    private val refreshLatch: RefreshableTokenLatch = RefreshableTokenLatch(),
) {
    private val log = org.slf4j.LoggerFactory.getLogger(DropboxAuth::class.java)
    private val json = org.krost.unidrive.UnidriveJson
    private val store =
        CredentialStore(
            config.tokenPath,
            TOKEN_FILE,
            DropboxToken.serializer(),
            validate = { it.hasPlausibleShape() },
            protector = config.credentialProtector,
        )

    @Volatile
    private var token: DropboxToken? = null

    val isAuthenticated: Boolean get() = token != null

    suspend fun load() {
        val loaded = store.load()
        refreshLatch.replace { token = loaded }
    }

    /** Drops the grant from memory (a refresh still under way stores nothing); the token file goes only with [removeStored]. */
    suspend fun forget(removeStored: Boolean = false) {
        refreshLatch.replace { token = null }
        if (removeStored) store.delete()
    }

    suspend fun signInWithBrowser(console: org.krost.unidrive.SignInConsole) {
        val state = java.util.UUID.randomUUID().toString()
        val verifier = Pkce.generateVerifier()
        val url = authorizationUrl(state, Pkce.generateChallenge(verifier))
        console.show("Opening browser for Dropbox sign-in...")
        console.show(redirectNotice(config.redirectUri))
        console.show("URL: $url")
        console.show("Waiting up to 5 minutes for the sign-in...")
        console.openBrowser(url)
        val code =
            awaitOAuthCallback(
                port = config.oauthCallbackPort,
                expectedState = state,
                providerLabel = "Dropbox",
                timeout = 5.minutes,
                bindFailureHint = bindFailureHint(config.redirectUri),
            )
        saveToken(exchangeCode(code, verifier))
    }

    /**
     * Persists a freshly exchanged grant. A grant of another account than the profile's state belongs to ([AccountOwner],
     * the token answer's `account_id`) is refused before anything is stored ([org.krost.unidrive.AccountChangedException]).
     * A sign-in may replace a token.json sealed under a key this process lacks; the refresh keeps the strict save.
     */
    internal fun saveToken(fresh: DropboxToken) {
        AccountOwner.requireSameUser(config.tokenPath, fresh.accountId)
        store.saveReplacingSealed(fresh)
        token = fresh
        AccountOwner.record(config.tokenPath, fresh.accountId)
    }

    /** The authorization url. Without [redirect] Dropbox shows the user a code to paste instead of calling back. */
    internal fun authorizationUrl(
        state: String,
        challenge: String,
        redirect: Boolean = true,
    ): String =
        URLBuilder(config.authorizeUrl)
            .apply {
                parameters.append("client_id", config.appKey)
                parameters.append("response_type", "code")
                if (redirect) parameters.append("redirect_uri", config.redirectUri)
                parameters.append("token_access_type", "offline")
                parameters.append("code_challenge", challenge)
                parameters.append("code_challenge_method", "S256")
                parameters.append("state", state)
            }.buildString()

    internal suspend fun exchangeCodeNoRedirect(
        code: String,
        verifier: String,
    ): DropboxToken =
        requestToken(
            Parameters.build {
                append("grant_type", "authorization_code")
                append("code", code)
                append("client_id", config.appKey)
                append("code_verifier", verifier)
            },
            previousRefreshToken = null,
        )

    internal suspend fun exchangeCode(
        code: String,
        verifier: String,
    ): DropboxToken =
        requestToken(
            Parameters.build {
                append("grant_type", "authorization_code")
                append("code", code)
                append("client_id", config.appKey)
                append("redirect_uri", config.redirectUri)
                append("code_verifier", verifier)
            },
            previousRefreshToken = null,
        )

    /**
     * A usable access token: the stored one, or a refreshed one when it is near its expiry or [forceRefresh] is set.
     * One refresh at a time; a caller that waited for another's refresh takes its result. Naming the token the
     * rejected request carried ([rejectedAccessToken]) also takes a stored token that already differs from it, so the
     * rotation does not run twice for one 401; without a name the token observed at entry decides.
     */
    suspend fun accessToken(
        forceRefresh: Boolean = false,
        rejectedAccessToken: String? = null,
    ): String {
        val seen = signedIn()
        if (!forceRefresh && !seen.isNearExpiry()) return seen.accessToken
        return refreshLatch
            .withRefresh(
                isAlreadyFresh = {
                    val now = signedIn()
                    when {
                        !forceRefresh -> if (!now.isNearExpiry()) now else null
                        rejectedAccessToken != null -> if (!now.isNearExpiry() && now.accessToken != rejectedAccessToken) now else null
                        else -> if (!now.isNearExpiry() && now !== seen) now else null
                    }
                },
                body = { refresh() },
            ).accessToken
    }

    private fun signedIn(): DropboxToken = token ?: throw AuthenticationException("Not signed in to Dropbox. Run 'unidrive auth'.")

    private suspend fun refresh(): DropboxToken {
        // Read before the grant: a sign-out after this keeps the refreshed token from being stored.
        val generation = refreshLatch.generation()
        val refreshToken = signedIn().refreshToken ?: throw AuthenticationException("The Dropbox sign-in expired. Run 'unidrive auth' again.")
        val fresh =
            transientAware {
                requestToken(
                    Parameters.build {
                        append("grant_type", "refresh_token")
                        append("refresh_token", refreshToken)
                        append("client_id", config.appKey)
                    },
                    previousRefreshToken = refreshToken,
                )
            }
        val stored =
            refreshLatch.commitIfCurrent(generation) {
                store.save(fresh)
                token = fresh
            }
        if (!stored) throw AuthenticationException("Not signed in to Dropbox. Run 'unidrive auth'.")
        return fresh
    }

    // A network blip during the refresh says nothing about the grant: it surfaces as retryable, never as "signed out".
    @Suppress("TooGenericExceptionCaught") // classified, then rethrown (as itself or as the transient failure it is)
    private suspend fun <T> transientAware(block: suspend () -> T): T =
        try {
            block()
        } catch (e: AuthenticationException) {
            throw e
        } catch (e: kotlinx.coroutines.CancellationException) {
            // A real cancellation stays one: it is not a verdict on the grant and must not be reclassified.
            throw e
        } catch (e: Exception) {
            throw classified(e)
        }

    private fun classified(e: Exception): Exception {
        if (!isTransient(e)) return e
        log.warn("Dropbox token refresh hit a transient network failure ({}); retryable", e.javaClass.simpleName)
        return TransientNetworkException("Transient network failure during the Dropbox token refresh", e)
    }


    private suspend fun requestToken(
        form: Parameters,
        previousRefreshToken: String?,
    ): DropboxToken {
        val response = httpClient.submitForm(config.tokenUrl, form)
        val body = response.bodyAsText()
        if (!response.status.isSuccess()) tokenRefused(response.status.value, body, refreshing = previousRefreshToken != null)
        // A decode error's message quotes the JSON it choked on, and for a token answer that is the grant itself.
        val parsed =
            try {
                json.decodeFromString(DropboxTokenResponse.serializer(), body)
            } catch (e: kotlinx.serialization.SerializationException) {
                throw kotlinx.serialization.SerializationException(
                    "Dropbox's token endpoint returned a payload this client cannot read (${org.krost.unidrive.auth.describeDecodeError(e)})",
                )
            }
        val fresh =
            DropboxToken(
                accessToken = parsed.accessToken,
                expiresAt = System.currentTimeMillis() + parsed.expiresIn * 1000L,
                refreshToken = parsed.refreshToken ?: previousRefreshToken,
                accountId = parsed.accountId,
            )
        if (!fresh.hasPlausibleShape()) {
            throw AuthenticationException("Dropbox's token endpoint answered with an implausibly short access token")
        }
        return fresh
    }

    private fun isTransient(e: Throwable): Boolean = HttpRetryBudget.isTransientTransportFailure(e)

    companion object {
        const val TOKEN_FILE = "token.json"
    }
}

// Dropbox matches the redirect URI exactly against the app's registered ones.
internal fun redirectNotice(redirectUri: String): String = "Redirect URI (must be registered for this app key exactly): $redirectUri"

internal fun bindFailureHint(redirectUri: String): String =
    "Redirect URI used for this attempt: $redirectUri. " +
        "Set ${DropboxConfig.OAUTH_PORT_ENV} to a free port, rerun sign-in, and register the exact redirect URI " +
        "printed on retry with the Dropbox app."

// A refresh that meets an outage or throttle at the token endpoint (408, 429, 5xx) is retryable and says nothing about
// the grant; a code exchange has no refresh token and fails as a refused sign-in.
private fun tokenRefused(
    status: Int,
    body: String,
    refreshing: Boolean,
): Nothing {
    if (refreshing && HttpRetryBudget.isTransientHttpStatus(status)) {
        throw TransientNetworkException("Dropbox's token endpoint answered $status to the refresh; retryable")
    }
    // 400 invalid_grant: the refresh token was revoked or the code is spent; a new sign-in is the only way.
    throw AuthenticationException("Dropbox refused the sign-in ($status): ${truncateErrorBody(body)}")
}
