package org.krost.unidrive.internxt

import io.ktor.client.*
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import org.krost.unidrive.AccountChangedException
import org.krost.unidrive.AccountOwner
import org.krost.unidrive.UnprovenAccountId
import org.krost.unidrive.AccountUnverifiedException
import org.krost.unidrive.AuthRequiredException
import org.krost.unidrive.SignInConsole
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.HttpDefaults
import org.krost.unidrive.TransientNetworkException
import org.krost.unidrive.auth.CredentialStore
import org.krost.unidrive.auth.JwtExtractor
import org.krost.unidrive.auth.RefreshableTokenLatch
import org.krost.unidrive.http.ErrorBodyExcerpt
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.internxt.model.*
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.slf4j.LoggerFactory
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull

open class AuthService(
    private val config: InternxtConfig,
    private val crypto: InternxtCrypto = InternxtCrypto(),
    // The timeouts keep a slow-loris auth endpoint from hanging the sync. A parameter so tests can pass a MockEngine.
    private val httpClient: HttpClient =
        org.krost.unidrive.http.unidriveHttpClient {
            expectSuccess = false
            install(HttpTimeout) {
                connectTimeoutMillis = HttpDefaults.CONNECT_TIMEOUT_MS
                socketTimeoutMillis = HttpDefaults.SOCKET_TIMEOUT_MS
                requestTimeoutMillis = HttpDefaults.REQUEST_TIMEOUT_MS
            }
        },
    // Tests hand in signed-in credentials; production starts without any and loads or obtains them.
    initialCredentials: InternxtCredentials? = null,
) : AutoCloseable {
    private val log = LoggerFactory.getLogger(AuthService::class.java)
    private val json = InternxtJson
    @Volatile
    private var credentials: InternxtCredentials? = initialCredentials

    // Set while the proactive refresh keeps failing transiently, so the fallback is logged once per outage.
    @Volatile private var transientRefreshFailureLogged = false

    private val refreshLatch = RefreshableTokenLatch()

    companion object {
        private const val CREDENTIALS_FILE = "credentials.json"

        // One-day pre-expiry refresh margin, so a long sync rotates the token silently and does not run into a 401
        // or a re-auth prompt mid-way.
        const val JWT_REFRESH_MARGIN_MS: Long = 24L * 60 * 60 * 1000

        // A Cloudflare error page is tens of KB of HTML; only this much of a refresh error body is quoted.
        private const val REFRESH_ERROR_BODY_CHARS = 200

        // `"retry_after": <seconds>` in Cloudflare / Internxt JSON error bodies.
        private val RETRY_AFTER_FIELD = Regex(""""retry_after"\s*:\s*(\d+)""")
    }

    val isAuthenticated: Boolean get() = credentials != null

    val currentCredentials: InternxtCredentials?
        get() = credentials

    /** Decodes the stored JWT; no network call. Absent, unparseable or without `exp` counts as expired. */
    fun isJwtExpired(): Boolean {
        val jwt = credentials?.jwt ?: return true
        val exp = JwtExtractor.extractExp(jwt) ?: return true
        return System.currentTimeMillis() / 1000 > exp
    }

    /** True too for an expired, absent or unparseable token: a superset of [isJwtExpired]. */
    fun isJwtNearExpiry(thresholdMs: Long): Boolean {
        val jwt = credentials?.jwt ?: return true
        val exp = JwtExtractor.extractExp(jwt) ?: return true
        return System.currentTimeMillis() + thresholdMs >= exp * 1000
    }

    suspend fun initialize() {
        val loaded = loadCredentials()
        refreshLatch.replace { credentials = loaded }
    }

    /**
     * [initialize] for a sign-in: a stored file sealed under a vault key this process lacks is not read (the sign-in
     * replaces it, see [CredentialStore.saveReplacingSealed]); any other protection failure still throws.
     */
    suspend fun initializeForSignIn() {
        val loaded = try {
            loadCredentials()
        } catch (_: org.krost.unidrive.auth.CredentialLockedException) {
            null
        }
        refreshLatch.replace { credentials = loaded }
    }

    /**
     * Drops the credentials from memory after a sign-out removed the stored ones; a refresh still under way stores
     * nothing. The stored credentials are not touched.
     */
    suspend fun forget() {
        refreshLatch.replace { credentials = null }
        transientRefreshFailureLogged = false
    }

    // The console's readers. No stdin fallback: a headless caller must get the typed refusal, never a blocking read.
    private fun SignInConsole.line(prompt: String): String =
        readLine(prompt)?.trim()
            ?: throw AuthenticationException("No input provided")

    private fun SignInConsole.password(prompt: String): CharArray =
        readSecret(prompt)
            ?: throw AuthenticationException("No input provided")

    /**
     * Non-interactive login.
     *
     * With `tfa: true` in the challenge, a null [tfaCode] throws [TfaRequiredException] without the access POST and a
     * rejected one [TfaInvalidException]; with `tfa: false` it is ignored. A null code omits the `tfa` field entirely.
     * Wrong email or password is [BadCredentialsException], other rejections [AuthenticationException]; IOExceptions
     * propagate unwrapped, to tell a network failure from an auth failure.
     *
     * For callers that already hold a String, which cannot be wiped. The KDF and the mnemonic decryption run on the
     * CharArray copy, so the wipe covers every buffer this method created. The raw password never goes into a request.
     */
    suspend fun authenticate(
        email: String,
        password: String,
        tfaCode: String? = null,
    ): InternxtCredentials {
        val passwordChars = password.toCharArray()
        try {
            return authenticate(email, passwordChars, tfaCode)
        } finally {
            passwordChars.fill('\u0000')
        }
    }

    /** Interactive-auth overload that keeps the password in mutable characters through KDF use. */
    suspend fun authenticate(
        email: String,
        password: CharArray,
        tfaCode: String? = null,
    ): InternxtCredentials =
        authenticateWithPassword(
            email,
            password,
            tfaCode,
            hashPassword = { chars, sKey, cryptoKey -> crypto.hashPassword(chars, sKey, cryptoKey) },
            decryptMnemonic = { encrypted, chars -> crypto.decryptMnemonic(encrypted, chars) },
        )

    private suspend fun authenticateWithPassword(
        email: String,
        password: CharArray,
        tfaCode: String?,
        hashPassword: (CharArray, String, String) -> String,
        decryptMnemonic: (String, CharArray) -> String,
    ): InternxtCredentials {
        val sKey = loginChallengeKey(email, tfaCode)
        val hashedPassword = hashPassword(password, sKey, InternxtConfig.CRYPTO_KEY)

        // Omit `tfa` when not provided.
        val accessBody = buildJsonObject {
            put("email", JsonPrimitive(email))
            put("password", JsonPrimitive(hashedPassword))
            if (tfaCode != null) put("tfa", JsonPrimitive(tfaCode))
        }
        val accessText = postLoginAccess(accessBody)
        // A decode error's message quotes the JSON, here the JWT and encrypted mnemonic: rethrow naming the shape only.
        val loginResult =
            try {
                json.decodeFromString<LoginAccessResponse>(accessText)
            } catch (e: kotlinx.serialization.SerializationException) {
                throw kotlinx.serialization.SerializationException(
                    "the sign-in answer is a payload this client cannot read (${org.krost.unidrive.auth.describeDecodeError(e)})",
                )
            }

        val rootFolderId = loginResult.rootFolderId()
        // Before anything is stored: another user than the one the profile's state belongs to is refused.
        val unprovenId = requireSameUserOfSignIn(loginResult)

        val mnemonic = decryptMnemonic(loginResult.user.mnemonic, password)

        val creds = InternxtCredentials(
            jwt = loginResult.newToken,
            mnemonic = mnemonic,
            rootFolderId = rootFolderId,
            email = email,
            bridgeUser = loginResult.user.bridgeUser ?: email,
            bridgeUserId = loginResult.user.userId ?: "",
            bucket = loginResult.user.bucket ?: "",
        )
        // A sign-in may replace a file sealed under a key this process lacks.
        credentialStore.saveReplacingSealed(creds)
        credentials = creds
        // The login answer's user.uuid is the proven id: it replaces an id start-up took from the token's claim.
        if (unprovenId != null) {
            UnprovenAccountId.replaceWithProven(config.tokenPath, loginResult.user.uuid)
        } else {
            AccountOwner.record(config.tokenPath, loginResult.user.uuid)
        }
        return creds
    }

    private suspend fun loginChallengeKey(
        email: String,
        tfaCode: String?,
    ): String {
        val challengeText = postLoginChallenge(email)
        val challenge = json.decodeFromString<LoginChallengeResponse>(challengeText)
        if (challenge.tfa && tfaCode == null) throw TfaRequiredException()
        return challenge.sKey ?: throw AuthenticationException("No sKey in login challenge")
    }

    private fun LoginAccessResponse.rootFolderId(): String =
        user.rootFolderId
            ?: user.rootFolderIdNum?.toString()
            ?: throw AuthenticationException("No root folder ID in login response")

    /** Test seam. Throws [BadCredentialsException] on a 401 or 403. */
    protected open suspend fun postLoginChallenge(email: String): String {
        val body = buildJsonObject {
            put("email", JsonPrimitive(email))
        }
        val response = httpClient.post("${config.apiBaseUrl}/auth/login") {
            contentType(ContentType.Application.Json)
            applyInternxtHeaders(config)
            setBody(json.encodeToString(JsonObject.serializer(), body))
        }
        if (response.status == HttpStatusCode.Unauthorized || response.status == HttpStatusCode.Forbidden) {
            throw BadCredentialsException("Login challenge rejected: ${ErrorBodyExcerpt.of(response.bodyAsText())}")
        }
        if (!response.status.isSuccess()) {
            throw AuthenticationException("Login challenge failed: ${ErrorBodyExcerpt.of(response.bodyAsText())}")
        }
        return response.bodyAsText()
    }

    /** Test seam. A 401 is [TfaInvalidException] when the body carried `tfa`, else [BadCredentialsException]. */
    protected open suspend fun postLoginAccess(
        body: JsonObject,
    ): String {
        val response = httpClient.post("${config.apiBaseUrl}/auth/login/access") {
            contentType(ContentType.Application.Json)
            applyInternxtHeaders(config)
            setBody(json.encodeToString(JsonObject.serializer(), body))
        }
        if (!response.status.isSuccess()) {
            val bodyText = ErrorBodyExcerpt.of(response.bodyAsText())
            // Internxt answers 401 for a wrong password and for a wrong TFA code alike.
            val carriedTfa = body.containsKey("tfa")
            if (response.status == HttpStatusCode.Unauthorized) {
                if (carriedTfa) throw TfaInvalidException("Invalid 2FA code: $bodyText")
                throw BadCredentialsException("Wrong password: $bodyText")
            }
            throw AuthenticationException("Access failed: $bodyText")
        }
        return response.bodyAsText()
    }

    /**
     * Why stored credentials cannot be used. A non-interactive [console] is named as why no sign-in can prompt.
     */
    fun signInRequired(console: SignInConsole?): AuthRequiredException {
        val profile = config.tokenPath.fileName.toString()
        val state = if (credentials != null) "expired" else "missing"
        val terminalRequired =
            if (console?.isInteractive == false) " and there is no interactive terminal to sign in on" else ""
        return AuthRequiredException(
            "${AuthRequiredException.REASON}: Internxt credentials are $state for profile " +
                "'$profile'$terminalRequired. " +
                "Sign in again: unidrive -p $profile auth",
        )
    }

    /**
     * Loads the stored session; a missing or expired one is signed in through [console], or refused with
     * [signInRequired] without one.
     */
    suspend fun signedIn(console: SignInConsole?) {
        initialize()
        if (isAuthenticated && !isJwtExpired()) return
        authenticateInteractive(console ?: throw signInRequired(console = null))
    }

    /**
     * Interactive email, password and 2FA sign-in. Without an interactive terminal it throws [AuthRequiredException]
     * at once (a daemon start would otherwise wait at the prompt for ever).
     */
    suspend fun authenticateInteractive(console: SignInConsole): InternxtCredentials {
        if (!console.isInteractive) throw signInRequired(console)
        val email = console.line("Internxt email: ")
        if (email.isBlank()) throw AuthenticationException("No email provided")

        val passwordChars = console.password("Password: ")
        if (passwordChars.isEmpty()) throw AuthenticationException("No password provided")
        // passwordChars stays populated across the 2FA prompts; the outer finally zeroes it on every exit.
        try {
            try {
                return authenticate(email, passwordChars, tfaCode = null)
            } catch (_: TfaRequiredException) {
                // 2FA is required: prompt, up to 3 times.
            }

            var attempts = 0
            while (attempts < 3) {
                val tfaCode = console.line("2FA code: ")
                try {
                    return authenticate(email, passwordChars, tfaCode = tfaCode)
                } catch (_: TfaInvalidException) {
                    attempts++
                    if (attempts >= 3) throw AuthenticationException("Too many invalid 2FA attempts")
                    console.warn("Invalid 2FA code, please try again.")
                }
            }
            throw AuthenticationException("Too many invalid 2FA attempts")
        } finally {
            passwordChars.fill('\u0000')
        }
    }

    /**
     * The stored credentials, the JWT refreshed first when it has expired or is within the margin of expiry
     * ([effectiveRefreshMarginMs]).
     *
     * [forceRefresh] is the 401 replay, naming the jwt the refused request carried ([rejectedJwt]); see
     * [refreshToken].
     *
     * A proactive refresh that fails transiently (408/429/5xx) keeps the stored token while it has not expired: a
     * failing refresh route must not fail Drive and bridge calls. A forced refresh and an expired token still fail.
     */
    suspend fun getValidCredentials(
        forceRefresh: Boolean = false,
        rejectedJwt: String? = null,
    ): InternxtCredentials {
        val current = signedIn()
        if (forceRefresh) return refreshToken(rejectedJwt)
        if (!isJwtNearExpiry(effectiveRefreshMarginMs())) return current
        return try {
            refreshToken()
        } catch (e: TransientNetworkException) {
            if (isJwtExpired()) throw e
            if (!transientRefreshFailureLogged) {
                transientRefreshFailureLogged = true
                LogPath.warn(
                    log,
                    "JWT refresh failed ({}: {}); keeping the stored token, which has not expired, and trying again on the next call",
                    e.nameAndStatus(),
                    LogPath.atDebug(e.message),
                )
            }
            // Signed out while the refresh was tried: the old credentials are not used any more.
            signedIn()
        }
    }

    private fun signedIn(): InternxtCredentials = credentials ?: throw AuthenticationException("Not authenticated")

    // A fixed 24 h margin would make every token of a shorter lifetime count as near expiry, a refresh per call (the
    // latch coalesces concurrent callers, not sequential ones). So the margin is min(24 h, (exp - iat) / 4); without
    // those claims it stays 24 h.
    private fun effectiveRefreshMarginMs(): Long {
        val jwt = credentials?.jwt ?: return JWT_REFRESH_MARGIN_MS
        val body = JwtExtractor.decodeBody(jwt) ?: return JWT_REFRESH_MARGIN_MS
        val exp = body["exp"]?.jsonPrimitive?.longOrNull ?: return JWT_REFRESH_MARGIN_MS
        val iat = body["iat"]?.jsonPrimitive?.longOrNull ?: return JWT_REFRESH_MARGIN_MS
        val lifetimeMs = (exp - iat).coerceAtLeast(0L) * 1000L
        return minOf(JWT_REFRESH_MARGIN_MS, lifetimeMs / 4)
    }

    /**
     * The user uuid for a profile signed in before ids were kept, read from the stored JWT without a network call.
     * Null when the token has none. An id from the claim is UNPROVEN ([UnprovenAccountId]) until a sign-in replaces it.
     */
    fun currentUserUuid(): String? {
        val claim = uuidClaim(credentials?.jwt ?: return null)
        if (claim == null) {
            log.info("account id not recorded: the stored token carries no uuid claim; the next sign-in records the id")
            return null
        }
        UnprovenAccountId.mark(config.tokenPath)
        return claim
    }

    // Called before a sign-in stores anything. Returns the stored id when it is unproven, else null.
    //  - proven id: compared with the login answer's `user.uuid` ([AccountOwner]);
    //  - unproven id: compared with the NEW token's claim (the same source on both sides, so a claim that is not the
    //    user uuid can never refuse the owner): different is [AccountChangedException], no claim
    //    [AccountUnverifiedException];
    //  - a claim that disagrees with user.uuid never refuses a sign-in.
    private fun requireSameUserOfSignIn(login: LoginAccessResponse): String? {
        val claim = uuidClaim(login.newToken)
        val answered = login.user.uuid?.trim()?.takeIf { it.isNotEmpty() }
        if (claim != null && answered != null && !claim.equals(answered, ignoreCase = true)) {
            log.warn("the sign-in token's uuid claim is not the login answer's user uuid; the user uuid is the account id")
        }
        val unproven = UnprovenAccountId.id(config.tokenPath)
        if (unproven == null) {
            AccountOwner.requireSameUser(config.tokenPath, login.user.uuid)
            return null
        }
        when {
            claim == null -> throw AccountUnverifiedException()
            !claim.equals(unproven, ignoreCase = true) -> throw AccountChangedException()
        }
        return unproven
    }

    /** The ONE source of the id at start-up: `payload.uuid`, else `uuid`, null when the JWT has neither. */
    internal fun uuidClaim(jwt: String): String? {
        val body = JwtExtractor.decodeBody(jwt) ?: return null
        val claim = (body["payload"] as? kotlinx.serialization.json.JsonObject)?.get("uuid") ?: body["uuid"]
        return (claim as? kotlinx.serialization.json.JsonPrimitive)
            ?.takeIf { it.isString }
            ?.content
            ?.trim()
            ?.takeIf { it.isNotEmpty() }
    }

    /** Network seam for tests. Call [refreshToken], never this: that is the serialisation boundary. */
    protected open suspend fun fetchRefreshedJwt(currentJwt: String): String {
        val response =
            httpClient.get("${config.apiBaseUrl}/users/refresh") {
                bearerAuth(currentJwt)
                applyInternxtHeaders(config)
            }
        if (!response.status.isSuccess()) {
            val status = response.status.value
            val body = response.bodyAsText()
            val requestId = response.headers["x-request-id"]
            val retryHint =
                response.headers[HttpHeaders.RetryAfter]?.trim()?.takeIf { it.isNotEmpty() }?.let { "Retry-After: $it" }
                    ?: RETRY_AFTER_FIELD.find(body)?.let { "retry_after: ${it.groupValues[1]}" }
            val detail =
                "Token refresh failed (HTTP $status)" +
                    (retryHint?.let { ", $it" } ?: "") +
                    ": " + ErrorBodyExcerpt.of(body, REFRESH_ERROR_BODY_CHARS)
            // 408/429/5xx say nothing about the token (seen: a Cloudflare 502 with retry_after 60); callers treat
            // AuthenticationException as fatal and a watch daemon would stop. 401/403 and other 4xx are a rejected token.
            if (HttpRetryBudget.isTransientHttpStatus(status)) {
                throw TransientNetworkException(detail, requestId = requestId)
            }
            throw AuthenticationException(detail, requestId = requestId)
        }
        return json.decodeRefreshedJwt(response.bodyAsText())
    }

    /**
     * Refreshes the stored JWT, serialised by [RefreshableTokenLatch]. A caller whose [rejectedJwt] (else the jwt at
     * entry) already differs from the stored one takes the stored value instead of rotating a second time.
     */
    suspend fun refreshToken(rejectedJwt: String? = null): InternxtCredentials {
        val stale = rejectedJwt ?: (credentials ?: throw AuthenticationException("Not authenticated")).jwt
        return refreshLatch.withRefresh(
            isAlreadyFresh = {
                val current = credentials ?: throw AuthenticationException("Not authenticated")
                if (current.jwt != stale) current else null
            },
            body = {
                // Read before the credentials: a sign-out after this point keeps the refreshed JWT from being stored.
                val generation = refreshLatch.generation()
                val current = credentials ?: throw AuthenticationException("Not authenticated")
                val newJwt = fetchRefreshedJwt(current.jwt)
                val updated = current.copy(jwt = newJwt)
                val stored =
                    refreshLatch.commitIfCurrent(generation) {
                        saveCredentials(updated)
                        credentials = updated
                    }
                if (!stored) throw AuthenticationException("Not authenticated")
                transientRefreshFailureLogged = false
                updated
            },
        )
    }

    suspend fun logout() {
        forget()
        credentialStore.delete()
    }

    // The store writes atomically and, where the protector seals, migrates legacy plaintext only after sealing worked.
    private val credentialStore: CredentialStore<InternxtCredentials> =
        CredentialStore(
            dir = config.tokenPath,
            fileName = CREDENTIALS_FILE,
            serializer = InternxtCredentials.serializer(),
            protector = config.credentialProtector,
        )

    private fun loadCredentials(): InternxtCredentials? = credentialStore.load()

    private fun saveCredentials(creds: InternxtCredentials) {
        credentialStore.save(creds)
    }

    override fun close() {
        httpClient.close()
    }
}

private fun kotlinx.serialization.json.Json.decodeRefreshedJwt(body: String): String =
    try {
        decodeFromString<TokenRefreshResponse>(body).newToken
    } catch (e: kotlinx.serialization.SerializationException) {
        throw kotlinx.serialization.SerializationException(
            "the token refresh answer is a payload this client cannot read (${org.krost.unidrive.auth.describeDecodeError(e)})",
        )
    }
