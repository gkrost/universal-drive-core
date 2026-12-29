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
    // UD-204: install HttpTimeout so a slow-loris auth endpoint (the named
    // vector from the source ticket — internxt/sdk axios setup omits the
    // timeout) can't hang the whole sync indefinitely. Uses the same
    // HttpDefaults values as the other Ktor clients in the tree; the
    // four-class metadata/upload/download/auth matrix proposed in the
    // ticket body is deferred to a follow-up that touches all providers
    // together.
    //
    // A default-valued constructor arg so tests can pass a MockEngine-backed
    // HttpClient (same seam as OneDrive's OAuthService). Production uses the
    // default.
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

    // archive#1066: set while the proactive refresh keeps failing transiently, so the fallback is logged once per outage.
    @Volatile private var transientRefreshFailureLogged = false

    // UD-338: shared mutex + NonCancellable wrap lifted to :app:core/auth.
    private val refreshLatch = RefreshableTokenLatch()

    companion object {
        private const val CREDENTIALS_FILE = "credentials.json"

        // One-day pre-expiry refresh margin. Picked so that a sync running for
        // many hours never trips an interactive re-auth prompt: even on a JWT
        // with a 7-day lifetime, we have 6 days of clean operation followed by
        // 24 h during which any API call silently rotates the token. The
        // tighter OneDrive 5-minute margin doesn't translate — Internxt's
        // refresh path is reactive-401 today (no automatic replay), so a
        // missed pre-expiry refresh would surface as a hard failure mid-sync.
        const val JWT_REFRESH_MARGIN_MS: Long = 24L * 60 * 60 * 1000

        // A refresh error body is quoted at most this far; a Cloudflare error page
        // is tens of KB of HTML and the whole thing used to land in the log.
        private const val REFRESH_ERROR_BODY_CHARS = 200

        // `"retry_after": <seconds>` in Cloudflare / Internxt JSON error bodies.
        private val RETRY_AFTER_FIELD = Regex(""""retry_after"\s*:\s*(\d+)""")
    }

    val isAuthenticated: Boolean get() = credentials != null

    val currentCredentials: InternxtCredentials?
        get() = credentials

    /** Check if the stored JWT is expired by decoding its payload. No network call. */
    fun isJwtExpired(): Boolean {
        val jwt = credentials?.jwt ?: return true
        // UD-010: body decode + exp extraction lifted to JwtExtractor.
        // UD-308 padding invariant lives in the shared impl now. Treat
        // unparseable / missing-exp as expired — same policy as before.
        val exp = JwtExtractor.extractExp(jwt) ?: return true
        return System.currentTimeMillis() / 1000 > exp
    }

    /**
     * Check whether the stored JWT will expire within [thresholdMs] of "now".
     * Returns true for absent / unparseable / missing-exp tokens (same
     * policy as [isJwtExpired]); returns true for already-expired tokens
     * too, so callers can treat this as a strict superset of [isJwtExpired].
     */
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
     * Drops the credentials from memory after a sign-out removed the stored ones (archive#1186): [getValidCredentials] fails
     * as not authenticated from now on, and a refresh still under way stores nothing. The stored credentials are not
     * touched.
     */
    suspend fun forget() {
        refreshLatch.replace { credentials = null }
        transientRefreshFailureLogged = false
    }

    // The sign-in console's readers. archive#865: authenticateInteractive refuses to run without an interactive
    // terminal, so there is deliberately no stdin fallback here — a headless caller must get the
    // typed refusal above, never a blocking read on a stdin nobody will answer.
    private fun SignInConsole.line(prompt: String): String =
        readLine(prompt)?.trim()
            ?: throw AuthenticationException("No input provided")

    private fun SignInConsole.password(prompt: String): CharArray =
        readSecret(prompt)
            ?: throw AuthenticationException("No input provided")

    /**
     * Non-interactive Internxt login. See spec
     * docs/superpowers/specs/2026-05-13-internxt-android-auth-flow-design.md
     * for the full contract.
     *
     * 2FA semantics:
     *   - If the challenge returns `tfa: false`, [tfaCode] is ignored.
     *   - If `tfa: true` and [tfaCode] is null, throws [TfaRequiredException]
     *     without making the access POST. Caller prompts and retries.
     *   - If `tfa: true` and [tfaCode] is non-null but rejected, throws
     *     [TfaInvalidException].
     *
     * Wrong email / password throws [BadCredentialsException] (from either
     * step 1 or step 4). Server-side rejections that aren't bad-creds or
     * TFA throw the generic [AuthenticationException]. [java.io.IOException]
     * subtypes (timeouts, DNS failures) propagate unwrapped so callers can
     * distinguish network failure from authentication failure.
     *
     * Request shape: when [tfaCode] is null, the `tfa` field is omitted from
     * the `/auth/login/access` POST body entirely (not sent as null / empty).
     */
    /**
     * Compatibility overload for callers that already hold a String. The caller-owned String is
     * immutable and cannot be wiped; interactive authentication uses the CharArray overload.
     * The raw password is only used by local crypto and is never included in the HTTP request.
     *
     * The KDF and the mnemonic decryption run on the CharArray copy, so the wipe below covers every
     * buffer this method itself created; the caller's String stays (issue#83 E — the copy was wiped
     * before, but the crypto read the String, so the wipe touched nothing the crypto had read).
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

        // Step 4: access POST (omit `tfa` field when not provided).
        val accessBody = buildJsonObject {
            put("email", JsonPrimitive(email))
            put("password", JsonPrimitive(hashedPassword))
            if (tfaCode != null) put("tfa", JsonPrimitive(tfaCode))
        }
        val accessText = postLoginAccess(accessBody)
        // A decode error's message quotes the JSON it choked on — for the sign-in answer that is the JWT and the
        // encrypted mnemonic; rethrow in the same exception family with only the shape named (issue#83 E).
        val loginResult =
            try {
                json.decodeFromString<LoginAccessResponse>(accessText)
            } catch (e: kotlinx.serialization.SerializationException) {
                throw kotlinx.serialization.SerializationException(
                    "the sign-in answer is a payload this client cannot read (${org.krost.unidrive.auth.describeDecodeError(e)})",
                )
            }

        val rootFolderId = loginResult.rootFolderId()
        // Before anything is stored: another user than the one the profile's state belongs to is refused (archive#1241).
        val unprovenId = requireSameUserOfSignIn(loginResult)

        // Step 5: decrypt mnemonic with the password characters.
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
        // A sign-in brings fresh credentials: it may replace a file sealed under a key this process lacks.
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

    /**
     * HTTP seam: POST `/auth/login` with the given email; return the response body.
     * Throws [BadCredentialsException] on 4xx that indicates wrong credentials.
     * Test-overridable.
     */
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

    /**
     * HTTP seam: POST `/auth/login/access` with the given pre-built body; return the
     * response body. Throws [BadCredentialsException] for wrong-password 401, or
     * [TfaInvalidException] when the response body indicates 2FA rejection. The
     * caller is responsible for constructing the body with the right shape
     * (email + hashed password + optional `tfa`). Test-overridable.
     */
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
            // Internxt's API returns 401 for both wrong-password and wrong-TFA.
            // Distinguish by whether the request carried a tfa field.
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
     * Reports why stored credentials cannot be used. A non-interactive [console] also explains why an attempted
     * sign-in cannot prompt (archive#865). With no console, the caller may still choose to sign in afterward.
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
     * gkrost/unidrive-cli#267: loads the stored session. One that is missing or expired is signed in through [console]
     * ([InternxtProvider.signIn]), or refused with [signInRequired] without one ([InternxtProvider.authenticate]).
     */
    suspend fun signedIn(console: SignInConsole?) {
        initialize()
        if (isAuthenticated && !isJwtExpired()) return
        authenticateInteractive(console ?: throw signInRequired(console = null))
    }

    /**
     * Interactive email / password / 2FA sign-in, for a human on a terminal (`unidrive auth`).
     *
     * archive#865: without an interactive terminal there is nobody to answer the prompts — a daemon or
     * mount start here used to camp on `Internxt email: ` forever (hidden window, closed stdin).
     * Such a caller gets the typed [AuthRequiredException] instead, fast and non-interactively;
     * a front-end signs in via `auth login`, which takes the credentials without a console.
     */
    suspend fun authenticateInteractive(console: SignInConsole): InternxtCredentials {
        if (!console.isInteractive) throw signInRequired(console)
        val email = console.line("Internxt email: ")
        if (email.isBlank()) throw AuthenticationException("No email provided")

        val passwordChars = console.password("Password: ")
        if (passwordChars.isEmpty()) throw AuthenticationException("No password provided")
        // passwordChars stays populated during the readLine prompts between
        // retries. The outer finally guarantees zeroing on any exit (success,
        // BadCredentialsException, TfaInvalid exhaustion, or unexpected
        // throw). The raw password is used only by the local KDF and mnemonic
        // decryption; the HTTP body contains the derived hash, not the password.
        try {
            try {
                return authenticate(email, passwordChars, tfaCode = null)
            } catch (_: TfaRequiredException) {
                // First attempt told us 2FA is required; prompt and retry up to 3 times.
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
     * Returns the stored credentials, proactively refreshing the JWT if it has
     * expired or is within [JWT_REFRESH_MARGIN_MS] of expiry.
     *
     * UD-308: pre-UD-308 this just returned `credentials` or threw, leaving the
     * refresh to happen reactively when a downstream request came back 401. That
     * cost every cold-start-after-long-idle call an extra HTTP round-trip
     * (request → 401 → refresh → retry). Checking [isJwtNearExpiry] up front
     * lets us refresh once and skip the doomed request entirely. The day-of
     * margin extends the same logic to long-running syncs: a token with five
     * minutes left should be rotated *now* rather than mid-stream.
     *
     * [forceRefresh] is the reactive 401-replay knob mirroring OneDrive's
     * `TokenManager.getValidToken(forceRefresh)`. When the API layer sees an
     * unexpected 401 mid-request (the server rotated the token earlier than
     * our pre-expiry margin predicted, e.g. tenant policy change), it replays
     * the call after asking for `forceRefresh = true`, naming the jwt the
     * refused request carried ([rejectedJwt]). Concurrent forced callers
     * coalesce inside [refreshToken]'s [RefreshableTokenLatch]: callers still
     * in flight when the refresh commits take its value, and a replay that
     * arrives after it names a jwt the stored one already differs from — the
     * rotation answers it, so no further HTTP refresh is issued.
     *
     * Refresh goes through [refreshToken], which serialises concurrent callers via
     * [RefreshableTokenLatch] (UD-338) — we deliberately do not duplicate any of
     * that machinery here.
     *
     * archive#1066: a proactive refresh that fails transiently (408/429/5xx, see [fetchRefreshedJwt]) leaves
     * the call on the stored token while that has not expired — the margin exists to rotate early, it
     * says nothing against a token that is still good, and a failing refresh route must not fail the
     * Drive and bridge calls that do not need a new one. The next call tries the refresh again. A
     * forced refresh (the token was rejected) and an expired token still fail.
     *
     * Absent credentials (never authenticated) still throw [AuthenticationException]
     * — the contract for that case is unchanged.
     */
    suspend fun getValidCredentials(
        forceRefresh: Boolean = false,
        rejectedJwt: String? = null,
    ): InternxtCredentials {
        val current = signedIn()
        if (forceRefresh) return refreshToken(rejectedJwt)
        // Refresh both for already-expired tokens (UD-308 cold-start fast path)
        // and for tokens within the effective margin of expiry (see
        // [effectiveRefreshMarginMs]). The margin prevents the case where a
        // long-running sync starts with a 5-minute-remaining token, then trips
        // the un-replayed 401 path mid-stream and surfaces an interactive
        // re-auth prompt to the user.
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
            // Signed out while the refresh was tried: the credentials it started from are not used any more.
            signedIn()
        }
    }

    private fun signedIn(): InternxtCredentials = credentials ?: throw AuthenticationException("Not authenticated")

    /**
     * archive#334: the pre-expiry margin in effect for the stored JWT. The fixed
     * [JWT_REFRESH_MARGIN_MS] assumes a token lifetime well above 24 h; if the
     * vendor shortens the lifetime below it, every fresh token counts as near
     * expiry and each [getValidCredentials] burns a sequential /users/refresh
     * round-trip (the latch coalesces concurrent callers, not sequential ones)
     * — a permanent refresh storm doubling latency and inviting 429s.
     *
     * The margin therefore clamps to a quarter of the observed lifetime
     * (`exp - iat`, decoded from the JWT): min(24 h, lifetime / 4). Tokens
     * without those claims (or unparseable ones) keep the fixed margin —
     * today's behaviour. A quarter keeps the UD-308 shape: a long clean runway
     * followed by a wide proactive-rotation window, scaled to the actual token.
     */
    private fun effectiveRefreshMarginMs(): Long {
        val jwt = credentials?.jwt ?: return JWT_REFRESH_MARGIN_MS
        val body = JwtExtractor.decodeBody(jwt) ?: return JWT_REFRESH_MARGIN_MS
        val exp = body["exp"]?.jsonPrimitive?.longOrNull ?: return JWT_REFRESH_MARGIN_MS
        val iat = body["iat"]?.jsonPrimitive?.longOrNull ?: return JWT_REFRESH_MARGIN_MS
        val lifetimeMs = (exp - iat).coerceAtLeast(0L) * 1000L
        return minOf(JWT_REFRESH_MARGIN_MS, lifetimeMs / 4)
    }

    /**
     * The uuid of the user the stored credentials belong to, for a profile signed in before ids were kept
     * ([org.krost.unidrive.AccountOwner.recordIfMissing]). Read from the stored JWT's payload, so there is no network
     * call and nothing is refreshed or rotated: `payload.uuid` (the drive token's nested claim) else a top-level `uuid`.
     * Null when the token carries none (one INFO line); the caller then records nothing. The id recorded from the claim
     * is UNPROVEN ([UnprovenAccountId]) until a sign-in replaces it with the login answer's `user.uuid`.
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

    /**
     * What a sign-in may do with the user it signed in, before it stores anything. Returns the stored id when it is
     * unproven (start-up took it from the token's claim), else null.
     *  - proven id: the login answer's `user.uuid` is compared with it, as every sign-in does ([AccountOwner]);
     *  - unproven id: the NEW token's claim is compared with it (the same source on both sides, so a claim that is not
     *    the user.uuid can never refuse the owner): equal is the same user, different is [AccountChangedException], a
     *    token without the claim is [AccountUnverifiedException];
     *  - a claim that disagrees with user.uuid never refuses a sign-in: one WARN, user.uuid is stored as the proven id.
     */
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

    /**
     * The ONE source of the id at start-up: the uuid claim of a JWT (`payload.uuid`, else `uuid`), null when it has none.
     * A sign-in proves it equal to the login answer's `user.uuid` before it stores anything, so the id recorded at
     * start-up can never differ from the one a sign-in compares.
     */
    internal fun uuidClaim(jwt: String): String? {
        val body = JwtExtractor.decodeBody(jwt) ?: return null
        val claim = (body["payload"] as? kotlinx.serialization.json.JsonObject)?.get("uuid") ?: body["uuid"]
        return (claim as? kotlinx.serialization.json.JsonPrimitive)
            ?.takeIf { it.isString }
            ?.content
            ?.trim()
            ?.takeIf { it.isNotEmpty() }
    }

    /**
     * Network seam for the refresh roundtrip. Protected + open so tests can override
     * with a counting fake without pulling a full HTTP mock into the test classpath.
     * Production callers MUST go through [refreshToken], never this directly — it is
     * the serialization boundary that makes the double-checked locking work.
     */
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
            // 408 / 429 / 5xx say nothing about the token: a gateway hiccup (live: a
            // Cloudflare 502 `retryable:true, retry_after:60`) must not read as
            // "expired, re-authenticate" — callers treat AuthenticationException as
            // fatal and a watch daemon would stop. 401/403 (and any other 4xx) really
            // are a rejected token. The retry hint is information only; the caller's
            // own backoff decides when to try again.
            if (HttpRetryBudget.isTransientHttpStatus(status)) {
                throw TransientNetworkException(detail, requestId = requestId)
            }
            throw AuthenticationException(detail, requestId = requestId)
        }
        return json.decodeFromString<TokenRefreshResponse>(response.bodyAsText()).newToken
    }

    /**
     * Refresh the stored JWT. Concurrent callers are serialized through [refreshMutex]
     * and double-check the in-memory jwt after acquiring the lock: if another coroutine
     * has already rotated the token while we were waiting, we return the fresh value
     * instead of making a redundant (and potentially invalidating) second HTTP call.
     *
     * [rejectedJwt] is the token the caller's own rejected request carried, when it knows it:
     * a replay that arrives after another caller's refresh committed then sees a stored jwt that
     * already differs from it and takes that value instead of rotating it a second time. Without
     * a name, the snapshot of the jwt at entry decides, as before.
     */
    suspend fun refreshToken(rejectedJwt: String? = null): InternxtCredentials {
        val stale = rejectedJwt ?: (credentials ?: throw AuthenticationException("Not authenticated")).jwt
        // UD-338: serialisation + NonCancellable wrap delegated to
        // RefreshableTokenLatch (replaces the inline `refreshMutex.withLock {
        // ... withContext(NonCancellable) { ... } }` pattern that mirrored
        // UD-310/UD-331 by hand). Double-check predicate (`jwt != stale`)
        // stays here because it's the Internxt-specific "did someone else
        // already refresh?" answer.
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

    // UD-344: load / save / delete go through the shared `CredentialStore`.
    // Pre-UD-344 this was a non-atomic `Files.writeString` — UD-312's atomic-move
    // race-window fix only existed in OneDrive's copy. Lifting closes the gap
    // for Internxt without copy-pasting the logic.
    //
    // The shipped Linux factory injects Secret Service protection. The
    // credential store migrates legacy plaintext only after keyring storage
    // succeeds and replaces it atomically.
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
