package org.krost.unidrive.onedrive

import org.krost.unidrive.ClientVersion
import org.krost.unidrive.auth.CredentialProtector
import org.krost.unidrive.http.SlowStreamPolicy
import org.krost.unidrive.io.defaultTokenPath
import java.nio.file.Path

data class OneDriveConfig(
    val applicationId: String = DEFAULT_APP_ID,
    val tokenPath: Path = defaultTokenPath("onedrive"),
    val userAgent: String = DEFAULT_USER_AGENT,
    val oauthCallbackPort: Int = resolveOAuthCallbackPort(System.getenv(OAUTH_PORT_ENV)),
    val oauthRedirectHost: String = DEFAULT_REDIRECT_HOST,
    val redirectUri: String = "http://$oauthRedirectHost:$oauthCallbackPort/callback",
    val authEndpoint: String = DEFAULT_AUTH_ENDPOINT,
    val webhookEnabled: Boolean = false,
    val webhookPort: Int = 8081,
    // archive#111: open the socket.io change channel when the engine asks for remote-change hints (profile key remote_notifications).
    val remoteNotifications: Boolean = true,
    // archive#1261: protects token.json at rest, as InternxtConfig.credentialProtector does. Null keeps the owner-only
    // plaintext file the desktop writes today; the Android app passes its Keystore-backed protector.
    val credentialProtector: CredentialProtector? = null,
    // The drive every request addresses, relative to the Graph base.
    val drivePath: String = DRIVE_PATH,
    // Size of one upload-session fragment, in MiB (profile key upload_fragment_mb); see [resolveUploadFragmentMib].
    val uploadFragmentMib: Int = DEFAULT_UPLOAD_FRAGMENT_MIB,
    // #1415 R2: re-dial a download stream that stays far below this profile's usual rate (profile key download_slow_redial; off by default).
    val slowStreamRedial: SlowStreamPolicy = SlowStreamPolicy(),
) {
    init {
        requireUploadFragmentMib(uploadFragmentMib) // a direct construction or copy is held to what the profile key is
    }

    companion object {
        /** The fragment size of an upload session when the profile does not name one. */
        const val DEFAULT_UPLOAD_FRAGMENT_MIB = 10

        /** Profile key that sets [uploadFragmentMib]. */
        const val UPLOAD_FRAGMENT_KEY = "upload_fragment_mb"

        // Graph takes every fragment but the last as a multiple of 320 KiB; whole MiB values that are one are the multiples of 5 MiB
        // (5 MiB = 16 x 320 KiB). The documented ceiling of one request is 60 MiB; 50 keeps clear of it.
        private const val FRAGMENT_STEP_MIB = 5
        private const val FRAGMENT_MAX_MIB = 50

        /**
         * The fragment size of the profile key [UPLOAD_FRAGMENT_KEY] in MiB: absent or blank is [DEFAULT_UPLOAD_FRAGMENT_MIB]; a value
         * that is not a whole multiple of 5 MiB between 5 and 50 is refused (a misaligned fragment would be refused by Graph).
         */
        fun resolveUploadFragmentMib(raw: String?): Int {
            val text = raw?.trim().orEmpty()
            if (text.isEmpty()) return DEFAULT_UPLOAD_FRAGMENT_MIB
            val mib =
                text.toIntOrNull()
                    ?: throw IllegalArgumentException("$UPLOAD_FRAGMENT_KEY must be a whole number of MiB (a multiple of $FRAGMENT_STEP_MIB, up to $FRAGMENT_MAX_MIB), got '$text'")
            return requireUploadFragmentMib(mib)
        }

        /** [mib] when it is a fragment size Graph takes (a multiple of 5 MiB between 5 and 50); otherwise IllegalArgumentException. */
        fun requireUploadFragmentMib(mib: Int): Int {
            require(mib in FRAGMENT_STEP_MIB..FRAGMENT_MAX_MIB && mib % FRAGMENT_STEP_MIB == 0) {
                "$UPLOAD_FRAGMENT_KEY must be a multiple of $FRAGMENT_STEP_MIB MiB between $FRAGMENT_STEP_MIB and $FRAGMENT_MAX_MIB (Graph wants multiples of 320 KiB), got $mib"
            }
            return mib
        }

        const val DEFAULT_APP_ID = "aa961a73-f4ac-41d9-8150-0a18f330ff6c"
        const val DEFAULT_CLIENT_VERSION = "0.0.1"

        val DEFAULT_USER_AGENT: String
            get() = "ISV|Universal-Drive|universal-drive-core/${ClientVersion.current() ?: DEFAULT_CLIENT_VERSION}"
        const val DEFAULT_OAUTH_CALLBACK_PORT = 8080

        /** Profile key that picks the host of the redirect URI: `127.0.0.1` (default, RFC 8252 section 7.3) or `localhost`. */
        const val REDIRECT_HOST_KEY = "oauth_redirect_host"
        const val DEFAULT_REDIRECT_HOST = "127.0.0.1"
        const val FALLBACK_REDIRECT_HOST = "localhost"

        /**
         * The host of the redirect URI from the profile key [REDIRECT_HOST_KEY]. Only `localhost` (the fallback for an app
         * registered before the move to the loopback IP) changes the default; anything else keeps `127.0.0.1`.
         */
        fun resolveRedirectHost(raw: String?): String =
            if (raw?.trim()?.lowercase() == FALLBACK_REDIRECT_HOST) FALLBACK_REDIRECT_HOST else DEFAULT_REDIRECT_HOST
        const val DEFAULT_REDIRECT_URI = "http://$DEFAULT_REDIRECT_HOST:$DEFAULT_OAUTH_CALLBACK_PORT/callback"
        /** The drive the provider addresses, relative to the Graph base: the personal drive of the signed-in account. */
        const val DRIVE_PATH = "/me/drive"
        const val DEFAULT_AUTH_ENDPOINT = "https://login.microsoftonline.com/consumers/oauth2/v2.0"

        /**
         * The default Graph scope the provider asks for: full access to the signed-in user's own files. It covers every
         * operation of the default profile — sync, uploads, downloads, shares, trash, the account lookups — and the
         * socket.io change channel on both account types (the websocket endpoint names Files.Read as least privileged
         * and Files.ReadWrite among its higher-privileged alternatives). On personal accounts it also covers files
         * shared with the signed-in user (OneDrive permissions reference, Remarks).
         */
        const val GRAPH_FILES_SCOPE = "https://graph.microsoft.com/Files.ReadWrite"

        /** The read-all form: what a webhook subscription on OneDrive for Business names for a delegated token. */
        const val GRAPH_FILES_READ_ALL_SCOPE = "https://graph.microsoft.com/Files.Read.All"

        /** Tenant segments of an authority that have no tenant admin to ask: personal accounts, and the one Microsoft says not to use for admin consent. */
        private val TENANTS_WITHOUT_ADMIN = setOf("consumers", "common")

        /** Environment variable that moves the browser sign-in callback off the default port. */
        const val OAUTH_PORT_ENV = "UNIDRIVE_ONEDRIVE_OAUTH_PORT"

        const val GRAPH_BASE_URL = "https://graph.microsoft.com"
        const val GRAPH_VERSION = "v1.0"

        private val log = org.slf4j.LoggerFactory.getLogger(OneDriveConfig::class.java)

        /**
         * Parse the [OAUTH_PORT_ENV] value: a port in 1..65535. Absent means the default; an unusable
         * value is reported and also falls back to the default, so a typo cannot silently pick a port.
         */
        fun resolveOAuthCallbackPort(raw: String?): Int {
            if (raw == null) return DEFAULT_OAUTH_CALLBACK_PORT
            val port = raw.trim().toIntOrNull()
            if (port == null || port !in 1..65535) {
                log.warn("Ignoring {}='{}' (expected a port in 1..65535); using {}", OAUTH_PORT_ENV, raw, DEFAULT_OAUTH_CALLBACK_PORT)
                return DEFAULT_OAUTH_CALLBACK_PORT
            }
            return port
        }
    }

    /**
     * The Graph scopes this profile's sign-in and its admin-consent URL ask for. The default is the own-drive read/write
     * scope alone. A webhook subscription on OneDrive for Business needs the read-all form, asked at sign-in on every
     * authority a personal account cannot be signed in at. [OAuthService] adds the OIDC scopes.
     */
    fun requestedGraphScopes(): List<String> =
        buildList {
            add(GRAPH_FILES_SCOPE)
            if (webhookEnabled && isWorkOrSchoolAuthority()) add(GRAPH_FILES_READ_ALL_SCOPE)
        }

    /**
     * The tenant-wide admin-consent URL of this [authEndpoint]'s tenant, or null when there is no tenant admin to ask. A
     * work or school tenant that leaves user consent off refuses the sign-in until its admin granted consent for the app
     * once; Microsoft documents the URL as `https://login.microsoftonline.com/{tenant}/v2.0/adminconsent` with required
     * client_id, scope and redirect_uri, and names `organizations` as the tenant to use (never `common`). The redirect is
     * the registered loopback callback: after the approval the browser lands there and answers nothing — the consent is
     * already granted. Null also for anything that is not a `https://login.microsoftonline.com/{tenant}/oauth2/v2.0`
     * authority (the shape `profile set authority_url` keeps, a hand-edited config may not), so a URL is never derived
     * from an endpoint this engine does not talk to.
     */
    fun adminConsentUrl(): String? {
        val tenant = consentTenant() ?: return null
        return io.ktor.http.URLBuilder(
            protocol = io.ktor.http.URLProtocol.HTTPS,
            host = "login.microsoftonline.com",
            pathSegments = listOf(tenant, "v2.0", "adminconsent"),
        ).apply {
            parameters.append("client_id", applicationId)
            parameters.append("scope", requestedGraphScopes().joinToString(" "))
            parameters.append("redirect_uri", redirectUri)
        }.buildString()
    }

    private fun consentTenant(): String? = authorityTenant()?.takeUnless { it.lowercase() in TENANTS_WITHOUT_ADMIN }

    /** True on every authority a personal account cannot be signed in at, where a webhook subscription names Files.Read.All. */
    internal fun isWorkOrSchoolAuthority(): Boolean = authorityTenant()?.lowercase() != "consumers"

    // The tenant segment of a `https://login.microsoftonline.com/{tenant}/oauth2/v2.0` authority, as typed; null for
    // anything else, which then reads as neither personal nor consentable.
    private fun authorityTenant(): String? {
        val uri =
            try {
                java.net.URI(authEndpoint)
            } catch (_: Exception) {
                return null
            }
        if (uri.scheme?.lowercase() != "https") return null
        if (uri.host?.lowercase() != "login.microsoftonline.com") return null
        if (uri.port != -1 && uri.port != 443) return null
        if (uri.userInfo != null || uri.rawQuery != null || uri.fragment != null) return null
        val segments = uri.rawPath?.trimEnd('/')?.split('/')?.filter(String::isNotEmpty) ?: return null
        if (segments.size != 3 || segments[1] != "oauth2" || segments[2] != "v2.0") return null
        return segments[0]
    }
}
