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
    val remoteNotifications: Boolean = true,
    // Null keeps the owner-only plaintext token.json.
    val credentialProtector: CredentialProtector? = null,
    val drivePath: String = DRIVE_PATH,
    val uploadFragmentMib: Int = DEFAULT_UPLOAD_FRAGMENT_MIB,
    val slowStreamRedial: SlowStreamPolicy = SlowStreamPolicy(),
) {
    init {
        requireUploadFragmentMib(uploadFragmentMib)
    }

    companion object {
        const val DEFAULT_UPLOAD_FRAGMENT_MIB = 10

        const val UPLOAD_FRAGMENT_KEY = "upload_fragment_mb"

        // Graph requires non-final fragments to be multiples of 320 KiB (5 MiB = 16 x 320 KiB); documented cap is 60 MiB.
        private const val FRAGMENT_STEP_MIB = 5
        private const val FRAGMENT_MAX_MIB = 50

        /** Parses [UPLOAD_FRAGMENT_KEY] in MiB; blank uses the default, non-multiples of 5 MiB in 5..50 throw. */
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

        /** `127.0.0.1` (default, RFC 8252 §7.3) or `localhost`. */
        const val REDIRECT_HOST_KEY = "oauth_redirect_host"
        const val DEFAULT_REDIRECT_HOST = "127.0.0.1"
        const val FALLBACK_REDIRECT_HOST = "localhost"

        fun resolveRedirectHost(raw: String?): String =
            if (raw?.trim()?.lowercase() == FALLBACK_REDIRECT_HOST) FALLBACK_REDIRECT_HOST else DEFAULT_REDIRECT_HOST
        const val DEFAULT_REDIRECT_URI = "http://$DEFAULT_REDIRECT_HOST:$DEFAULT_OAUTH_CALLBACK_PORT/callback"
        const val DRIVE_PATH = "/me/drive"
        const val DEFAULT_AUTH_ENDPOINT = "https://login.microsoftonline.com/consumers/oauth2/v2.0"

        /** Default Graph scope; covers own files, socket.io notifications, and personal shared items. */
        const val GRAPH_FILES_SCOPE = "https://graph.microsoft.com/Files.ReadWrite"

        /** Required for delegated webhook subscriptions on OneDrive for Business. */
        const val GRAPH_FILES_READ_ALL_SCOPE = "https://graph.microsoft.com/Files.Read.All"

        // Personal accounts and `common` have no tenant admin for admin consent.
        private val TENANTS_WITHOUT_ADMIN = setOf("consumers", "common")

        const val OAUTH_PORT_ENV = "UNIDRIVE_ONEDRIVE_OAUTH_PORT"

        const val GRAPH_BASE_URL = "https://graph.microsoft.com"
        const val GRAPH_VERSION = "v1.0"

        private val log = org.slf4j.LoggerFactory.getLogger(OneDriveConfig::class.java)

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

    /** Graph scopes requested at sign-in; adds [GRAPH_FILES_READ_ALL_SCOPE] for work/school webhooks. */
    fun requestedGraphScopes(): List<String> =
        buildList {
            add(GRAPH_FILES_SCOPE)
            if (webhookEnabled && isWorkOrSchoolAuthority()) add(GRAPH_FILES_READ_ALL_SCOPE)
        }

    /** Tenant-wide admin-consent URL, or null when no tenant admin applies (`consumers`, `common`, or non-Entra authority). */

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

    internal fun isWorkOrSchoolAuthority(): Boolean = authorityTenant()?.lowercase() != "consumers"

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
