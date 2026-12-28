package org.krost.unidrive.dropbox

import org.krost.unidrive.ClientVersion
import org.krost.unidrive.auth.CredentialProtector
import org.krost.unidrive.io.defaultTokenPath
import java.nio.file.Path

/** One Dropbox profile. [appKey] is the key of a Dropbox app registered as a public client (PKCE, no secret) with [redirectUri] among its redirect URIs. */
data class DropboxConfig(
    val appKey: String,
    val tokenPath: Path = defaultTokenPath("dropbox"),
    val oauthCallbackPort: Int = resolveOAuthCallbackPort(System.getenv(OAUTH_PORT_ENV)),
    val oauthRedirectHost: String = DEFAULT_REDIRECT_HOST,
    val redirectUri: String = "http://$oauthRedirectHost:$oauthCallbackPort/callback",
    val userAgent: String = DEFAULT_USER_AGENT,
    val apiBase: String = API_BASE,
    val contentBase: String = CONTENT_BASE,
    val notifyBase: String = NOTIFY_BASE,
    val authorizeUrl: String = AUTHORIZE_URL,
    val tokenUrl: String = TOKEN_URL,
    val simpleUploadMaxBytes: Long = SIMPLE_UPLOAD_MAX_BYTES,
    /** The size of one upload-session append; a multiple of Dropbox's 4 MiB block. */
    val uploadChunkBytes: Int = UPLOAD_CHUNK_BYTES,
    // Protects token.json and the pending sign-in at rest. Null keeps the owner-only plaintext file.
    val credentialProtector: CredentialProtector? = null,
) {
    companion object {
        const val API_BASE = "https://api.dropboxapi.com/2"
        const val CONTENT_BASE = "https://content.dropboxapi.com/2"
        const val NOTIFY_BASE = "https://notify.dropboxapi.com/2"
        const val AUTHORIZE_URL = "https://www.dropbox.com/oauth2/authorize"
        const val TOKEN_URL = "https://api.dropboxapi.com/oauth2/token"
        const val DEFAULT_CLIENT_VERSION = "0.0.1"

        val DEFAULT_USER_AGENT: String
            get() = "universal-drive-core/${ClientVersion.current() ?: DEFAULT_CLIENT_VERSION}"

        // Dropbox takes at most 150 MiB in one files/upload call.
        const val SIMPLE_UPLOAD_MAX_BYTES: Long = 128L * 1024 * 1024
        const val UPLOAD_CHUNK_BYTES: Int = 16 * 1024 * 1024

        const val DEFAULT_OAUTH_CALLBACK_PORT = 8080

        /** Profile key that picks the host of the redirect URI: `127.0.0.1` (default, RFC 8252 section 7.3) or `localhost`. */
        const val REDIRECT_HOST_KEY = "oauth_redirect_host"
        const val DEFAULT_REDIRECT_HOST = "127.0.0.1"
        const val FALLBACK_REDIRECT_HOST = "localhost"

        /** The redirect host from [REDIRECT_HOST_KEY]: only `localhost` (for an app registered with it) changes the default. */
        fun resolveRedirectHost(raw: String?): String =
            if (raw?.trim()?.lowercase() == FALLBACK_REDIRECT_HOST) FALLBACK_REDIRECT_HOST else DEFAULT_REDIRECT_HOST

        const val OAUTH_PORT_ENV = "UNIDRIVE_DROPBOX_OAUTH_PORT"

        const val CLIENT_ID_ENV = "UNIDRIVE_DROPBOX_CLIENT_ID"

        private val log = org.slf4j.LoggerFactory.getLogger(DropboxConfig::class.java)

        /** A port in 1..65535 from [OAUTH_PORT_ENV]; absent or unusable means the default (an unusable one is reported). */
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
}
