package org.krost.unidrive.internxt

import org.krost.unidrive.ClientVersion
import org.krost.unidrive.io.defaultTokenPath
import org.krost.unidrive.auth.CredentialProtector
import org.krost.unidrive.auth.CredentialProtectors
import org.krost.unidrive.auth.KeyedCredentialProtector
import java.nio.file.Path

data class InternxtConfig(
    val tokenPath: Path = defaultTokenPath("internxt"),
        // Read when the config is built: `main` announces the build's version first. INTERNXT_CLIENT_VERSION is for a gateway
        // that rejects the real version string; the client name is fixed and no desktop-client header exists.
    val clientVersion: String = clientVersionFrom(System.getenv("INTERNXT_CLIENT_VERSION")),
    val notificationsUrl: String = System.getenv("INTERNXT_NOTIFICATIONS_URL") ?: NOTIFICATIONS_URL,
        // INTERNXT_API_URL points the Drive API at a local fault proxy for live checks; loopback http only.
    val apiBaseUrl: String = resolveApiBaseUrl(System.getenv("INTERNXT_API_URL")),
        // The same for the bridge (shard sessions, file info, finish): INTERNXT_BRIDGE_URL.
    val bridgeBaseUrl: String = resolveBridgeBaseUrl(System.getenv("INTERNXT_BRIDGE_URL")),
    val keepOverwritten: Boolean = false,
        // AES-CTR has no MAC, so the recorded shard hash is the only integrity check: a hash in a shape this client cannot
        // check is refused unless `allow_unverified_shard_hash` is set, then read unchecked with a WARN.
    val allowUnverifiedShardHash: Boolean = false,
        // `internxt_strict_names`: a name the official clients would not accept ([InternxtNameRules]) is refused before any
        // request, with `name_incompatible: <rule>`.
    val strictNames: Boolean = false,
        // Files with ciphertext up to [uploadCutoffMb] use one PUT, above it [uploadChunkMb] parts, [uploadConcurrency] at a
        // time. Validated by the factory.
    val uploadConcurrency: Int = DEFAULT_UPLOAD_CONCURRENCY,
    val uploadChunkMb: Int = DEFAULT_UPLOAD_CHUNK_MB,
    val uploadCutoffMb: Int = DEFAULT_UPLOAD_CUTOFF_MB,
        // The socket.io client is off unless INTERNXT_NOTIFICATIONS is on/1/true: sync polls and never contacts the host.
    val notificationsEnabled: Boolean = parseNotificationsEnabled(System.getenv("INTERNXT_NOTIFICATIONS")),
        /** The platform credential store under the vault-key seal (a no-op until the vault turns sealing on). */
    val credentialProtector: CredentialProtector? = internxtCredentialProtector(),
) {
    companion object {
        internal fun clientVersionFrom(override: String?): String = override?.takeIf { it.isNotBlank() } ?: ClientVersion.current() ?: CLIENT_VERSION

        internal fun parseNotificationsEnabled(raw: String?): Boolean = raw?.trim()?.lowercase() in setOf("on", "1", "true")

                /** The `INTERNXT_API_URL` seam or [API_BASE_URL]; a value that is not loopback http fails fast. */
        internal fun resolveApiBaseUrl(raw: String?): String =
            raw?.trim()?.takeIf { it.isNotEmpty() }?.let { validatedSeamUri(it, "INTERNXT_API_URL").toString() } ?: API_BASE_URL

                /** The same for the bridge. */
        internal fun resolveBridgeBaseUrl(raw: String?): String =
            raw?.trim()?.takeIf { it.isNotEmpty() }?.let { validatedSeamUri(it, "INTERNXT_BRIDGE_URL").toString().trimEnd('/') }
                ?: BRIDGE_BASE_URL

                /** The loopback host the seam names (brackets stripped), null when unset. */
        internal fun seamLoopbackHost(raw: String?): String? = seamLoopbackHost(raw, "INTERNXT_API_URL")

        /** The same for the bridge seam. */
        internal fun bridgeSeamLoopbackHost(raw: String?): String? = seamLoopbackHost(raw, "INTERNXT_BRIDGE_URL")

        private fun seamLoopbackHost(raw: String?, variable: String): String? =
            raw?.trim()?.takeIf { it.isNotEmpty() }?.let { validatedSeamUri(it, variable).host.lowercase().removeSurrounding("[", "]") }

        private fun validatedSeamUri(raw: String, variable: String): java.net.URI {
            val uri = runCatching { java.net.URI(raw) }.getOrNull()
            val host = uri?.host?.lowercase()?.removeSurrounding("[", "]")
            if (uri?.scheme != "http" || host !in LOOPBACK_HOSTS) {
                throw IllegalStateException(
                    "$variable is a test-only seam and accepts only a plain http URL on a loopback host " +
                        "(http://127.0.0.1:<port>/drive, http://localhost:<port>/..., http://[::1]:<port>/...); got: \"$raw\"",
                )
            }
            return uri
        }

        const val API_BASE_URL = "https://gateway.internxt.com/drive"
        const val BRIDGE_BASE_URL = "https://api.internxt.com"
        private val LOOPBACK_HOSTS = setOf("127.0.0.1", "localhost", "::1")
        const val CLIENT_NAME = "universal-drive-core"
        const val CLIENT_VERSION = "0.0.1"
        const val NOTIFICATIONS_URL = "https://notifications.internxt.com"

                // Concurrency 1 is a single stream; 5 MB is the smallest part the bridge accepts; files up to 100 MB by default
                // go in one PUT.
        const val DEFAULT_UPLOAD_CONCURRENCY: Int = 4
        const val MAX_UPLOAD_CONCURRENCY: Int = 16
        const val DEFAULT_UPLOAD_CHUNK_MB: Int = 32
        const val MIN_UPLOAD_CHUNK_MB: Int = 5
        const val DEFAULT_UPLOAD_CUTOFF_MB: Int = 100
        const val MIN_UPLOAD_CUTOFF_MB: Int = 100

        /** The bridge refuses more than 10,000 parts per upload; the chunk size grows to honour that. */
        const val MAX_MULTIPART_PARTS: Int = 10_000

        // Public encryption salt from Internxt's open-source desktop client (not a secret).
        // Used in password hashing during auth. Override via env var for custom deployments.
        val CRYPTO_KEY: String = System.getenv("INTERNXT_CRYPTO_KEY") ?: "6KYQBP847D4ATSFA"

                /** No public maximum is documented. */
        const val LISTING_PAGE_SIZE: Int = 999

                /** `GET /folders/v2/content/{uuid}/...`: the server validates `limit` as 50..1000. */
        const val FOLDER_CONTENT_CURSOR_PAGE_SIZE: Int = 1000

                /** The deprecated offset endpoint requires `limit` 1..50; 999 answers 400. */
        const val FOLDER_CONTENT_OFFSET_PAGE_SIZE: Int = 50

                /** `GET /sharings/...`: `page` is 0-based, 50 the server's default. */
        const val SHARINGS_PAGE_SIZE: Int = 50

        const val RESUME_TTL_MS: Long = 7L * 24L * 60L * 60L * 1000L

        const val URL_TTL_MS: Long = 10L * 60L * 1000L

                /**
         * The tombstone GC skips sidecars with a younger file mtime (the only age an unparseable one has): one being
         * rewritten can briefly fail to read or parse, which is no proof of garbage.
         */
        const val TOMBSTONE_GC_GRACE_MS: Long = 10L * 60L * 1000L

                /** Minimum gap between two tombstone sweeps; the first upload after start sweeps. */
        const val TOMBSTONE_GC_INTERVAL_MS: Long = 10L * 60L * 1000L

                /** `/files/sync` and `/folders/sync`; 1000 is the most they take. */
        const val SYNC_PAGE_SIZE: Int = 1000
    }
}

/** The protector of credentials.json, which holds the mnemonic: the platform one under the vault-key seal. */
fun internxtCredentialProtector(): CredentialProtector = KeyedCredentialProtector(CredentialProtectors.internxtPlatform())
