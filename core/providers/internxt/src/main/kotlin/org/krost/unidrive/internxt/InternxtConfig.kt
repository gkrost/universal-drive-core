package org.krost.unidrive.internxt

import org.krost.unidrive.ClientVersion
import org.krost.unidrive.io.defaultTokenPath
import org.krost.unidrive.auth.CredentialProtector
import org.krost.unidrive.auth.CredentialProtectors
import org.krost.unidrive.auth.KeyedCredentialProtector
import java.nio.file.Path

data class InternxtConfig(
    val tokenPath: Path = defaultTokenPath("internxt"),
    // The default is read when the config is built: `main` announces the build's version before the first provider.
    // INTERNXT_CLIENT_VERSION is an escape hatch for a gateway that rejects the real version string; the client name
    // is fixed and no desktop-client header exists (gkrost/unidrive-cli#1241).
    val clientVersion: String = clientVersionFrom(System.getenv("INTERNXT_CLIENT_VERSION")),
    val notificationsUrl: String = System.getenv("INTERNXT_NOTIFICATIONS_URL") ?: NOTIFICATIONS_URL,
    // Issue #22: INTERNXT_API_URL points the Drive API at a local fault proxy for the live checks.
    // Loopback http only (see [resolveApiBaseUrl]); unset the process runs against the constant as before.
    val apiBaseUrl: String = resolveApiBaseUrl(System.getenv("INTERNXT_API_URL")),
    // The same seam for the bridge (shard sessions, file info, upload finish): INTERNXT_BRIDGE_URL, loopback http
    // only (see [resolveBridgeBaseUrl]); unset the process runs against the constant as before.
    val bridgeBaseUrl: String = resolveBridgeBaseUrl(System.getenv("INTERNXT_BRIDGE_URL")),
    val keepOverwritten: Boolean = false,
    // The content is AES-CTR with no MAC: the shard hash the bridge recorded is the only integrity check. A download
    // whose recorded hash is in no shape this client can check (blank, another length, not hex) is refused unless this
    // is set, per profile (`allow_unverified_shard_hash = true`); it is then read without the check and a WARN says so.
    val allowUnverifiedShardHash: Boolean = false,
    // `internxt_strict_names = true`, per profile: a create, upload, move or rename to a name the official Internxt clients
    // would not accept ([InternxtNameRules]) is refused before any request, with the reason `name_incompatible: <rule>`.
    val strictNames: Boolean = false,
    // archive#578: the multipart upload policy, per profile. Files whose ciphertext is at or
    // below [uploadCutoffMb] keep the single PUT; above it they go out in
    // [uploadChunkMb] parts, [uploadConcurrency] at a time. Validated by the factory.
    val uploadConcurrency: Int = DEFAULT_UPLOAD_CONCURRENCY,
    val uploadChunkMb: Int = DEFAULT_UPLOAD_CHUNK_MB,
    val uploadCutoffMb: Int = DEFAULT_UPLOAD_CUTOFF_MB,
    // The socket.io wake-signal client is OFF unless INTERNXT_NOTIFICATIONS=on (also 1 / true) opts in:
    // sync relies on the adaptive poll alone and the notifications host is never contacted.
    val notificationsEnabled: Boolean = parseNotificationsEnabled(System.getenv("INTERNXT_NOTIFICATIONS")),
    /**
     * The current host's native credential store is the secure default for every auth entrypoint, under the vault-key
     * seal of gkrost/unidrive-cli#797 (a no-op until the vault turns sealing on).
     */
    val credentialProtector: CredentialProtector? = internxtCredentialProtector(),
) {
    companion object {
        internal fun clientVersionFrom(override: String?): String = override?.takeIf { it.isNotBlank() } ?: ClientVersion.current() ?: CLIENT_VERSION

        internal fun parseNotificationsEnabled(raw: String?): Boolean = raw?.trim()?.lowercase() in setOf("on", "1", "true")

        /**
         * The API base URL of this process: [API_BASE_URL], or the `INTERNXT_API_URL` test seam's URL when that is
         * set and of the only accepted form (plain http on a loopback host). Any other value fails fast here, where
         * the provider is built, instead of sending live traffic somewhere it was not meant to go.
         */
        internal fun resolveApiBaseUrl(raw: String?): String =
            raw?.trim()?.takeIf { it.isNotEmpty() }?.let { validatedSeamUri(it, "INTERNXT_API_URL").toString() } ?: API_BASE_URL

        /** The bridge base URL of this process: [BRIDGE_BASE_URL], or the `INTERNXT_BRIDGE_URL` seam's URL, validated like the API seam. */
        internal fun resolveBridgeBaseUrl(raw: String?): String =
            raw?.trim()?.takeIf { it.isNotEmpty() }?.let { validatedSeamUri(it, "INTERNXT_BRIDGE_URL").toString().trimEnd('/') }
                ?: BRIDGE_BASE_URL

        /** The loopback host the seam names (its ipv6 brackets stripped), or null when the seam is unset. */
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

        // archive#578 defaults and bounds (the issue's item 3): concurrency 1 = today's single
        // stream, 16 = the upper bound; 5 MB is the smallest part the bridge accepts;
        // the cutoff default keeps files at or below 100 MB on the single PUT.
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

        /** Default page size for /files and /folders pagination (no public maximum documented). */
        const val LISTING_PAGE_SIZE: Int = 999

        /**
         * Page size of the cursor listing of one folder (`GET /folders/v2/content/{uuid}/files|folders`): the
         * server validates `limit` as 50..1000 there (archive#647), so 1000 is the largest the endpoint takes.
         */
        const val FOLDER_CONTENT_CURSOR_PAGE_SIZE: Int = 1000

        /**
         * Page size of the deprecated offset listing of one folder (`GET /folders/content/{uuid}/files|folders`):
         * the server validates `limit` as REQUIRED 1..50 there (archive#647); 999 answers 400.
         */
        const val FOLDER_CONTENT_OFFSET_PAGE_SIZE: Int = 50

        /** Page size of `GET /sharings/folders` and `/sharings/files` (`page` is 0-based; 50 is the server's default). */
        const val SHARINGS_PAGE_SIZE: Int = 50

        const val RESUME_TTL_MS: Long = 7L * 24L * 60L * 60L * 1000L

        const val URL_TTL_MS: Long = 10L * 60L * 1000L

        /**
         * The tombstone GC (the inline pass at the top of each upload) skips sidecars younger
         * than this, counted from the sidecar file's mtime — the only age an unparseable
         * sidecar has. A sidecar being rewritten this moment can briefly fail to read or
         * parse, and the pass must not take that moment as proof of garbage; a malformed
         * sidecar older than the grace period is still discarded.
         */
        const val TOMBSTONE_GC_GRACE_MS: Long = 10L * 60L * 1000L

        /** Minimum gap between two tombstone sweeps (gkrost/unidrive-cli#1079); the first upload after start sweeps. */
        const val TOMBSTONE_GC_INTERVAL_MS: Long = 10L * 60L * 1000L

        /** Page size of the cursor listings `/files/sync` and `/folders/sync`; 1000 is the most they take. */
        const val SYNC_PAGE_SIZE: Int = 1000
    }
}

/** The protector of the mnemonic file (credentials.json): the platform one under the vault-key seal (#797). */
fun internxtCredentialProtector(): CredentialProtector = KeyedCredentialProtector(CredentialProtectors.internxtPlatform())
