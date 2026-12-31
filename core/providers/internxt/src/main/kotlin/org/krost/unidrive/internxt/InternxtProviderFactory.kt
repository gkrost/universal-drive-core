package org.krost.unidrive.internxt

import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialHealth
import org.krost.unidrive.ProviderFactory
import org.krost.unidrive.ProviderMetadata
import org.krost.unidrive.auth.CredentialLockedException
import org.krost.unidrive.auth.CredentialProtector
import org.krost.unidrive.auth.KeyedCredentialProtector
import org.krost.unidrive.auth.CredentialBackendUnavailableException
import org.krost.unidrive.auth.CredentialProtectionException
import org.krost.unidrive.auth.CredentialStore
import org.krost.unidrive.auth.JwtExtractor
import org.krost.unidrive.internxt.model.InternxtCredentials
import java.nio.file.Files
import java.nio.file.Path

class InternxtProviderFactory(
    private val credentialProtector: CredentialProtector? = internxtCredentialProtector(),
) : ProviderFactory {
    override val id = "internxt"

    override val metadata =
        ProviderMetadata(
            id = "internxt",
            displayName = "Internxt Drive",
            description = "Privacy-first cloud storage with client-side AES-256 encryption",
            authType = "Email + password",
            encryption = "Client-side AES-256 (file content CTR with SHA-256 integrity check; names in plain text)",
            jurisdiction = "EU (Spain)",
            gdprCompliant = true,
            cloudActExposure = false,
            signupUrl = "https://internxt.com",
            tier = "EU-hosted",
            userRating = 4.3,
            benchmarkGrade = "C",
                        // Printed by the wizard for a NEW profile; a sign-up through it credits the project.
            affiliateUrl = "https://internxt.cello.so/wboSPv4MM19",
                        // 4 uploads at once, as drive-desktop (drive-web 6, internxt/cli 10); the IV hazards are per file and guarded.
                        // Measured: identical content at 2, 4 and 8, no 429 or finishUpload 409, resume after kill -9 held, 1.6x the
                        // throughput at 4 over 2.
            maxConcurrentTransfers = 4,
                        // A download is three serial round trips and has no IV hazard. None holds a permit of the service's budgets
                        // (pacing only), and 4 at once ran without a throttle; the reference client does about 10 small files a
                        // second. So 8 small ones at once.
            maxConcurrentSmallDownloads = 8,
                        // The reference client's Bridge width (bridgeBudget's maxConcurrency). A throttle narrows every download to
                        // maxConcurrentTransfers for 60 s.
            maxConcurrentLargeDownloads = 4,
        )

    override fun create(
        properties: Map<String, String?>,
        tokenPath: Path,
    ): CloudProvider {
                // Opt-in per profile: `[providers.<name>] keep_overwritten = true`.
        val keepOverwritten = properties["keep_overwritten"]?.toBooleanStrictOrNull() ?: false
                // Multipart policy keys: a malformed or out-of-range value is refused, not silently defaulted.
        fun intKey(
            key: String,
            default: Int,
            check: (Int) -> String?,
        ): Int =
            properties[key]?.let { raw ->
                val parsed =
                    raw.trim().toIntOrNull()
                        ?: throw IllegalArgumentException("Profile key '$key = $raw' is not an integer")
                check(parsed)?.let { message -> throw IllegalArgumentException(message) }
                parsed
            } ?: default
        val config =
            InternxtConfig(
                tokenPath = tokenPath,
                keepOverwritten = keepOverwritten,
                allowUnverifiedShardHash = properties["allow_unverified_shard_hash"]?.toBooleanStrictOrNull() ?: false,
                strictNames = properties["internxt_strict_names"]?.toBooleanStrictOrNull() ?: false,
                uploadConcurrency =
                    intKey("upload_concurrency", InternxtConfig.DEFAULT_UPLOAD_CONCURRENCY) {
                        if (it !in 1..InternxtConfig.MAX_UPLOAD_CONCURRENCY) {
                            "Profile key 'upload_concurrency = $it' is out of range; expected 1..${InternxtConfig.MAX_UPLOAD_CONCURRENCY}"
                        } else {
                            null
                        }
                    },
                uploadChunkMb =
                    intKey("upload_chunk_mb", InternxtConfig.DEFAULT_UPLOAD_CHUNK_MB) {
                        if (it < InternxtConfig.MIN_UPLOAD_CHUNK_MB) {
                            "Profile key 'upload_chunk_mb = $it' is below the bridge minimum of ${InternxtConfig.MIN_UPLOAD_CHUNK_MB} MB"
                        } else {
                            null
                        }
                    },
                uploadCutoffMb =
                    intKey("upload_cutoff_mb", InternxtConfig.DEFAULT_UPLOAD_CUTOFF_MB) {
                        if (it < InternxtConfig.MIN_UPLOAD_CUTOFF_MB) {
                            "Profile key 'upload_cutoff_mb = $it' is below the multipart minimum of ${InternxtConfig.MIN_UPLOAD_CUTOFF_MB} MB"
                        } else {
                            null
                        }
                    },
                credentialProtector = credentialProtector,
            )
        return InternxtProvider(config)
    }

    override fun isAuthenticated(
        properties: Map<String, String?>,
        profileDir: Path,
    ): Boolean = Files.exists(profileDir.resolve("credentials.json"))

    override fun describeConnection(
        properties: Map<String, String?>,
        profileDir: Path,
    ): String {
        if (!Files.exists(profileDir.resolve("credentials.json"))) return "internxt (no credentials)"
        return try {
            val credentials = credentialStore(profileDir).load() ?: return "internxt (credentials unreadable)"
            "internxt (${credentials.email})"
        } catch (e: CredentialProtectionException) {
            "internxt (credentials unavailable: ${e.message})"
        } catch (_: Exception) {
            "internxt (credentials unreadable)"
        }
    }

        // The mnemonic file is sealed under the vault key, so the profile starts locked.
    override fun needsCredentialSeal(profileDir: Path): Boolean =
        KeyedCredentialProtector.isSealed(profileDir.resolve("credentials.json"))

    override fun migrateCredentialFiles(profileDir: Path) =
        org.krost.unidrive.auth.CredentialFileMigration.migrate(profileDir, listOf("credentials.json"), credentialProtector)

    override fun checkCredentialHealth(
        properties: Map<String, String?>,
        profileDir: Path,
    ): CredentialHealth {
        val credFile = profileDir.resolve("credentials.json")
        if (!Files.exists(credFile)) {
            return CredentialHealth.Missing("No credentials file")
        }

        return try {
            val creds = credentialStore(profileDir).load() ?: return CredentialHealth.Missing("Invalid credentials")
            val exp = JwtExtractor.extractExp(creds.jwt)
            if (exp != null && System.currentTimeMillis() / 1000 > exp) {
                return CredentialHealth.ExpiresIn(0, "JWT expired")
            }
            CredentialHealth.Ok
        } catch (e: CredentialLockedException) {
            CredentialHealth.Warning(e.message ?: "the credential is sealed; unlock the vault")
        } catch (e: CredentialBackendUnavailableException) {
            CredentialHealth.Missing(e.message ?: "Linux Secret Service unavailable", retryable = true)
        } catch (e: CredentialProtectionException) {
            CredentialHealth.Missing(e.message ?: "Linux Secret Service unavailable")
        } catch (e: Exception) {
            CredentialHealth.Missing("Invalid credentials: ${e.message}")
        }
    }

    private fun credentialStore(profileDir: Path): CredentialStore<InternxtCredentials> =
        CredentialStore(
            profileDir,
            "credentials.json",
            InternxtCredentials.serializer(),
            protector = credentialProtector,
        )
}
