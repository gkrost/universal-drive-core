package org.krost.unidrive

import java.nio.file.Path

/** ServiceLoader SPI for provider modules (`META-INF/services/org.krost.unidrive.ProviderFactory`). */
@Suppress("TooManyFunctions")
interface ProviderFactory {
    val id: String

    val metadata: ProviderMetadata

    /** Creates a [CloudProvider] from pre-resolved `config.toml` properties and [tokenPath]. Throws [ConfigurationException] if invalid. */
    fun create(
        properties: Map<String, String?>,
        tokenPath: Path,
    ): CloudProvider

    fun isAuthenticated(
        properties: Map<String, String?>,
        profileDir: Path,
    ): Boolean

    /** Offline credential check; no network calls. */
    fun checkCredentialHealth(
        properties: Map<String, String?>,
        profileDir: Path,
    ): CredentialHealth =
        if (isAuthenticated(properties, profileDir)) {
            CredentialHealth.Ok
        } else {
            CredentialHealth.Missing("Not configured or missing credentials")
        }

    fun needsCredentialSeal(profileDir: Path): Boolean = false

    fun migrateCredentialFiles(profileDir: Path): org.krost.unidrive.auth.CredentialMigrationResult =
        org.krost.unidrive.auth.CredentialMigrationResult()

    /** One-line connection summary for `--verbose`, with secrets masked. */
    fun describeConnection(
        properties: Map<String, String?>,
        profileDir: Path,
    ): String = "$id provider"

    /** Prompts for `profile add`, in display/dependency order. */
    fun credentialPrompts(): List<PromptSpec> = emptyList()

    /** Validates non-secret `profile add` values without side effects; null means usable. */
    fun preflightAdd(properties: Map<String, String?>): AddRefusal? = null

    /** Maps env variable names to config keys for credential overrides. */
    fun envVarMappings(): Map<String, String> = emptyMap()

    fun supportsInteractiveAuth(): Boolean = false

    suspend fun beginInteractiveAuth(profileDir: java.nio.file.Path): BeginAuthResult =
        throw UnsupportedOperationException("$id has no interactive auth flow")

    suspend fun completeInteractiveAuth(
        profileDir: java.nio.file.Path,
        continuationHandle: String,
        // One-time completion secret (e.g. pasted auth code); never passed on the command line.
        secret: String? = null,
    ): CompleteAuthResult =
        throw UnsupportedOperationException("$id has no interactive auth flow")

    suspend fun beginInteractiveAuth(
        profileDir: java.nio.file.Path,
        properties: Map<String, String?>,
    ): BeginAuthResult = beginInteractiveAuth(profileDir)

    suspend fun completeInteractiveAuth(
        profileDir: java.nio.file.Path,
        continuationHandle: String,
        secret: String?,
        properties: Map<String, String?>,
    ): CompleteAuthResult = completeInteractiveAuth(profileDir, continuationHandle, secret)

    suspend fun cancelInteractiveAuth(continuationHandle: String) {  }
}

/** [token] is stable for front-ends; [message] is never a secret. */
data class AddRefusal(
    val token: String,
    val message: String,
)

sealed class CredentialHealth {
    object Ok : CredentialHealth()

    data class Warning(
        val message: String,
    ) : CredentialHealth()

    data class Missing(
        val message: String,
        val retryable: Boolean = false,
    ) : CredentialHealth()

    /** When [remainingMs] is null, `hours == 0` means expired. */
    data class ExpiresIn(
        val hours: Long,
        val message: String,
        val remainingMs: Long? = null,
    ) : CredentialHealth()
}
