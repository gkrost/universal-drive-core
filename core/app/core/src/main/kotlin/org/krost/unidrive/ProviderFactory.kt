package org.krost.unidrive

import java.nio.file.Path

/**
 * SPI for provider discovery via [java.util.ServiceLoader]; each provider module declares its implementation in
 * `META-INF/services/org.krost.unidrive.ProviderFactory`.
 */
@Suppress("TooManyFunctions") // one SPI: each provider-lifecycle hook (create, auth, preflight) is a separate optional default
interface ProviderFactory {
    /** E.g. "sftp", "onedrive". */
    val id: String

    val metadata: ProviderMetadata

    /**
     * Creates a [CloudProvider] from pre-resolved configuration.
     * @param properties the `config.toml` field names (`host`, `port`, `client_id`, ...), config-file-versus-env-var
     *   precedence already resolved.
     * @param tokenPath directory where this profile stores tokens/credentials.
     * @throws ConfigurationException if required properties are missing or invalid.
     */
    fun create(
        properties: Map<String, String?>,
        tokenPath: Path,
    ): CloudProvider

    /** Whether there is enough configuration to count as authenticated; [properties] as in [create]. */
    fun isAuthenticated(
        properties: Map<String, String?>,
        profileDir: Path,
    ): Boolean

    /** Offline credential check (token files, env vars, config completeness); no network calls. */
    fun checkCredentialHealth(
        properties: Map<String, String?>,
        profileDir: Path,
    ): CredentialHealth =
        if (isAuthenticated(properties, profileDir)) {
            CredentialHealth.Ok
        } else {
            CredentialHealth.Missing("Not configured or missing credentials")
        }

    /** Whether a file in [profileDir] is sealed under the vault's credential seal key, so the profile stays locked until `vault.unlock`. */
    fun needsCredentialSeal(profileDir: Path): Boolean = false

    /**
     * Rewrites this provider's credential files in [profileDir] (pending sign-in included) under the installed
     * `vault seal-credentials` policy.
     */
    fun migrateCredentialFiles(profileDir: Path): org.krost.unidrive.auth.CredentialMigrationResult =
        org.krost.unidrive.auth.CredentialMigrationResult()

    /** One line naming the connection target for `--verbose` (bucket, host:port, remote name), with secrets masked. */
    fun describeConnection(
        properties: Map<String, String?>,
        profileDir: Path,
    ): String = "$id provider"

    /** Prompts of the `profile add` wizard, issued in list order (a dependent prompt after the one it depends on). */
    fun credentialPrompts(): List<PromptSpec> = emptyList()

    /** Checks the non-secret values of `profile add` before the profile is written, creating nothing. Null when usable. */
    fun preflightAdd(properties: Map<String, String?>): AddRefusal? = null

    /** Env variable name to config key for credentials read from the environment. The CLI warns when both are set (env is then ignored). */
    fun envVarMappings(): Map<String, String> = emptyMap()

    /** Whether there is an interactive (typically OAuth) flow for CLI `auth` and MCP `auth_begin` / `auth_complete`. */
    fun supportsInteractiveAuth(): Boolean = false

    /** Only invoked when [supportsInteractiveAuth] is true. */
    suspend fun beginInteractiveAuth(profileDir: java.nio.file.Path): BeginAuthResult =
        throw UnsupportedOperationException("$id has no interactive auth flow")

    /** Resumes an interactive auth flow with the handle from [beginInteractiveAuth]. */
    suspend fun completeInteractiveAuth(
        profileDir: java.nio.file.Path,
        continuationHandle: String,
        // A one-time secret the completion needs (Dropbox's pasted authorization code); never a command-line argument.
        secret: String? = null,
    ): CompleteAuthResult =
        throw UnsupportedOperationException("$id has no interactive auth flow")

    /**
     * [beginInteractiveAuth] with the profile's non-secret [properties] (no passwords or secrets), for a flow that needs
     * one before any token exists (Dropbox's app key).
     */
    suspend fun beginInteractiveAuth(
        profileDir: java.nio.file.Path,
        properties: Map<String, String?>,
    ): BeginAuthResult = beginInteractiveAuth(profileDir)

    /** [completeInteractiveAuth] with the profile's non-secret config, as the begin above. */
    suspend fun completeInteractiveAuth(
        profileDir: java.nio.file.Path,
        continuationHandle: String,
        secret: String?,
        properties: Map<String, String?>,
    ): CompleteAuthResult = completeInteractiveAuth(profileDir, continuationHandle, secret)

    /** Abandons an in-flight flow, releasing its resources. */
    suspend fun cancelInteractiveAuth(continuationHandle: String) { /* no-op */ }
}

/** [token] is stable for front-ends to switch on; [message] is never a secret. */
data class AddRefusal(
    val token: String,
    val message: String,
)

/** Offline credential health diagnostic (no network calls). */
sealed class CredentialHealth {
    object Ok : CredentialHealth()

    data class Warning(
        val message: String,
    ) : CredentialHealth()

    data class Missing(
        val message: String,
        /** The check could not reach the credential store and may succeed later (a locked keyring). */
        val retryable: Boolean = false,
    ) : CredentialHealth()

    /**
     * [hours] is the whole hours left (0 = expired or under an hour left). [remainingMs], when known, is exact: positive =
     * valid, else expired. With it null, 0 hours means expired.
     */
    data class ExpiresIn(
        val hours: Long,
        val message: String,
        val remainingMs: Long? = null,
    ) : CredentialHealth()
}
