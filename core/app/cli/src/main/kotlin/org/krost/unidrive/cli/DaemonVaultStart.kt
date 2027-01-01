package org.krost.unidrive.cli

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.ProviderRegistry
import org.krost.unidrive.auth.CredentialSeal
import org.krost.unidrive.sync.ConfigSecrets
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.Vault
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path

private val vaultStartLog = LoggerFactory.getLogger("org.krost.unidrive.cli.DaemonVaultStart")

internal fun Main.vaultPassphraseResolution(): PassphraseResolution =
    resolvePassphrase(
        secret = PassphraseSecret.VAULT,
        configDir = baseConfigDir,
        helperConfig = rawGeneral().unlock_helper,
        prompt = "Vault passphrase: ",
        sources = effectivePassphraseSources(),
    )

// Runs once before credential health checks. Headless runs with vault.enc and no passphrase
// start locked (or exit 78 when require_vault is set) if the profile reads vaulted fields.
internal fun Main.resolveDaemonVaultStart(
    profile: ProfileInfo,
    general: org.krost.unidrive.sync.RawGeneral,
): DaemonVaultStart {
    val vault = Vault(baseConfigDir.resolve("vault.enc"))
    if (!vault.exists()) {
        return DaemonVaultStart.Ready(emptyMap<String, Map<String, String>>().also { vaultDataCache = it })
    }
    return when (val resolution = vaultPassphraseResolutionFor(general, vault.sealingMarked, profile)) {
        is PassphraseResolution.Secret ->
            DaemonVaultStart.Ready(readVaultForDaemon(vault, resolution.chars))
        is PassphraseResolution.Refused ->
            if (resolution.consoleWasPresent) {
                System.err.println("Error: could not read passphrase.")
                kotlin.system.exitProcess(1)
            } else if (general.require_vault == true) {
                System.err.println("Error: vault.enc exists but no passphrase is available (${resolution.detail}).")
                System.err.println("[general] require_vault is set: refusing to run locked (exit 78).")
                kotlin.system.exitProcess(MODE_REFUSAL_EXIT)
            } else if (!vault.sealingMarked && !profileNeedsVaultedFields(profile)) {
                DaemonVaultStart.Ready(emptyMap<String, Map<String, String>>().also { vaultDataCache = it })
            } else {
                daemonVaultLocked = true
                CredentialSeal.publish(key = null, keyRequired = vault.sealingMarked)
                DaemonVaultStart.Locked(resolution.detail)
            }
    }
}

private fun Main.vaultPassphraseResolutionFor(
    general: org.krost.unidrive.sync.RawGeneral,
    sealingMarked: Boolean,
    profile: ProfileInfo,
): PassphraseResolution =
    resolvePassphrase(
        secret = PassphraseSecret.VAULT,
        configDir = baseConfigDir,
        helperConfig = general.unlock_helper,
        prompt = "Vault passphrase: ",
        context = UnlockHelper.RequestContext(profile = profile.name, origin = UnlockHelper.ORIGIN_DAEMON_START),
        sources = if (sealingMarked) passphraseSourcesFactory().withoutConsole() else passphraseSourcesFactory(),
    )

private fun PassphraseSources.withoutConsole() =
    PassphraseSources(env = env, consolePresent = { false }, consoleRead = { null }, helper = helper, vaultSecret = vaultSecret, readCredential = readCredential)

private fun Main.readVaultForDaemon(
    vault: Vault,
    passphrase: CharArray,
): Map<String, Map<String, String>> =
    try {
        vault.readTruncatedAsFailed(passphrase).also {
            installCredentialSeal(it)
            vaultDataCache = it
        }
    } catch (_: javax.crypto.AEADBadTagException) {
        System.err.println("Error: Wrong vault passphrase.")
        kotlin.system.exitProcess(1)
    } catch (e: java.security.GeneralSecurityException) {
        System.err.println("Error: Vault decryption failed: ${e.message}")
        kotlin.system.exitProcess(1)
    }

// Converts only IllegalStateException from a truncated vault.enc read into GeneralSecurityException.
internal fun Vault.readTruncatedAsFailed(passphrase: CharArray): Map<String, Map<String, String>> =
    try {
        read(passphrase)
    } catch (e: IllegalStateException) {
        throw java.security.GeneralSecurityException(e.message, e)
    }

internal fun Main.daemonUnlockVault(passphrase: CharArray): VaultUnlockOutcome {
    val vault = Vault(baseConfigDir.resolve("vault.enc"))
    return try {
        VaultUnlockOutcome.Ok(vault.readTruncatedAsFailed(passphrase).also { data ->
            installCredentialSeal(data)
            vaultDataCache = data
            daemonVaultLocked = false
            ConfigSecretMigration.migrateAtStart(baseConfigDir.resolve("config.toml"))
        })
    } catch (_: javax.crypto.AEADBadTagException) {
        VaultUnlockOutcome.BadPassphrase
    } catch (e: java.security.GeneralSecurityException) {
        VaultUnlockOutcome.Failed(e.message ?: "vault read failed")
    }
}

// Clear the key and locked policy in one publish so concurrent writers never observe a no-key, unlocked state.
internal fun Main.dropVaultData() {
    vaultDataCache = null
    CredentialSeal.publish(key = null, keyRequired = Vault(baseConfigDir.resolve("vault.enc")).sealingMarked)
    daemonVaultLocked = true
}

internal fun Main.daemonVault(
    start: DaemonVaultStart,
    internxtProfile: String? = null,
): DaemonVault? {
    if (!Files.exists(baseConfigDir.resolve("vault.enc"))) return null
    val gate =
        when (start) {
            is DaemonVaultStart.Ready -> VaultGate.unlocked()
            is DaemonVaultStart.Locked -> VaultGate.lockedStart(start.reason)
        }
    return DaemonVault(
        gate,
        unlockAttempt = ::daemonUnlockVault,
        dropData = ::dropVaultData,
        passphraseMatches = ::vaultPassphraseMatches,
        internxtProfile = internxtProfile,
        rewrite = ::rewriteDaemonVault,
    )
}

internal fun Main.rewriteDaemonVault(
    passphrase: CharArray,
    change: (Map<String, Map<String, String>>) -> Map<String, Map<String, String>>,
): VaultUnlockOutcome {
    val vault = Vault(baseConfigDir.resolve("vault.enc"))
    return try {
        ConfigFileTransaction.withLock(baseConfigDir.resolve("config.toml")) {
            val data = change(vault.readTruncatedAsFailed(passphrase))
            // Keep the new vault even if its stale sealing marker could not be removed; report via staleMarker.
            val stale = vault.writeReporting(passphrase, data).markerStale
            if (stale) {
                vaultStartLog.warn("Vault rewritten, but the stale sealing marker beside it could not be removed; the next vault read repairs it")
            }
            vaultDataCache = data
            VaultUnlockOutcome.Ok(data, staleMarker = stale)
        }
    } catch (_: javax.crypto.AEADBadTagException) {
        VaultUnlockOutcome.BadPassphrase
    } catch (e: java.security.GeneralSecurityException) {
        VaultUnlockOutcome.Failed(e.javaClass.simpleName)
    } catch (e: java.io.IOException) {
        VaultUnlockOutcome.Failed(e.javaClass.simpleName)
    }
}

internal fun Main.vaultPassphraseMatches(passphrase: CharArray): Boolean =
    try {
        Vault(baseConfigDir.resolve("vault.enc")).readTruncatedAsFailed(passphrase)
        true
    } catch (_: java.security.GeneralSecurityException) {
        false
    }

// Uses Vault.SENSITIVE_FIELDS (not prompt masking) so unmasked required fields like S3 access_key_id still count.
internal fun Main.profileNeedsVaultedFields(profile: ProfileInfo): Boolean {
    if (profileNeedsVaultedXtraPassphrase(profile)) return true
    val factory = ProviderRegistry.get(profile.type) ?: return false
    if (factory.needsCredentialSeal(baseConfigDir.resolve(profile.name))) return true
    if (profile.rawProvider.hasSealedSecretField()) return true
    val vaultFields = factory.credentialPrompts().filter { it.required && it.key in Vault.SENSITIVE_FIELDS }
    if (vaultFields.isEmpty()) return false
    val rp =
        runCatching {
            ConfigSecrets.decode(profile.rawProvider, profile.name, baseConfigDir.resolve("config.toml"))
        }.getOrNull()
    return vaultFields.any { prompt ->
        val inConfig = rawProviderSecret(rp, prompt.key)?.takeIf { it.isNotBlank() } != null
        val inEnv = factory.envVarMappings().any { (envVar, field) ->
            field == prompt.key && !LifecycleHooks.env(envVar).isNullOrBlank()
        }
        !inConfig && !inEnv
    }
}

internal fun Main.rawGeneral(): org.krost.unidrive.sync.RawGeneral {
    val configFile = baseConfigDir.resolve("config.toml")
    if (!Files.exists(configFile)) return org.krost.unidrive.sync.RawGeneral()
    return runCatching {
        SyncConfig.parseRaw(Files.readString(configFile), configFile.toString()).general
    }.getOrDefault(org.krost.unidrive.sync.RawGeneral())
}

// Vault contents are unreadable while locked, so Vault.carriesXtra is a sidecar marker kept by vault reads/writes.
private fun Main.profileNeedsVaultedXtraPassphrase(profile: ProfileInfo): Boolean {
    if (profile.rawProvider?.xtra_encryption != true) return false
    if (!Vault(baseConfigDir.resolve("vault.enc")).carriesXtra) return false
    if (!LifecycleHooks.env(org.krost.unidrive.io.XTRA_PASSPHRASE_ENV).isNullOrBlank()) return false
    val credentials = LifecycleHooks.env("CREDENTIALS_DIRECTORY")
    return credentials.isNullOrBlank() || !Files.isRegularFile(Path.of(credentials).resolve(FrozenNames.SYSTEMD_CREDENTIAL_XTRA_PASS))
}

internal fun org.krost.unidrive.sync.RawProvider?.hasSealedSecretField(): Boolean =
    this != null &&
        listOf(access_key_id, secret_access_key, password, client_id, client_secret)
            .any { it?.startsWith(org.krost.unidrive.auth.KeyedCredentialProtector.PREFIX) == true }
