package org.krost.unidrive.cli

import org.krost.unidrive.CloudProvider
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.sync.Vault
import org.krost.unidrive.xtra.AgeV1Strategy
import org.krost.unidrive.xtra.AesGcmStrategy
import org.krost.unidrive.xtra.TinkStreamingStrategy
import org.krost.unidrive.xtra.XtraAgeKeyStore
import org.krost.unidrive.xtra.XtraEncryptedProvider
import org.krost.unidrive.xtra.XtraHybridKeyStore
import org.krost.unidrive.xtra.XtraPlaintextListings
import org.krost.unidrive.xtra.XtraKeyManager
import org.krost.unidrive.xtra.XtraSymmetricKeyStore
import org.krost.unidrive.xtra.XtraTinkKeyStore
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path

/** Wraps [provider] with X-tra encryption when enabled for the profile. */
internal fun Main.wrapWithXtra(
    rp: RawProvider?,
    provider: CloudProvider,
    tokenPath: Path,
): CloudProvider {
    if (rp == null || rp.xtra_encryption != true) {
        refuseIfXtraEncryptionDropped(tokenPath.fileName.toString(), rp, tokenPath)
        return provider
    }
    refuseIfXtraNamesBlocked(tokenPath.fileName.toString(), rp, tokenPath)
    val name = ProfileSettings.effectiveXtraAlgorithm(rp)
    val algorithm = XtraAlgorithm.named(name) ?: run {
        val known = XtraAlgorithm.entries.joinToString(", ") { it.configName }
        val line = "unknown xtra_algorithm \"$name\" (known: $known)."
        refuse("configuration_error", line, listOf("Error: $line"))
    }
    val keyPath = tokenPath.parent.resolve(algorithm.keyFileName)
    if (!Files.exists(keyPath)) {
        val line = "a profile sets xtra_encryption with xtra_algorithm = \"$name\" but $keyPath does not exist."
        refuse(
            "xtra_key_missing",
            "$line Create it first: ${algorithm.initCommand}",
            listOf("Error: $line", "Create it first: ${algorithm.initCommand}"),
        )
    }
    try {
        XtraEncryptionMarker.set(tokenPath)
    } catch (e: IOException) {
        val line = "the X-tra marker ${tokenPath.resolve(XtraEncryptionMarker.FILE_NAME)} could not be written (${e.javaClass.simpleName}); " +
            "refusing to start, so a later config.toml without xtra_encryption is still caught."
        refuse("xtra_marker_write_failed", line, listOf("Error: $line"))
    }
    val strategy =
        when (algorithm) {
            XtraAlgorithm.AES_GCM_SYM -> AesGcmStrategy.symmetric(lazy { XtraSymmetricKeyStore(keyPath).also { store -> withXtraPassphrase(use = store::load) } })
            XtraAlgorithm.AES_GCM -> AesGcmStrategy(lazy { XtraKeyManager(keyPath).also { keys -> withXtraPassphrase(use = keys::load) } })
            XtraAlgorithm.AGE_V1 -> AgeV1Strategy(lazy { XtraAgeKeyStore(keyPath) }, this::xtraPassphrase)
            XtraAlgorithm.TINK_AES_GCM -> TinkStreamingStrategy(lazy { XtraTinkKeyStore(keyPath) }, this::xtraPassphrase)
            XtraAlgorithm.AES_GCM_PQ -> AesGcmStrategy.hybridPq(lazy { XtraHybridKeyStore(keyPath).also { store -> withXtraPassphrase(use = store::load) } })
        }
    return XtraEncryptedProvider(XtraPlaintextListings(provider, strategy), strategy)
}

internal const val XTRA_PASSPHRASE_PROFILE_REASON = "xtra_encryption is on"
internal const val XTRA_PASSPHRASE_IMPORT_REASON = "importing an X-tra key needs its passphrase to check it"
internal const val XTRA_PASSPHRASE_INIT_REASON = "generating an X-tra key needs a passphrase to seal it"
internal const val XTRA_PASSPHRASE_INIT_AGE_REASON = "generating an age identity needs a passphrase to seal it"
internal const val XTRA_PASSPHRASE_EXPORT_AGE_REASON =
    "exporting an age identity needs the installation's passphrase to decrypt it"
internal const val XTRA_PASSPHRASE_IMPORT_AGE_REASON =
    "importing an age identity needs the installation's passphrase to seal it"
internal const val XTRA_PASSPHRASE_INIT_TINK_REASON = "generating a tink keyset needs a passphrase to seal it"
internal const val XTRA_PASSPHRASE_INIT_PQ_REASON = "generating an X-tra hybrid PQ key pair needs a passphrase to seal it"

internal fun Main.xtraPassphrase(reason: String = XTRA_PASSPHRASE_PROFILE_REASON): CharArray =
    xtraPassphrase(effectivePassphraseSources(), reason)

internal fun Main.xtraPassphrase(sources: PassphraseSources, reason: String = XTRA_PASSPHRASE_PROFILE_REASON): CharArray =
    when (val resolution = resolvePassphrase(
        secret = PassphraseSecret.XTRA,
        configDir = baseConfigDir,
        helperConfig = rawGeneral().unlock_helper,
        prompt = "X-tra passphrase: ",
        sources = PassphraseSources(
            env = sources.env,
            helper = sources.helper,
            consolePresent = sources.consolePresent,
            consoleRead = sources.consoleRead,
            vaultSecret = {
                loadVaultForXtra(sources)
                vaultXtraPassphrase()
            },
        ),
    )) {
        is PassphraseResolution.Secret -> resolution.chars
        is PassphraseResolution.Refused ->
            if (isNonInteractive) {
                throw LifecycleError(
                    "xtra_passphrase_required",
                    "$reason but no passphrase is available: ${resolution.detail}; set UNIDRIVE_XTRA_PASS, " +
                        "a systemd credential named ${FrozenNames.SYSTEMD_CREDENTIAL_XTRA_PASS}, `unidrive vault xtra-set`, or [general] unlock_helper",
                )
            } else if (resolution.consoleWasPresent) {
                System.err.println("Error: could not read passphrase.")
                error("no X-tra passphrase available")
            } else if (daemonVaultLocked) {
                error("no X-tra passphrase available: ${resolution.detail}")
            } else {
                System.err.println("Error: $reason but no passphrase is available: ${resolution.detail}.")
                System.err.println(
                    "Configure UNIDRIVE_XTRA_PASS, a systemd credential named ${FrozenNames.SYSTEMD_CREDENTIAL_XTRA_PASS}, " +
                        "`unidrive vault xtra-set`, or [general] unlock_helper (docs/dev/specs/unlock-helper-protocol.md).",
                )
                error("no X-tra passphrase available")
            }
    }

/** Resolves the X-tra passphrase for a single [use] and zeroes it on exit. */
internal inline fun <T> Main.withXtraPassphrase(reason: String = XTRA_PASSPHRASE_PROFILE_REASON, use: (CharArray) -> T): T {
    val passphrase = xtraPassphrase(reason)
    try {
        return use(passphrase)
    } finally {
        passphrase.fill('\u0000')
    }
}

internal const val XTRA_VAULT_ENTRY = Vault.XTRA_ENTRY
internal const val XTRA_VAULT_FIELD = "passphrase"

internal fun Main.vaultXtraPassphrase(): CharArray? =
    vaultDataCache?.get(XTRA_VAULT_ENTRY)?.get(XTRA_VAULT_FIELD)?.takeIf { it.isNotEmpty() }?.toCharArray()

private fun Main.loadVaultForXtra(sources: PassphraseSources) {
    if (vaultDataCache != null || daemonVaultLocked) return
    val vault = Vault(baseConfigDir.resolve("vault.enc"))
    if (!vault.exists()) return
    val passphrase = vaultPassphraseNoPrompt(sources) ?: return
    runCatching { vault.read(passphrase) }.onSuccess { vaultDataCache = it }
    passphrase.fill('\u0000')
}

private fun Main.vaultPassphraseNoPrompt(sources: PassphraseSources): CharArray? =
    (
        resolvePassphrase(
            secret = PassphraseSecret.VAULT,
            configDir = baseConfigDir,
            helperConfig = rawGeneral().unlock_helper,
            prompt = "Vault passphrase: ",
            sources = PassphraseSources(env = sources.env, helper = sources.helper, consolePresent = { false }),
        ) as? PassphraseResolution.Secret
    )?.chars

/** Returns the exit status after bringing the optional vaulted copy in step with the re-wrapped key. */
@Suppress("TooGenericExceptionCaught") // any failure after the key was re-wrapped needs the same recovery command
internal fun Main.updateVaultXtraAfterChange(
    newPassphrase: CharArray,
    sources: PassphraseSources = PassphraseSources(),
    vault: Vault = Vault(baseConfigDir.resolve("vault.enc")),
): Int {
    try {
        if (!vault.exists()) return 0
        val passphrase = vaultPassphraseNoPrompt(sources)
            ?: return vaultXtraUpdateFailed("the vault passphrase is unavailable without a prompt")
        try {
            ConfigFileTransaction.withLock(baseConfigDir.resolve("config.toml")) {
                if (!vault.exists()) return@withLock
                val data = vault.read(passphrase)
                if (XTRA_VAULT_ENTRY in data) {
                    val outcome = vault.writeReporting(passphrase, setVaultXtraPassphrase(data, String(newPassphrase)))
                    println("Updated the vault's X-tra passphrase.")
                    warnIfMarkerStale(outcome.markerStale)
                }
            }
        } finally {
            passphrase.fill('\u0000')
        }
        return 0
    } catch (e: Exception) {
        return vaultXtraUpdateFailed(e.javaClass.simpleName)
    }
}

private fun vaultXtraUpdateFailed(reason: String): Int {
    System.err.println(
        "Error: the X-tra key file already changed, but its vaulted passphrase could not be updated ($reason). " +
            "Update it with: unidrive vault xtra-set",
    )
    return 1
}
