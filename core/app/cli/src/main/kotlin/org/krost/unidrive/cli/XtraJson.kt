package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.xtra.XtraHybridKeyStore
import org.krost.unidrive.xtra.XtraKeyManager
import org.krost.unidrive.xtra.XtraSymmetricKeyStore
import org.krost.unidrive.xtra.createOwnerOnlyExclusively
import java.nio.file.Files
import java.nio.file.Paths

/*
 * gkrost/unidrive-cli#1283: `xtra init --passphrase-stdin --json` and `xtra export-key --json`, the route of a front-end
 * that has no console (the Windows client sends a secret on standard input only). One JSON object on stdout, exit 0 or the
 * refusal's code. Refusal tokens: invalid_request (a flag missing, an algorithm that is not aes-gcm-sym, aes-gcm or aes-gcm-pq),
 * key_exists, profile_unknown, empty_passphrase (exit 78), weak_passphrase, key_missing, exists_at_destination,
 * inside_sync_root, presence_refused (`reason` names the presence_* token behind it). The passphrase is read from the first
 * line of standard input and never appears in the arguments, the output or the logs.
 */

private fun jsonAlgorithm(
    option: String?,
    fallback: XtraAlgorithm,
): XtraAlgorithm {
    if (option == null) return fallback
    val named = XtraAlgorithm.named(option.trim().lowercase())
    return when (named) {
        XtraAlgorithm.AES_GCM_SYM, XtraAlgorithm.AES_GCM, XtraAlgorithm.AES_GCM_PQ -> named
        XtraAlgorithm.AGE_V1, XtraAlgorithm.TINK_AES_GCM, null ->
            throw LifecycleError("invalid_request", "--algorithm takes aes-gcm-sym, aes-gcm or aes-gcm-pq")
    }
}

internal fun xtraInitJson(
    main: Main,
    algorithmOption: String?,
    passphraseStdin: Boolean,
): Int =
    reply(true) {
        if (!passphraseStdin) throw LifecycleError("invalid_request", "--json needs --passphrase-stdin; it never prompts")
        val algorithm = jsonAlgorithm(algorithmOption, XtraAlgorithm.NEW_KEY_DEFAULT)
        val configDir = main.configBaseDir()
        val keyPath = configDir.resolve(algorithm.keyFileName)
        val exists = LifecycleError("key_exists", "a key already exists as ${algorithm.keyFileName}; '${algorithm.changePassphraseCommand}' updates it")
        if (Files.exists(keyPath)) throw exists
        val profile =
            try {
                resolveInitProfile(configDir, main.provider)
            } catch (e: IllegalArgumentException) {
                throw LifecycleError("profile_unknown", "${e.message} Nothing was created.", e)
            }
        val passphrase = readPassphraseStdin("--passphrase-stdin", json = true)
        try {
            if (passphrase.size < XtraKeyManager.MIN_PASSPHRASE_LENGTH) {
                throw LifecycleError(
                    "weak_passphrase",
                    "the passphrase must be at least ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} characters",
                    details = buildJsonObject { put("min_length", XtraKeyManager.MIN_PASSPHRASE_LENGTH) },
                )
            }
            try {
                when (algorithm) {
                    XtraAlgorithm.AES_GCM_SYM -> XtraSymmetricKeyStore(keyPath).generate(passphrase)
                    XtraAlgorithm.AES_GCM_PQ -> XtraHybridKeyStore(keyPath).generate(passphrase)
                    XtraAlgorithm.AES_GCM -> XtraKeyManager(keyPath).generate(passphrase)
                    XtraAlgorithm.AGE_V1, XtraAlgorithm.TINK_AES_GCM ->
                        throw LifecycleError("invalid_request", "--algorithm takes aes-gcm-sym, aes-gcm or aes-gcm-pq")
                }
            } catch (_: IllegalStateException) {
                // Another initialization created the key file first (create-new install): its key stands.
                throw exists
            }
        } finally {
            passphrase.fill('\u0000')
        }
        val note =
            try {
                pinProfileAlgorithm(configDir, profile, algorithm)
            } catch (e: java.io.IOException) {
                throw LifecycleError(
                    "internal_error",
                    "the key was created as ${algorithm.keyFileName}, but the profile's algorithm could not be saved",
                    e,
                )
            }
        buildJsonObject {
            put("ok", true)
            put("key_file", algorithm.keyFileName)
            put("algorithm", algorithm.configName)
            put("profile", profile?.let { JsonPrimitive(it) } ?: JsonNull)
            note?.let { put("note", it) }
        }
    }

internal fun xtraExportJson(
    main: Main,
    output: String,
    algorithmOption: String?,
): Int =
    reply(true) {
        val configDir = main.configBaseDir()
        val algorithm = jsonAlgorithm(algorithmOption, XtraAlgorithm.keyVerbDefault(configDir))
        val keyPath = configDir.resolve(algorithm.keyFileName)
        if (!Files.exists(keyPath)) throw LifecycleError("key_missing", "no key found as ${algorithm.keyFileName}; run '${algorithm.initCommand}' first")
        val directory = Paths.get(output)
        val dest = directory.resolve(algorithm.keyFileName)
        val atDestination = LifecycleError("exists_at_destination", "a file already exists at $dest; an export never overwrites one")
        if (Files.exists(dest)) throw atDestination
        try {
            requireExportGuards(main, "xtra.export_key", directory, algorithm.configName)
        } catch (e: LifecycleError) {
            if (!e.token.startsWith("presence_")) throw e
            throw LifecycleError("presence_refused", e.message ?: e.token, e, buildJsonObject { put("reason", e.token) })
        }
        try {
            createOwnerOnlyExclusively(dest, Files.readAllBytes(keyPath))
        } catch (_: java.nio.file.FileAlreadyExistsException) {
            throw atDestination
        }
        buildJsonObject {
            put("ok", true)
            put("exported", dest.toString())
            put("key_file", algorithm.keyFileName)
            put("algorithm", algorithm.configName)
        }
    }
