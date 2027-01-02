package org.krost.unidrive.sync

import org.krost.unidrive.auth.CredentialBackendUnavailableException
import org.krost.unidrive.auth.CredentialData
import org.krost.unidrive.auth.CredentialProtectionException
import org.krost.unidrive.auth.CredentialProtector
import org.krost.unidrive.auth.CredentialLockedException
import org.krost.unidrive.auth.CredentialProtectors
import java.nio.file.Path

/**
 * At-rest protection for sensitive provider fields in config.toml ([SENSITIVE_FIELDS]).
 * Bound to the canonical config.toml path ([identity]). Undecodable references throw
 * [CredentialProtectionException] naming profile and field — never treated as missing.
 */
object ConfigSecrets {
    val SENSITIVE_FIELDS: Set<String> = Vault.SENSITIVE_FIELDS

    // Canonical path of configPath (real path when present, else real parent + name, else normalized literal).
    internal fun identity(configPath: Path): String =
        runCatching { configPath.toRealPath().toString() }
            .recoverCatching {
                val absolute = configPath.toAbsolutePath().normalize()
                val dir = absolute.parent ?: absolute
                runCatching { dir.toRealPath() }.getOrElse { dir }.resolve(configPath.fileName).toString()
            }
            .getOrElse { configPath.toAbsolutePath().normalize().toString() }

    /**
     * Decodes protected sensitive fields on [rp]; legacy plaintext passes through unchanged.
     * Throws [CredentialProtectionException] on undecodable references (never falls back to other sources).
     */
    fun decode(
        rp: RawProvider?,
        profileName: String,
        configPath: Path,
        protector: CredentialProtector? = ConfigSecretSeal.defaultProtector(),
    ): RawProvider? {
        if (rp == null) return rp
        val id = identity(configPath)

        fun foreign(field: String): Nothing =
            throw CredentialProtectionException(
                "the $field of profile '$profileName' in config.toml was protected on another computer and " +
                    "cannot be decrypted here; it is not treated as plaintext or as a missing credential — " +
                    "re-enter it on this computer",
            )

        fun one(value: String?, field: String): String? {
            if (value.isNullOrEmpty()) return value
            val knownReference = CredentialProtectors.REFERENCE_PREFIXES.any { value.startsWith(it) }
            if (protector == null) return if (knownReference) foreign(field) else value
            val data =
                try {
                    protector.decode(id, value)
                } catch (_: ConfigSecretSeal.ForeignReference) {
                    foreign(field)
                } catch (_: CredentialLockedException) {
                    throw CredentialLockedException(
                        "the $field of profile '$profileName' in config.toml is sealed under the vault key; unlock the vault first (vault.unlock)",
                    )
                } catch (e: CredentialProtectionException) {
                    throw undecodable(e, field, profileName)
                }
            // Another platform's reference passed through verbatim (e.g. Linux with no Secret Service).
            if (knownReference && data.plaintext == value) foreign(field)
            return data.plaintext
        }

        return rp.copy(
            access_key_id = one(rp.access_key_id, "access_key_id"),
            secret_access_key = one(rp.secret_access_key, "secret_access_key"),
            password = one(rp.password, "password"),
            client_id = one(rp.client_id, "client_id"),
            client_secret = one(rp.client_secret, "client_secret"),
        )
    }

    /** Replaces plaintext sensitive fields in `[providers.<name>]` sections while preserving everything else byte-for-byte. */
    fun protectText(
        text: String,
        configPath: Path,
        protector: CredentialProtector?,
    ): String = protect(text, configPath, protector)?.text ?: text

    /**
     * First-start migration: protects plaintext sensitive fields in place, re-parses, and verifies every
     * rewritten field decodes back to its original value (throws [IllegalStateException] otherwise).
     * Returns null when there is nothing to migrate.
     */
    fun migrateText(
        text: String,
        configPath: Path,
        protector: CredentialProtector?,
    ): MigratedSecrets? {
        val backend = protector ?: return null
        val result = protect(text, configPath, backend) ?: return null
        val parsed = SyncConfig.parseRaw(result.text)
        for ((profileName, field, original) in result.rewritten) {
            val profile =
                requireNotNull(parsed.providers[profileName]) {
                    "migration would drop the section of profile '$profileName'; nothing was rewritten"
                }
            val now = fieldOf(profile, field)
            val back =
                try {
                    now?.let { backend.decode(identity(configPath), it) }
                } catch (_: CredentialProtectionException) {
                    null
                }
            require(back != null && back.protected && back.plaintext == original) {
                "migration would not round-trip $field of profile '$profileName'; nothing was rewritten"
            }
        }
        return MigratedSecrets(result.rewritten.size, result.text)
    }

    data class MigratedSecrets(
        val count: Int,
        val text: String,
    )

    private data class Protected(
        val text: String,
        val rewritten: List<Triple<String, String, String>>,
    )

    private val headerPattern = Regex("""^\s*\[([^\]]+)]\s*(?:#.*)?$""")

    private val sensitiveSetter =
        SENSITIVE_FIELDS.joinToString("|") { field -> """"${Regex.escape(field)}"|'${Regex.escape(field)}'|${Regex.escape(field)}""" }
            .let { Regex("""^\s*((?:$it))\s*=\s*(.*)$""") }

    private val basicStringValue = Regex("""^"((?:[^"\\]|\\.)*)"\s*(?:#.*)?$""")

    private val literalStringValue = Regex("""^'([^']*)'\s*(?:#.*)?$""")

    private fun protect(
        text: String,
        configPath: Path,
        protector: CredentialProtector?,
    ): Protected? {
        if (protector == null) return null
        val id = identity(configPath)
        // Parsed config is the source of truth for what counts as a secret; unparseable text falls back to line shapes.
        val parsedFields = runCatching { parsedSensitiveFields(SyncConfig.parseRaw(text)) }.getOrNull()
        var section: String? = null
        val rewritten = mutableListOf<Triple<String, String, String>>()
        val out = text.split("\n").map { line ->
            headerPattern.matchEntire(line)?.groupValues?.get(1)?.trim()?.let { section = it }
            val profileName = section?.takeIf { it.startsWith("providers.") }?.substringAfter("providers.")?.substringBefore('.')
            if (profileName == null) return@map line
            val replaced = rewriteLine(line, profileName, id, protector, parsedFields?.get(profileName), rewritten)
            replaced ?: line
        }
        // Run completeness check even when nothing changed so unrewritable spellings (e.g. multiline) still fail.
        val candidate = if (rewritten.isEmpty()) text else out.joinToString("\n")
        if (parsedFields != null) requireCompleteProtection(candidate, parsedFields, id, protector)
        if (rewritten.isEmpty()) return null
        return Protected(candidate, rewritten)
    }

    private fun parsedSensitiveFields(config: RawSyncConfig): Map<String, Map<String, String>> =
        config.providers.entries.associate { (name, rp) ->
            val fields =
                SENSITIVE_FIELDS.mapNotNull { field ->
                    fieldOf(rp, field)?.takeIf { it.isNotEmpty() }?.let { field to it }
                }.toMap()
            name to fields
        }

    // Re-parse and verify every sensitive field is either protected with this protector or untouched if foreign/undecodable.
    private fun requireCompleteProtection(
        candidateText: String,
        parsedFields: Map<String, Map<String, String>>,
        id: String,
        protector: CredentialProtector,
    ) {
        val candidate = SyncConfig.parseRaw(candidateText)
        for ((profileName, fields) in parsedFields) {
            for ((field, original) in fields) {
                val now = candidate.providers[profileName]?.let { fieldOf(it, field) }
                val existing = runCatching { protector.decode(id, original) }.getOrNull()
                val decodes = runCatching { protector.decode(id, now ?: "") }.getOrNull()
                val ok =
                    when {
                        existing == null || isForeignReference(original, existing) -> now == original
                        existing.protected -> decodes?.protected == true && decodes.plaintext == existing.plaintext
                        else -> decodes?.protected == true && decodes.plaintext == existing.plaintext
                    }
                require(ok) {
                    "the $field of profile '$profileName' is a plaintext spelling this protection cannot rewrite; " +
                        "refusing to leave it unprotected (nothing was written)"
                }
            }
        }
    }

    private fun rewriteLine(
        line: String,
        profileName: String,
        id: String,
        protector: CredentialProtector,
        parsed: Map<String, String>?,
        rewritten: MutableList<Triple<String, String, String>>,
    ): String? {
        val lead = line.substringBefore(line.trimStart())
        val trimmed = line.trimStart()
        val setter = sensitiveSetter.matchEntire(trimmed) ?: return null
        val basic = basicStringValue.matchEntire(setter.groupValues[2])
        val literal = if (basic == null) literalStringValue.matchEntire(setter.groupValues[2]) else null
        if (basic == null && literal == null) return null
        val field = setter.groupValues[1].trim('"', '\'')
        val plain =
            parsed?.get(field)
                ?: (literal?.groupValues?.get(1) ?: unescapeTomlValue(basic!!.groupValues[1]))
        if (plain.isEmpty()) return null
        val data =
            try {
                protector.decode(id, plain)
            } catch (_: CredentialProtectionException) {
                // Undecodable protected value: leave intact for the read path rather than overwriting the only copy.
                return null
            }
        if (data.protected || isForeignReference(plain, data)) return null
        // Protect decoded plaintext so a re-seal rewrites values protected by another layer.
        val reference = protector.protect(id, data.plaintext)
        if (reference == plain) return null
        rewritten += Triple(profileName, field, data.plaintext)
        return "$lead$field = \"${escapeTomlValue(reference)}\""
    }

    private fun fieldOf(
        profile: RawProvider,
        field: String,
    ): String? =
        when (field) {
            "access_key_id" -> profile.access_key_id
            "secret_access_key" -> profile.secret_access_key
            "password" -> profile.password
            "client_id" -> profile.client_id
            "client_secret" -> profile.client_secret
            else -> null
        }

    private fun unescapeTomlValue(raw: String): String {
        if (!raw.contains('\\')) return raw
        return buildString(raw.length) {
            var i = 0
            while (i < raw.length) {
                val c = raw[i]
                if (c != '\\' || i + 1 >= raw.length) {
                    append(c)
                    i++
                    continue
                }
                when (val esc = raw[i + 1]) {
                    '\\' -> append('\\')
                    '"' -> append('"')
                    'n' -> append('\n')
                    'r' -> append('\r')
                    't' -> append('\t')
                    'b' -> append('\b')
                    'f' -> append('\u000C')
                    'u', 'U' -> {
                        val width = if (esc == 'u') 4 else 8
                        val hex = raw.substring(i + 2, (i + 2 + width).coerceAtMost(raw.length))
                        val code = hex.toIntOrNull(16)
                        if (hex.length == width && code != null && code <= 0x10FFFF) {
                            appendCodePoint(code)
                            i += 2 + width
                            continue
                        }
                        append(c).append(esc)
                    }
                    else -> append(c).append(esc)
                }
                i += 2
            }
        }
    }
}

private fun isForeignReference(
    value: String,
    data: CredentialData,
): Boolean = data.plaintext == value && CredentialProtectors.REFERENCE_PREFIXES.any { value.startsWith(it) }

// Keeps CredentialBackendUnavailableException distinct so callers know a locked keyring may answer later.
private fun undecodable(
    e: CredentialProtectionException,
    field: String,
    profileName: String,
): CredentialProtectionException =
    if (e is CredentialBackendUnavailableException) {
        CredentialBackendUnavailableException(
            "the $field of profile '$profileName' in config.toml is kept in the Secret Service, which cannot be " +
                "asked now (${e.message}); unlock the user keyring and retry",
            e,
        )
    } else {
        CredentialProtectionException(
            "the $field of profile '$profileName' in config.toml could not be decrypted " +
                "(${e.message}); it is not treated as a missing credential — fix or re-add it",
            e,
        )
    }
