package org.krost.unidrive.cli

import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.sync.ProfileKeyEdit
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.editProfileKey
import org.krost.unidrive.xtra.XtraAgeKeyStore
import org.krost.unidrive.xtra.XtraHybridKeyStore
import org.krost.unidrive.xtra.XtraKeyManager
import org.krost.unidrive.xtra.XtraSymmetricKeyStore
import org.krost.unidrive.xtra.XtraTinkKeyStore
import org.krost.unidrive.xtra.createOwnerOnlyExclusively
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.Callable

/**
 * Key management of the X-tra layer (client-side encryption, config key `xtra_encryption`). One key per
 * installation and algorithm, beside config.toml; a lost key loses the encrypted content. An age export is the
 * standard age identity, but `age -d` applies to what follows the stored object's 266-byte XTRA header.
 */
@Command(
    name = "xtra",
    description = ["Manage X-tra client-side encryption (the key of profiles with xtra_encryption = true)"],
    mixinStandardHelpOptions = true,
    subcommands = [
        XtraInitCommand::class,
        XtraExportCommand::class,
        XtraImportCommand::class,
        XtraChangePassphraseCommand::class,
        XtraInitAgeCommand::class,
        XtraExportAgeCommand::class,
        XtraImportAgeCommand::class,
        XtraChangePassphraseAgeCommand::class,
        XtraInitTinkCommand::class,
        XtraChangePassphraseTinkCommand::class,
        XtraInitPqCommand::class,
        XtraChangePassphrasePqCommand::class,
        XtraNameDisclaimerCommand::class,
    ],
)
class XtraCommand : Runnable {
    @ParentCommand
    lateinit var parent: Main

    override fun run() {
        println("Usage: unidrive xtra <init [--algorithm aes-gcm-sym|aes-gcm|aes-gcm-pq]|export-key|import-key|change-passphrase|init-age|export-age|import-age|change-passphrase-age|init-tink|change-passphrase-tink|init-pq|change-passphrase-pq|name-disclaimer>")
    }
}

// The three key files the generic verbs manage

/**
 * These verbs manage aes-gcm-sym (the `init` default), aes-gcm (RSA) or aes-gcm-pq (hybrid X-Wing). Without
 * `--algorithm` the other three follow [XtraAlgorithm.keyVerbDefault] (xtra.key where it exists, xtra-pq.key when it is
 * the only one of the three present, else xtra-sym.key).
 */
internal fun keyVerbAlgorithm(
    option: String?,
    fallback: XtraAlgorithm,
): XtraAlgorithm? {
    if (option == null) return fallback
    val named = XtraAlgorithm.named(option.trim().lowercase())
    if (named == XtraAlgorithm.AES_GCM_SYM || named == XtraAlgorithm.AES_GCM || named == XtraAlgorithm.AES_GCM_PQ) return named
    System.err.println(
        "--algorithm takes aes-gcm-sym, aes-gcm or aes-gcm-pq, got '$option' (age-v1 and tink-aes-gcm have their own verbs: init-age, init-tink).",
    )
    return null
}

/** The algorithm of a key file, and whether it holds against a quantum attacker. */
internal fun algorithmLine(algorithm: XtraAlgorithm): String =
    when (algorithm) {
        XtraAlgorithm.AES_GCM_SYM ->
            "Algorithm: aes-gcm-sym (symmetric: passphrase -> PBKDF2 -> AES-256-GCM master key -> AES-256-GCM file keys; quantum-resistant)"
        XtraAlgorithm.AES_GCM -> "Algorithm: aes-gcm (file keys wrapped with RSA-2048; not quantum-resistant)"
        XtraAlgorithm.AES_GCM_PQ ->
            "Algorithm: aes-gcm-pq (hybrid post-quantum X-Wing: ML-KEM-768 + X25519; quantum-resistant)"
        else -> "Algorithm: ${algorithm.configName}" + if (algorithm.quantumResistant) " (quantum-resistant)" else " (not quantum-resistant)"
    }

/** Throws on a wrong passphrase or a wrong file. */
internal fun loadKeyFile(
    algorithm: XtraAlgorithm,
    keyPath: java.nio.file.Path,
    passphrase: CharArray,
) {
    when (algorithm) {
        XtraAlgorithm.AES_GCM_SYM -> XtraSymmetricKeyStore(keyPath).load(passphrase)
        XtraAlgorithm.AES_GCM_PQ -> XtraHybridKeyStore(keyPath).load(passphrase)
        else -> XtraKeyManager(keyPath).load(passphrase)
    }
}

private fun readConfig(configPath: java.nio.file.Path): Pair<String, org.krost.unidrive.sync.RawSyncConfig>? {
    if (!Files.exists(configPath)) return null
    val text = Files.readString(configPath)
    return runCatching { text to SyncConfig.parseRaw(text, configPath.toString()) }.getOrNull()
}

/**
 * The profile `xtra init` acts on, before any key is made. Without `-p`: default_profile, else the only one,
 * else none. With `-p`: that name, else the one profile of that type; anything else throws
 * [IllegalArgumentException], never another profile.
 */
internal fun resolveInitProfile(
    configDir: java.nio.file.Path,
    selector: String?,
): String? {
    val raw = readConfig(configDir.resolve("config.toml"))?.second
    if (selector == null) {
        if (raw == null) return null
        return runCatching { SyncConfig.resolveDefaultProfile(raw) }.getOrNull()?.takeIf { it in raw.providers }
    }
    require(raw != null && raw.providers.isNotEmpty()) {
        "-p '$selector' names no profile: ${configDir.resolve("config.toml")} is missing, unreadable or has no profile."
    }
    if (selector in raw.providers) return selector
    val ofType = profilesOfType(selector, raw)
    require(ofType.isNotEmpty()) { "Unknown profile: $selector. Configured profiles: ${raw.providers.keys.joinToString(", ")}." }
    require(ofType.size == 1) { "-p '$selector' matches several profiles of that type (${ofType.joinToString(", ")}); name one of them." }
    System.err.println("Using profile '${ofType.single()}' (matched by type '$selector')")
    return ofType.single()
}

/** With `--force` where the profile has sync state, as `profile set` asks. */
private fun nameAlgorithmCommand(
    configDir: java.nio.file.Path,
    profile: String,
    algorithm: XtraAlgorithm,
): String =
    "unidrive profile set $profile xtra_algorithm ${algorithm.configName}" +
        if (ProfileSettings.hasSyncState(configDir.resolve(profile))) " --force" else ""

/**
 * Owner decision (#1006): `xtra init` names the algorithm in [profile]'s section, except where one is named or
 * implied (encrypted and unset is aes-gcm), or sync state exists that was sealed with another: that change
 * stays `profile set ... --force`. Returns the line to print, or null.
 */
internal fun pinProfileAlgorithm(
    configDir: java.nio.file.Path,
    profile: String?,
    algorithm: XtraAlgorithm,
): String? {
    if (profile == null) return null
    val configPath = configDir.resolve("config.toml")
    if (!Files.exists(configPath)) return null
    return ConfigFileTransaction.withLock(configPath) {
        val (text, raw) = readConfig(configPath) ?: return@withLock null
        val rp = raw.providers[profile] ?: return@withLock null
        val effective = ProfileSettings.effectiveXtraAlgorithm(rp)
        val command = nameAlgorithmCommand(configDir, profile, algorithm)
        if (rp.xtra_encryption == true || ProfileSettings.storedXtraAlgorithm(rp) != null) {
            return@withLock "Note: profile '$profile' keeps its algorithm ($effective); to write its new files with this key: $command"
        }
        if (effective != algorithm.configName && ProfileSettings.hasSyncState(configDir.resolve(profile))) {
            return@withLock "Note: profile '$profile' has sync state and reads as $effective, which its stored files may be sealed with; " +
                "xtra_algorithm was not written. To name ${algorithm.configName} anyway: $command"
        }
        val line = "${ProfileSettings.XTRA_ALGORITHM} = \"${algorithm.configName}\""
        val edited = (editProfileKey(text, profile, ProfileSettings.XTRA_ALGORITHM, line) as? ProfileKeyEdit.Edited)?.text
            ?: return@withLock null
        writeConfigAtomically(configPath, edited)
        "Set $line on profile '$profile'."
    }
}

// ── xtra init

@Command(
    name = "init",
    description = [
        "Generate a new encryption key: the symmetric aes-gcm-sym master key (the default, quantum-resistant), " +
            "with --algorithm aes-gcm the RSA key pair of the older aes-gcm algorithm, or with --algorithm aes-gcm-pq " +
            "the hybrid post-quantum X-Wing key pair",
    ],
    mixinStandardHelpOptions = true,
)
class XtraInitCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    @Option(names = ["--algorithm"], description = ["aes-gcm-sym (default), aes-gcm or aes-gcm-pq"])
    var algorithmName: String? = null

    @Option(names = ["--json"], description = ["Answer one JSON object; never prompts (needs --passphrase-stdin)"])
    var json: Boolean = false

    @Option(names = ["--passphrase-stdin"], description = ["With --json: read the new passphrase from the first line of standard input"])
    var passphraseStdin: Boolean = false

    override fun call(): Int {
        if (json) return xtraInitJson(xtraCmd.parent, algorithmName, passphraseStdin)
        if (passphraseStdin) { System.err.println("--passphrase-stdin is only read together with --json."); return 1 }
        val algorithm = keyVerbAlgorithm(algorithmName, XtraAlgorithm.NEW_KEY_DEFAULT) ?: return 1
        val configDir = xtraCmd.parent.configBaseDir()
        val keyPath = configDir.resolve(algorithm.keyFileName)
        if (Files.exists(keyPath)) {
            System.err.println("Key already exists at $keyPath. Use '${algorithm.changePassphraseCommand}' to update it.")
            return 1
        }
        // A bad -p is refused before a key exists.
        val profile =
            try {
                resolveInitProfile(configDir, xtraCmd.parent.provider)
            } catch (e: IllegalArgumentException) {
                System.err.println("Error: ${e.message} Nothing was created.")
                return 1
            }
        try {
            if (!generate(algorithm, keyPath)) return 1
        } catch (e: IllegalStateException) {
            // Another initialization created the key file first: its key stands.
            System.err.println("Error: ${e.message}")
            return 1
        }
        println(algorithmLine(algorithm))
        pinProfileAlgorithm(configDir, profile, algorithm)?.let(::println)
        println()
        println("WARNING: If you lose this key, encrypted files CANNOT be recovered.")
        println("Back up immediately: unidrive xtra export-key --algorithm ${algorithm.configName} --output /safe/location/")
        return 0
    }

    private fun generate(
        algorithm: XtraAlgorithm,
        keyPath: java.nio.file.Path,
    ): Boolean {
        if (algorithm == XtraAlgorithm.AES_GCM_SYM) {
            xtraCmd.parent.withXtraPassphrase(XTRA_PASSPHRASE_INIT_REASON) { XtraSymmetricKeyStore(keyPath).generate(it) }
            println("Symmetric master key generated at $keyPath")
            return true
        }
        if (algorithm == XtraAlgorithm.AES_GCM_PQ) {
            xtraCmd.parent.withXtraPassphrase(XTRA_PASSPHRASE_INIT_PQ_REASON) { XtraHybridKeyStore(keyPath).generate(it) }
            println("Hybrid PQ key pair generated at $keyPath")
            return true
        }
        val console = System.console() ?: run { System.err.println("No console available"); return false }
        val pass = console.readPassword("New passphrase (min ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} chars): ")
            ?: run { System.err.println("No passphrase read"); return false }
        val confirm = console.readPassword("Confirm passphrase: ")
        if (!pass.contentEquals(confirm)) { System.err.println("Passphrases don't match"); return false }
        XtraKeyManager(keyPath).generate(pass)
        println("Key pair generated at $keyPath")
        return true
    }
}

// ── xtra export-key

@Command(name = "export-key", description = ["Export the encryption key for backup"], mixinStandardHelpOptions = true)
class XtraExportCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    @Option(names = ["--output"], required = true, description = ["Output directory (the file lands under the key file's name: xtra-sym.key, xtra.key or xtra-pq.key)"])
    lateinit var output: String

    @Option(names = ["--algorithm"], description = ["aes-gcm-sym, aes-gcm or aes-gcm-pq (default: xtra.key if present, xtra-pq.key if sole, else aes-gcm-sym)"])
    var algorithmName: String? = null

    @Option(names = ["--json"], description = ["Answer one JSON object (the refusals carry a stable error token)"])
    var json: Boolean = false

    override fun call(): Int {
        if (json) return xtraExportJson(xtraCmd.parent, output, algorithmName)
        val configDir = xtraCmd.parent.configBaseDir()
        val algorithm = keyVerbAlgorithm(algorithmName, XtraAlgorithm.keyVerbDefault(configDir)) ?: return 1
        val keyPath = configDir.resolve(algorithm.keyFileName)
        if (!Files.exists(keyPath)) { System.err.println("No key found at $keyPath. Run '${algorithm.initCommand}' first."); return 1 }
        val dest = Paths.get(output).resolve(algorithm.keyFileName)
        if (Files.exists(dest)) {
            System.err.println("A file already exists at $dest; remove it or export elsewhere — an export never overwrites one.")
            return 1
        }
        if (!guardExport(xtraCmd.parent, "xtra.export_key", Paths.get(output), algorithm.configName)) return 1
        // The export decrypts everything: owner-only, atomic, and create-new (a file appearing at dest is refused).
        if (!exportExclusively(dest, Files.readAllBytes(keyPath))) return 1
        println("Key exported to $dest")
        println(algorithmLine(algorithm))
        println("WARNING: this file decrypts everything the key encrypts — store it accordingly.")
        return 0
    }
}

/**
 * The algorithm of the backup in [inputDir], read from its content, never from this installation: exactly one
 * of xtra-sym.key (starts `XSYM`), xtra-pq.key (starts `XTRQ`) and xtra.key. null after printing why not.
 */
internal fun importAlgorithmOf(inputDir: java.nio.file.Path): XtraAlgorithm? {
    val present =
        listOf(XtraAlgorithm.AES_GCM_SYM, XtraAlgorithm.AES_GCM, XtraAlgorithm.AES_GCM_PQ)
            .filter { Files.isRegularFile(inputDir.resolve(it.keyFileName)) }
    if (present.isEmpty()) {
        System.err.println("Error: no X-tra key file (xtra-sym.key, xtra.key or xtra-pq.key) in $inputDir; nothing was imported.")
        return null
    }
    if (present.size > 1) {
        System.err.println(
            "Error: $inputDir holds multiple key files (${present.joinToString(", ") { it.keyFileName }}); name one with --algorithm.",
        )
        return null
    }
    val algorithm = present.single()
    val head = Files.newInputStream(inputDir.resolve(algorithm.keyFileName)).use { it.readNBytes(4) }
    val symmetric = head.contentEquals("XSYM".toByteArray(Charsets.US_ASCII))
    val hybridPq = head.contentEquals(XtraHybridKeyStore.MAGIC)
    val matches =
        when (algorithm) {
            XtraAlgorithm.AES_GCM_SYM -> symmetric
            XtraAlgorithm.AES_GCM_PQ -> hybridPq
            else -> !symmetric && !hybridPq
        }
    if (!matches) {
        System.err.println("Error: ${algorithm.keyFileName} in $inputDir disagrees with its content header; nothing was imported.")
        return null
    }
    return algorithm
}

// ── xtra import-key

@Command(name = "import-key", description = ["Import an encryption key from another machine"], mixinStandardHelpOptions = true)
class XtraImportCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    @Option(names = ["--input"], required = true, description = ["Directory that holds the key file (xtra-sym.key, xtra.key or xtra-pq.key)"])
    lateinit var input: String

    @Option(names = ["--algorithm"], description = ["aes-gcm-sym, aes-gcm or aes-gcm-pq (default: the kind of key file the --input folder holds)"])
    var algorithmName: String? = null

    @Option(
        names = ["--force"],
        description = ["Replace an existing key (every file the replaced key encrypted becomes unreadable unless it was exported)"],
    )
    var force: Boolean = false

    // Any failure refuses; the local key stays.
    @Suppress("TooGenericExceptionCaught")
    override fun call(): Int {
        val configDir = xtraCmd.parent.configBaseDir()
        val inputDir = Paths.get(input)
        val algorithm =
            (if (algorithmName != null) keyVerbAlgorithm(algorithmName, XtraAlgorithm.NEW_KEY_DEFAULT) else importAlgorithmOf(inputDir))
                ?: return 1
        val src = inputDir.resolve(algorithm.keyFileName)
        if (!Files.exists(src)) { System.err.println("Error: no key found at $src; nothing was imported."); return 1 }
        val keyPath = configDir.resolve(algorithm.keyFileName)
        val data = Files.readAllBytes(src)
        // The imported key must work under this installation's passphrase; the refusal names the import, never a
        // profile's xtra_encryption.
        val passphrase = xtraCmd.parent.xtraPassphrase(reason = XTRA_PASSPHRASE_IMPORT_REASON)
        // Load from a temp path first, so a wrong file never replaces the key.
        var probe: Path? = null
        try {
            probe = XtraImportProbe.create(data)
            loadKeyFile(algorithm, probe, passphrase)
        } catch (e: Exception) {
            System.err.println("The imported file is not a usable X-tra key (${e.javaClass.simpleName}: ${e.message}); the local key is untouched.")
            return 1
        } finally {
            probe?.let(Files::deleteIfExists)
            // The passphrase's last use.
            passphrase.fill('\u0000')
        }
        try {
            when (algorithm) {
                XtraAlgorithm.AES_GCM_SYM -> XtraSymmetricKeyStore(keyPath).importKey(data, force)
                XtraAlgorithm.AES_GCM_PQ -> XtraHybridKeyStore(keyPath).importKey(data, force)
                else -> XtraKeyManager(keyPath).importKey(data, force)
            }
        } catch (e: IllegalStateException) {
            System.err.println("Error: ${e.message}")
            return 1
        } catch (e: IllegalArgumentException) {
            System.err.println("Error: ${e.message}")
            return 1
        }
        println("Key imported from $src")
        println(algorithmLine(algorithm))
        return 0
    }
}

// ── xtra change-passphrase

@Command(name = "change-passphrase", description = ["Change the encryption key's passphrase (the key itself is unchanged)"], mixinStandardHelpOptions = true)
class XtraChangePassphraseCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    @Option(names = ["--algorithm"], description = ["aes-gcm-sym, aes-gcm or aes-gcm-pq (default: xtra.key if present, xtra-pq.key if sole, else aes-gcm-sym)"])
    var algorithmName: String? = null

    // Test seam.
    internal var consoleSource: () -> WizardConsole? = { System.console()?.asWizardConsole() }

    override fun call(): Int {
        val configDir = xtraCmd.parent.configBaseDir()
        val algorithm = keyVerbAlgorithm(algorithmName, XtraAlgorithm.keyVerbDefault(configDir)) ?: return 1
        val keyPath = configDir.resolve(algorithm.keyFileName)
        if (!Files.exists(keyPath)) { System.err.println("No key found at $keyPath. Run '${algorithm.initCommand}' first."); return 1 }
        val console = consoleSource() ?: run { System.err.println("No console available"); return 1 }
        val current = console.readPassword("Current passphrase: ") ?: return 1
        val rewrap: (CharArray) -> Unit =
            when (algorithm) {
                XtraAlgorithm.AES_GCM_SYM -> XtraSymmetricKeyStore(keyPath).also { it.load(current) }::changePassphrase
                XtraAlgorithm.AES_GCM_PQ -> XtraHybridKeyStore(keyPath).also { it.load(current) }::changePassphrase
                else -> XtraKeyManager(keyPath).also { it.load(current) }::changePassphrase
            }
        val newPass = console.readPassword("New passphrase (min ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} chars): ")
            ?: return 1
        val confirm = console.readPassword("Confirm passphrase: ")
        if (!newPass.contentEquals(confirm)) { System.err.println("Passphrases don't match"); return 1 }
        // Re-wraps the same key: a fresh one would orphan every file encrypted with the old.
        val newForVault = newPass.copyOf()
        // A key file replaced meanwhile is refused.
        if (!refusesLostRace { rewrap(newPass) }) {
            newForVault.fill('\u0000')
            return 1
        }
        println("Passphrase changed successfully.")
        XtraAlgorithm.sharedPassphraseReminders(keyPath.parent, algorithm).forEach(::println)
        return try {
            xtraCmd.parent.updateVaultXtraAfterChange(newForVault)
        } finally {
            newForVault.fill('\u0000')
        }
    }
}

// ── xtra init-age

@Command(name = "init-age", description = ["Generate the age-v1 encryption identity (xtra_algorithm = \"age-v1\") up front"], mixinStandardHelpOptions = true)
class XtraInitAgeCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    override fun call(): Int {
        val keyPath = xtraCmd.parent.configBaseDir().resolve("xtra-age.key")
        if (Files.exists(keyPath)) {
            System.err.println("An identity already exists at $keyPath. Use 'xtra change-passphrase-age' to update it.")
            return 1
        }
        // The daemon's passphrase chain, so it decrypts there.
        if (!refusesLostRace { xtraCmd.parent.withXtraPassphrase(XTRA_PASSPHRASE_INIT_AGE_REASON) { XtraAgeKeyStore(keyPath).generate(it) } }) return 1
        println("Age identity generated at $keyPath")
        println()
        println("WARNING: If you lose this identity, age-encrypted files CANNOT be recovered.")
        println("Back up immediately: unidrive xtra export-age --output /safe/location/")
        return 0
    }
}

// ── xtra export-age

@Command(
    name = "export-age",
    description = ["Export the age identity for backup (standard age format; age decrypts the age file after the stored object's 266-byte XTRA header)"],
    mixinStandardHelpOptions = true,
)
class XtraExportAgeCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    @Option(names = ["--output"], required = true, description = ["Output directory (the file lands as xtra-age-identity.txt)"])
    lateinit var output: String

    override fun call(): Int {
        val keyPath = xtraCmd.parent.configBaseDir().resolve("xtra-age.key")
        if (!Files.exists(keyPath)) { System.err.println("No age identity found. Run 'unidrive xtra init-age' first."); return 1 }
        val dest = Paths.get(output).resolve("xtra-age-identity.txt")
        if (Files.exists(dest)) {
            System.err.println("A file already exists at $dest; remove it or export elsewhere — an export never overwrites one.")
            return 1
        }
        if (!guardExport(xtraCmd.parent, "xtra.export_age", Paths.get(output), XtraAlgorithm.AGE_V1.configName)) return 1
        // The file `age -d -i` takes: owner-only, atomic, create-new.
        val identity = xtraCmd.parent.withXtraPassphrase(XTRA_PASSPHRASE_EXPORT_AGE_REASON) { XtraAgeKeyStore(keyPath).exportIdentity(it) }
        if (!exportExclusively(dest, identity.toByteArray())) return 1
        println("Age identity exported to $dest")
        println("WARNING: this file decrypts everything the identity encrypts — store it accordingly.")
        println("It is the standard age identity. age -d -i '$dest' decrypts the age file that begins after the stored object's 266-byte XTRA header, not the raw object.")
        return 0
    }
}

// ── xtra import-age

@Command(name = "import-age", description = ["Import an age identity from another machine"], mixinStandardHelpOptions = true)
class XtraImportAgeCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    @Option(names = ["--input"], required = true, description = ["Directory that holds xtra-age-identity.txt"])
    lateinit var input: String

    @Option(
        names = ["--force"],
        description = ["Replace an existing identity (every file the replaced identity encrypted becomes unreadable unless it was exported)"],
    )
    var force: Boolean = false

    // Any failure refuses; the local identity stays.
    @Suppress("TooGenericExceptionCaught")
    override fun call(): Int {
        val src = Paths.get(input).resolve("xtra-age-identity.txt")
        if (!Files.exists(src)) { System.err.println("No identity file found at $src"); return 1 }
        val keyPath = xtraCmd.parent.configBaseDir().resolve("xtra-age.key")
        val encoded = Files.readString(src).trim()
        // The identity carries no passphrase; its envelope uses this installation's.
        val passphrase = xtraCmd.parent.xtraPassphrase(reason = XTRA_PASSPHRASE_IMPORT_AGE_REASON)
        // Zeroed on every exit.
        try {
            val store = XtraAgeKeyStore(keyPath)
            // Prove it is an identity before it can replace one.
            try {
                store.probeIdentity(encoded)
            } catch (e: Exception) {
                System.err.println("The imported file is not a usable age identity (${e.javaClass.simpleName}: ${e.message}); the local identity is untouched.")
                return 1
            }
            if (!refusesLostRace { store.importIdentity(encoded, passphrase, force) }) return 1
        } finally {
            passphrase.fill('\u0000')
        }
        println("Age identity imported from $src")
        return 0
    }
}

// ── xtra change-passphrase-age

@Command(name = "change-passphrase-age", description = ["Change the age identity's passphrase (the identity itself is unchanged)"], mixinStandardHelpOptions = true)
class XtraChangePassphraseAgeCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    override fun call(): Int {
        val keyPath = xtraCmd.parent.configBaseDir().resolve("xtra-age.key")
        if (!Files.exists(keyPath)) { System.err.println("No age identity found. Run 'unidrive xtra init-age' first."); return 1 }
        val console = System.console() ?: run { System.err.println("No console available"); return 1 }
        val current = console.readPassword("Current passphrase: ") ?: return 1
        val newPass = console.readPassword("New passphrase (min ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} chars): ")
            ?: return 1
        val confirm = console.readPassword("Confirm passphrase: ")
        if (!newPass.contentEquals(confirm)) { System.err.println("Passphrases don't match"); return 1 }
        // Re-wraps the same identity: a fresh one would orphan every file encrypted to the old.
        val newForVault = newPass.copyOf()
        XtraAgeKeyStore(keyPath).changePassphrase(current, newPass)
        println("Passphrase changed successfully.")
        XtraAlgorithm.sharedPassphraseReminders(keyPath.parent, XtraAlgorithm.AGE_V1).forEach(::println)
        return try {
            xtraCmd.parent.updateVaultXtraAfterChange(newForVault)
        } finally {
            newForVault.fill('\u0000')
        }
    }
}

// ── xtra init-tink

@Command(name = "init-tink", description = ["Generate the tink-aes-gcm encryption keyset (xtra_algorithm = \"tink-aes-gcm\") up front"], mixinStandardHelpOptions = true)
class XtraInitTinkCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    override fun call(): Int {
        val keyPath = xtraCmd.parent.configBaseDir().resolve(XtraAlgorithm.TINK_AES_GCM.keyFileName)
        if (Files.exists(keyPath)) {
            System.err.println("A keyset already exists at $keyPath. Use 'xtra change-passphrase-tink' to update it.")
            return 1
        }
        // The daemon's passphrase chain, so it decrypts there.
        if (!refusesLostRace { xtraCmd.parent.withXtraPassphrase(XTRA_PASSPHRASE_INIT_TINK_REASON) { XtraTinkKeyStore(keyPath).generate(it) } }) return 1
        println("Tink keyset generated at $keyPath")
        println()
        println("WARNING: If you lose this keyset, tink-encrypted files CANNOT be recovered.")
        println("Unlike age-v1 there is no external recovery tool: only this engine's keyset decrypts the stored files.")
        println("Back up xtra-tink.key itself (it decrypts only under its passphrase).")
        return 0
    }
}

// ── xtra change-passphrase-tink

@Command(name = "change-passphrase-tink", description = ["Change the tink keyset's passphrase (the keyset itself is unchanged)"], mixinStandardHelpOptions = true)
class XtraChangePassphraseTinkCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    override fun call(): Int {
        val keyPath = xtraCmd.parent.configBaseDir().resolve(XtraAlgorithm.TINK_AES_GCM.keyFileName)
        if (!Files.exists(keyPath)) { System.err.println("No tink keyset found. Run 'unidrive xtra init-tink' first."); return 1 }
        val console = System.console() ?: run { System.err.println("No console available"); return 1 }
        val current = console.readPassword("Current passphrase: ") ?: return 1
        val newPass = console.readPassword("New passphrase (min ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} chars): ")
            ?: return 1
        val confirm = console.readPassword("Confirm passphrase: ")
        if (!newPass.contentEquals(confirm)) { System.err.println("Passphrases don't match"); return 1 }
        // Re-wraps the same keyset: a fresh one would orphan every file it sealed.
        val newForVault = newPass.copyOf()
        XtraTinkKeyStore(keyPath).changePassphrase(current, newPass)
        println("Passphrase changed successfully.")
        XtraAlgorithm.sharedPassphraseReminders(keyPath.parent, XtraAlgorithm.TINK_AES_GCM).forEach(::println)
        return try {
            xtraCmd.parent.updateVaultXtraAfterChange(newForVault)
        } finally {
            newForVault.fill('\u0000')
        }
    }
}

@Command(name = "init-pq", description = ["Generate the aes-gcm-pq hybrid post-quantum key pair (xtra_algorithm = \"aes-gcm-pq\") up front"], mixinStandardHelpOptions = true)
class XtraInitPqCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    override fun call(): Int {
        val keyPath = xtraCmd.parent.configBaseDir().resolve(XtraAlgorithm.AES_GCM_PQ.keyFileName)
        if (Files.exists(keyPath)) {
            System.err.println("A key already exists at $keyPath. Use 'xtra change-passphrase-pq' to update it.")
            return 1
        }
        if (!refusesLostRace { xtraCmd.parent.withXtraPassphrase(XTRA_PASSPHRASE_INIT_PQ_REASON) { XtraHybridKeyStore(keyPath).generate(it) } }) return 1
        println("Hybrid PQ key pair generated at $keyPath")
        println(algorithmLine(XtraAlgorithm.AES_GCM_PQ))
        println()
        println("WARNING: If you lose this key, encrypted files CANNOT be recovered.")
        println("Back up immediately: unidrive xtra export-key --algorithm aes-gcm-pq --output /safe/location/")
        return 0
    }
}

@Command(name = "change-passphrase-pq", description = ["Change the hybrid PQ key's passphrase (the key pair itself is unchanged)"], mixinStandardHelpOptions = true)
class XtraChangePassphrasePqCommand : Callable<Int> {
    @ParentCommand
    lateinit var xtraCmd: XtraCommand

    internal var consoleSource: () -> WizardConsole? = { System.console()?.asWizardConsole() }

    override fun call(): Int {
        val keyPath = xtraCmd.parent.configBaseDir().resolve(XtraAlgorithm.AES_GCM_PQ.keyFileName)
        if (!Files.exists(keyPath)) { System.err.println("No hybrid PQ key found. Run 'unidrive xtra init-pq' first."); return 1 }
        val console = consoleSource() ?: run { System.err.println("No console available"); return 1 }
        val current = console.readPassword("Current passphrase: ") ?: return 1
        val store = XtraHybridKeyStore(keyPath).also { it.load(current) }
        val newPass = console.readPassword("New passphrase (min ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} chars): ")
            ?: return 1
        val confirm = console.readPassword("Confirm passphrase: ")
        if (!newPass.contentEquals(confirm)) { System.err.println("Passphrases don't match"); return 1 }
        val newForVault = newPass.copyOf()
        if (!refusesLostRace { store.changePassphrase(newPass) }) {
            newForVault.fill('\u0000')
            return 1
        }
        println("Passphrase changed successfully.")
        XtraAlgorithm.sharedPassphraseReminders(keyPath.parent, XtraAlgorithm.AES_GCM_PQ).forEach(::println)
        return try {
            xtraCmd.parent.updateVaultXtraAfterChange(newForVault)
        } finally {
            newForVault.fill('\u0000')
        }
    }
}

/** false after printing the refusal when another run created or replaced the key file. */
private inline fun refusesLostRace(install: () -> Unit): Boolean =
    try {
        install()
        true
    } catch (e: IllegalStateException) {
        System.err.println("Error: ${e.message}")
        false
    }

/** Seam: the live unidrive FUSE mountpoints. */
internal object XtraExportHooks {
    var liveMounts: () -> List<java.nio.file.Path> = { StaleMountDetector.unidriveFuseMountpoints().map(java.nio.file.Path::of) }
}

// Refused inside a sync root, mount root or live mount; then the presence proof.
private fun guardExport(
    main: Main,
    verb: String,
    directory: java.nio.file.Path,
    algorithm: String,
): Boolean =
    try {
        requireExportGuards(main, verb, directory, algorithm)
        true
    } catch (e: LifecycleError) {
        System.err.println("Error: ${e.token}: ${e.message}")
        false
    }

/** Not inside a sync root; presence proof under `require_presence`. */
internal fun requireExportGuards(
    main: Main,
    verb: String,
    directory: java.nio.file.Path,
    algorithm: String,
) {
    val configDir = main.configBaseDir()
    refuseInsideSyncRoot(configDir, directory)
    val params =
        buildJsonObject {
            put("directory", directory.toAbsolutePath().normalize().toString())
            put("algorithm", algorithm)
        }
    CliPresence.proofFor(configDir, { main.resolveCurrentProfile().name }, verb, params)
}

// Real paths on both sides, so a symlink into a root is caught, also for paths yet to be created.
private fun refuseInsideSyncRoot(
    configDir: java.nio.file.Path,
    directory: java.nio.file.Path,
) {
    val target = realPathOf(directory)
    // Already a real path; resolving it would reach into FUSE.
    val hit =
        configuredRootHolding(configDir, target)
            ?: XtraExportHooks.liveMounts().firstOrNull { target.startsWith(it) }?.let { "the Universal Drive mount at $it" }
            ?: return
    throw LifecycleError("inside_sync_root", "$directory lies inside $hit; the export would be uploaded next to the data it decrypts")
}

private fun configuredRootHolding(
    configDir: java.nio.file.Path,
    target: java.nio.file.Path,
): String? {
    val configFile = configDir.resolve("config.toml")
    if (!Files.exists(configFile)) return null
    val raw =
        try {
            org.krost.unidrive.sync.SyncConfig.parseRaw(Files.readString(configFile), configFile.toString())
        } catch (_: Exception) {
            throw LifecycleError("config_invalid", "config.toml could not be parsed; the sync roots an export must stay out of are unknown")
        }
    for ((name, provider) in raw.providers) {
        val root = realPathOf(localRootOf(name, raw, provider))
        if (target.startsWith(root)) return "the sync root or mount root of profile '$name' ($root)"
    }
    return null
}

// Deepest existing ancestor's real path plus the rest.
internal fun realPathOf(path: java.nio.file.Path): java.nio.file.Path {
    val absolute = path.toAbsolutePath()
    var existing: java.nio.file.Path? = absolute
    while (existing != null && !Files.exists(existing)) existing = existing.parent
    if (existing == null) return absolute.normalize()
    return try {
        existing.toRealPath().resolve(existing.relativize(absolute)).normalize()
    } catch (_: java.io.IOException) {
        absolute.normalize()
    }
}

/** Create-new; false after printing the refusal. */
private fun exportExclusively(
    dest: java.nio.file.Path,
    bytes: ByteArray,
): Boolean =
    try {
        createOwnerOnlyExclusively(dest, bytes)
        true
    } catch (_: java.nio.file.FileAlreadyExistsException) {
        System.err.println("A file already exists at $dest; remove it or export elsewhere — an export never overwrites one.")
        false
    }
