package org.krost.unidrive.cli

import kotlin.system.exitProcess
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialHealth
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.ProviderFactory
import org.krost.unidrive.ProviderRegistry
import org.krost.unidrive.sync.ConfigSecrets
import org.krost.unidrive.sync.ConfigValueException
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.sync.RawSyncConfig
import org.krost.unidrive.sync.NoDefaultProfileException
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.Vault
import org.krost.unidrive.io.Os
import org.krost.unidrive.io.childProcessBuilder
import org.slf4j.MDC
import picocli.CommandLine
import picocli.CommandLine.Command
import picocli.CommandLine.Model.CommandSpec
import picocli.CommandLine.Option
import picocli.CommandLine.Spec
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

@Command(
    name = "unidrive",
    description = ["${org.krost.unidrive.ProductNames.PRODUCT_NAME} - unified cloud storage client"],
    mixinStandardHelpOptions = true,
    versionProvider = Main.VersionProvider::class,
    subcommands = [
        AuthCommand::class,
        AutostartCommand::class,
        BackupCommand::class,
        LogoutCommand::class,
        SyncCommand::class,
        MountCommand::class,
        DaemonCommand::class,
        // refresh = sync without byte transfers; apply = drain pending transfers without re-fetching deltas.
        RefreshCommand::class,
        ApplyCommand::class,
        SweepCommand::class,
        StatusCommand::class,
        VerifyCommand::class,
        DoctorCommand::class,
        GetCommand::class,
        LsCommand::class,
        FreeCommand::class,
        PinCommand::class,
        UnpinCommand::class,
        QuotaCommand::class,
        LogCommand::class,
        IgnoreCommand::class,
        ProfileCommand::class,
        VaultCommand::class,
        XtraCommand::class,
        ConflictsCommand::class,
        PendingCommand::class,
        ScopeCommand::class,
        RelocateCommand::class,
        ShareCommand::class,
        TrashCommand::class,
        RmCommand::class,
        DedupeCommand::class,
        VersionsCommand::class,
        MigrateCommand::class,
    ],
)
// open so tests can override [createProvider] with a fake.
open class Main : Runnable {
    @Option(names = ["-c", "--config-dir"], description = ["Config directory path"])
    var configDir: String? = null

    // No picocli defaultValue: without -p, resolveDefaultProfile honours [general] default_profile (the MCP jar
    // uses the same resolver).
    @Option(names = ["-p", "--provider"], description = ["Profile name or type. Without -p: [general] default_profile, else the only configured profile; several profiles need -p"])
    var provider: String? = null

    // scope = INHERIT, so -v is accepted after any subcommand.
    @Option(
        names = ["-v", "--verbose"],
        description = ["Verbose output"],
        scope = CommandLine.ScopeType.INHERIT,
    )
    var verbose: Boolean = false

    @Spec
    lateinit var spec: CommandSpec

    // internal for DaemonVaultStart.kt.
    internal val baseConfigDir: Path
        get() = configDirCache.get(configDir)

    // Resolved once per --config-dir value: credential checks would else ask the disk each time.
    internal val configDirCache = ConfigDirCache { SyncConfig.defaultConfigDir(explicitOverride = it) }

    // @Volatile: the daemon reuses this instance across threads, so a cached value must publish safely.
    @Volatile
    private var _profile: ProfileInfo? = null

    @Volatile
    internal var vaultDataCache: Map<String, Map<String, String>>? = null

    /** Forces or forbids non-interactive mode; null derives it from `--json`. */
    internal var nonInteractive: Boolean? = null

    /** Sources of the passphrase chain; tests supply a fake console. */
    internal var passphraseSourcesFactory: () -> PassphraseSources = { PassphraseSources() }

    /** Clears the memoised profile and vault: anything that changes [provider] must call it, or reads stale data. */
    fun invalidateProfileCaches() {
        _profile = null
        vaultDataCache = null
    }

    fun resolveCurrentProfile(): ProfileInfo {
        val cached = _profile
        if (cached != null) return cached
        val configFile = baseConfigDir.resolve("config.toml")
        val configText = if (Files.exists(configFile)) Files.readString(configFile) else "[general]\n"
        val raw = SyncConfig.parseRaw(configText, configFile.toString())
        if (raw.providers.isEmpty()) {
            reportConfigMissingAndExit(configFile)
        }
        val dupError = SyncConfig.detectRootIsolationConflicts(raw)
        if (dupError != null) {
            refuse("config_invalid", dupError, listOf("Error: $dupError"))
        }

        // No -p: default_profile, else the only configured one, else a refusal listing them.
        val profileName =
            provider
                ?: try {
                    SyncConfig.resolveDefaultProfile(raw)
                } catch (e: NoDefaultProfileException) {
                    refuse("profile_not_found", e.message ?: "no default profile")
                }
        val resolved =
            try {
                SyncConfig.resolveProfile(profileName, raw)
            } catch (e: IllegalArgumentException) {
                // `-p <provider type>` picks the only profile of that type, with a notice.
                val byType = tryResolveByType(profileName, raw)
                if (byType != null) {
                    System.err.println("Using profile '${byType.name}' (matched by type '$profileName')")
                    byType
                } else {
                    val typed = profilesOfType(profileName, raw)
                    val lines = mutableListOf(e.message ?: "unknown profile '$profileName'")
                    if (typed.size > 1) {
                        lines += "Profiles of type '$profileName': ${typed.joinToString(", ")}"
                    }
                    refuse("profile_not_found", lines.first(), lines)
                }
            }
        _profile = resolved
        // Stamps every log line with the profile (`%property{profile}` in logback.xml).
        MDC.put("profile", resolved.name)
        stampLogProperty("profile", resolved.name)
        return resolved
    }

    /**
     * The gate every mode-bound command runs right after [resolveCurrentProfile], before any provider write or
     * startup recovery. A profile without `mode`, or of the wrong one, is refused (exits 78, does not return); a
     * profile's mode is fixed.
     */
    fun requireProfileMode(
        profile: ProfileInfo,
        needed: ProfileMode,
        command: String,
    ): ProfileMode {
        val mode =
            profile.mode
                ?: fatal("Error: ${ProfileMode.modelessMessage(profile.name, command)}", MODE_REFUSAL_EXIT)
        if (mode != needed) {
            System.err.println(
                "Error: profile '${profile.name}' is a ${mode.wireName} profile; '$command' needs a ${needed.wireName} profile. " +
                    "Nothing was touched. For the other mode, create a second profile with " +
                    "mode = \"${needed.wireName}\" — a profile's mode is fixed, there is no switch (#603).",
            )
            System.exit(MODE_REFUSAL_EXIT)
        }
        return mode
    }

    /** For a command serving both modes: refuses only a missing mode and returns the resolved one. */
    fun requireAnyProfileMode(
        profile: ProfileInfo,
        command: String,
    ): ProfileMode =
        profile.mode
            ?: fatal("Error: ${ProfileMode.modelessMessage(profile.name, command)}", MODE_REFUSAL_EXIT)

    /** Exit code of a hosting-contract refusal (archive#603): config-shaped, like [MountCommand.EX_CONFIG]. */
    val MODE_REFUSAL_EXIT: Int = 78


    /** The one "no config" error of every subcommand; -v adds filesystem diagnostics. Exits 1. */
    fun reportConfigMissingAndExit(configFile: Path): Nothing {
        // The parent's command drives the MSIX-sandbox hint.
        val parentCmd =
            try {
                ProcessHandle
                    .current()
                    .parent()
                    .flatMap { it.info().command() }
                    .orElse(null)
            } catch (_: Exception) {
                null
            }
        if (isNonInteractive) throw LifecycleError("config_not_found", "no config.toml at $configFile")
        System.err.print(renderConfigMissingMessage(configFile, verbose, parentCmd))
        System.exit(1)
        throw IllegalStateException("unreachable")
    }

    /**
     * True while the daemon's vault data is unavailable (locked start, or after `vault.lock`): [loadVaultData] then
     * throws [VaultLockedException] instead of exiting. Set by DaemonVaultStart.kt.
     */
    @Volatile
    internal var daemonVaultLocked: Boolean = false

    private fun loadVaultData(): Map<String, Map<String, String>> {
        val cached = vaultDataCache
        if (cached != null) return cached
        val vault = Vault(baseConfigDir.resolve("vault.enc"))
        if (!vault.exists()) {
            return emptyMap<String, Map<String, String>>().also { vaultDataCache = it }
        }
        val passphrase =
            when (val resolution = vaultPassphraseResolution()) {
                is PassphraseResolution.Secret -> resolution.chars
                is PassphraseResolution.Refused ->
                    if (isNonInteractive) {
                        throw LifecycleError(
                            "vault_passphrase_required",
                            "vault.enc exists but no passphrase is available (${resolution.detail}); set UNIDRIVE_VAULT_PASS, " +
                                "a systemd credential named ${FrozenNames.SYSTEMD_CREDENTIAL_VAULT_PASS}, or [general] unlock_helper",
                            exitCode = MODE_REFUSAL_EXIT,
                        )
                    } else if (resolution.consoleWasPresent) {
                        System.err.println("Error: could not read passphrase.")
                        System.exit(1)
                        throw IllegalStateException("unreachable")
                    } else if (daemonVaultLocked) {
                        // A locked daemon never exits here: the caller is a verb handler, which answers with a refusal.
                        throw VaultLockedException("the vault is locked; unlock it first (vault.unlock)")
                    } else {
                        // Continuing without vaulted credentials would turn a config error into auth failures and restart loops. The
                        // systemd units treat exit 78 as a clean stop.
                        System.err.println("Error: vault.enc exists but no passphrase is available (${resolution.detail}).")
                        System.err.println(
                            "Configure UNIDRIVE_VAULT_PASS, a systemd credential named ${FrozenNames.SYSTEMD_CREDENTIAL_VAULT_PASS}, " +
                                "or [general] unlock_helper (docs/dev/specs/unlock-helper-protocol.md).",
                        )
                        System.exit(MODE_REFUSAL_EXIT)
                        throw IllegalStateException("unreachable")
                    }
            }
        val data =
            try {
                vault.readTruncatedAsFailed(passphrase).also { installCredentialSeal(it) }
            } catch (e: javax.crypto.AEADBadTagException) {
                refuse("vault_wrong_passphrase", "Wrong vault passphrase.", listOf("Error: Wrong vault passphrase."))
            } catch (e: java.security.GeneralSecurityException) {
                refuse("vault_decrypt_failed", "Vault decryption failed", listOf("Error: Vault decryption failed: ${e.message}"))
            }
        vaultDataCache = data
        return data
    }


    /** Opens the vault (installing its seal key) before a sealed config value is decoded outside [mergeVaultCreds]. */
    internal fun openVaultForSealedConfig() {
        loadVaultData()
    }

    private fun mergeVaultCreds(profile: ProfileInfo): RawProvider? {
        // Protected config fields are decoded before anything reads them; an undecodable one throws and is never
        // replaced by the vault's copy. A value sealed under the vault key decodes only with the vault open.
        val vaultData = if (profileNeedsVaultedFields(profile)) loadVaultData() else emptyMap()
        val rp = ConfigSecrets.decode(profile.rawProvider, profile.name, baseConfigDir.resolve("config.toml"))
        val vaultCreds = vaultData[profile.name] ?: return rp
        if (rp == null) {
            return RawProvider(
                access_key_id = vaultCreds["access_key_id"],
                secret_access_key = vaultCreds["secret_access_key"],
                password = vaultCreds["password"],
                client_id = vaultCreds["client_id"],
                client_secret = vaultCreds["client_secret"],
            )
        }
        return rp.copy(
            access_key_id = rp.access_key_id ?: vaultCreds["access_key_id"],
            secret_access_key = rp.secret_access_key ?: vaultCreds["secret_access_key"],
            password = rp.password ?: vaultCreds["password"],
            client_id = rp.client_id ?: vaultCreds["client_id"],
            client_secret = rp.client_secret ?: vaultCreds["client_secret"],
        )
    }

    open fun createProvider(): CloudProvider {
        val profile = resolveCurrentProfile()
        val tokenPath = baseConfigDir.resolve(profile.name)
        val rp = mergeVaultCreds(profile)
        return createProviderFrom(profile.name, profile.type, rp, tokenPath)
    }

    /** [createProvider] for an explicit target (logout `--profile`), resolved by name instead of `-p`/default. */
    internal fun createProviderForName(name: String): CloudProvider {
        val profile =
            requireNotNull(resolveProfile(name)) { "profile '$name' is not configured" }
        val tokenPath = baseConfigDir.resolve(profile.name)
        return createProviderFrom(profile.name, profile.type, mergeVaultCreds(profile), tokenPath)
    }

    fun resolveProfile(name: String): ProfileInfo? {
        val configFile = baseConfigDir.resolve("config.toml")
        val raw =
            if (Files.exists(configFile)) {
                SyncConfig.parseRaw(Files.readString(configFile), configFile.toString())
            } else {
                SyncConfig.parseRaw("[general]\n")
            }
        val resolved = SyncConfig.resolveProfile(name, raw)
        return resolved
    }

    fun createProviderFor(
        profile: ProfileInfo,
        configDir: Path,
    ): CloudProvider {
        val tokenPath = configDir
        val rp =
            mergeVaultCreds(profile)
                ?: throw IllegalStateException("Profile '${profile.name}' has no provider configuration")
        return createProviderFrom(profile.name, profile.type, rp, tokenPath)
    }

    private fun createProviderFrom(
        profileName: String,
        type: String,
        rp: RawProvider?,
        tokenPath: Path,
    ): CloudProvider {
        val factory =
            ProviderRegistry.get(type)
                ?: run {
                    val line = "Unknown provider type: $type. Supported: ${ProviderRegistry.knownTypes.joinToString(", ")}"
                    refuse("unknown_provider_type", line)
                }

        val properties = rawProviderToProperties(rp)
        val envWarnings = getEnvWarnings(type, properties)
        for (warn in envWarnings) {
            System.err.println(warn)
        }

        if (verbose) {
            printVerboseProviderInfo(factory, properties, tokenPath)
        }

        val provider =
            try {
                factory.createRefusingBadValues(profileName, properties, tokenPath)
            } catch (e: org.krost.unidrive.ConfigurationException) {
                val line = configurationErrorLine(profileName, type, e.message)
                if (isNonInteractive) throw LifecycleError("configuration_error", line, e)
                System.err.println(line)
                System.exit(1)
                throw e
            }
        return wrapWithXtra(rp, provider, tokenPath)
    }

    private fun printVerboseProviderInfo(
        factory: ProviderFactory,
        properties: Map<String, String?>,
        profileDir: Path,
    ) {
        val desc = factory.describeConnection(properties, profileDir)
        System.err.println("[verbose] Provider: $desc")
    }

    internal fun rawProviderToProperties(rp: RawProvider?): Map<String, String?> {
        if (rp == null) return emptyMap()
        return mapOf(
            "bucket" to rp.bucket,
            "region" to rp.region,
            "endpoint" to rp.endpoint,
            "access_key_id" to rp.access_key_id,
            "secret_access_key" to rp.secret_access_key,
            "host" to rp.host,
            "port" to rp.port?.toString(),
            "user" to rp.user,
            "remote_path" to rp.remote_path,
            "root_path" to rp.root_path, // localfs remote only; sync_root stays the engine's local mirror, never the remote
            "allow_drive_root" to rp.allow_drive_root?.toString(),
            "password" to rp.password,
            "client_id" to rp.client_id,
            "client_secret" to rp.client_secret,
            "url" to rp.url,
            "authority_url" to rp.authority_url,
            "application_id" to rp.application_id,
            "oauth_redirect_host" to rp.oauth_redirect_host,
            "keep_overwritten" to rp.keep_overwritten?.toString(),
            "allow_unverified_shard_hash" to rp.allow_unverified_shard_hash?.toString(),
            "internxt_strict_names" to rp.internxt_strict_names?.toString(),
            "s3_create_from_listing" to rp.s3_create_from_listing?.toString(),
            "s3_no_head" to rp.s3_no_head?.toString(),
            "remote_notifications" to rp.remote_notifications?.toString(),
            "include_shared" to rp.include_shared?.toString(),
            "webhook" to rp.webhook?.toString(),
            "upload_concurrency" to rp.upload_concurrency?.toString(),
            "upload_chunk_mb" to rp.upload_chunk_mb?.toString(),
            "upload_cutoff_mb" to rp.upload_cutoff_mb?.toString(),
            "upload_fragment_mb" to rp.upload_fragment_mb?.toString(),
            "download_slow_redial" to rp.download_slow_redial?.toString(),
            "max_concurrent_transfers" to rp.max_concurrent_transfers?.toString(),
            "upload_queue_depth" to rp.upload_queue_depth?.toString(),
            "cache_access_grace_ms" to rp.cache_access_grace_ms?.toString(),
            "download_stall_timeout" to rp.download_stall_timeout?.toString(),
            "tombstone_retention_days" to rp.tombstone_retention_days?.toString(),
        )
    }

    private fun getEnvWarnings(
        type: String,
        properties: Map<String, String?>,
    ): List<String> {
        val warnings = mutableListOf<String>()
        val envMappings =
            org.krost.unidrive.ProviderRegistry
                .get(type)
                ?.envVarMappings()
                ?: emptyMap()
        for ((envVar, key) in envMappings) {
            if (System.getenv(envVar) != null && properties[key] != null) {
                warnings.add("Warning: Profile has credentials in config.toml. Ignoring $envVar environment variable.")
            }
        }
        return warnings
    }

    class VersionProvider : CommandLine.IVersionProvider {
        override fun getVersion(): Array<String> = BuildInfoReport.versionLines()
    }

    companion object {
        val KNOWN_PROVIDERS: List<Pair<String, String>>
            get() = ProviderRegistry.all().map { it.id to it.metadata.displayName }
    }

    /** Print a friendly auth-error message and exit with code 1. */
    fun handleAuthError(
        e: AuthenticationException,
        provider: CloudProvider,
    ) = handleAuthError(e, provider.id, provider.displayName)

    /** The same message for a provider that could not be built; [providerId] is the profile's type. */
    fun handleAuthErrorForProfile(e: AuthenticationException) {
        val id = runCatching { resolveCurrentProfile().type }.getOrDefault("")
        handleAuthError(e, id, ProviderRegistry.get(id)?.metadata?.displayName ?: id)
    }

    private fun handleAuthError(
        e: AuthenticationException,
        providerId: String,
        displayName: String,
    ) {
        // The hint must name what `-p` accepts.
        val profileName = runCatching { resolveCurrentProfile().name }.getOrNull()
        System.err.print(renderAuthError(e, providerId, displayName, verbose, profileName))
        System.exit(1)
    }

    /** Two lines; -v adds the cause details that tell the failures apart. */
    internal fun renderAuthError(
        e: AuthenticationException,
        providerId: String,
        providerDisplayName: String,
        verbose: Boolean,
        profileName: String? = null,
    ): String =
        buildString {
            appendLine("Not authenticated to $providerDisplayName.")
            appendLine()
            // The profile, not the provider id: `-p onedrive` would miss e.g. onedrive_test.
            appendLine("Run: unidrive -p ${profileName ?: providerId} auth")
            if (verbose) {
                appendLine("Cause: ${e.message}")
                val cause = e.cause
                if (cause != null) {
                    appendLine("Root cause: ${cause.javaClass.name}: ${cause.message}")
                }
            }
        }

    /** Whether the current provider is likely authenticated; no network, no throw. */
    fun isProviderAuthenticated(): Boolean {
        val profile = resolveCurrentProfile()
        val profileDir = baseConfigDir.resolve(profile.name)
        // isAuthenticated needs the real values, not the at-rest references.
        val rp = ConfigSecrets.decode(profile.rawProvider, profile.name, baseConfigDir.resolve("config.toml"))

        val factory = ProviderRegistry.get(profile.type) ?: return false
        val properties = rawProviderToProperties(rp)
        return factory.isAuthenticated(properties, profileDir)
    }

    /** Offline, no network. */
    fun checkCredentialHealth(
        profile: ProfileInfo,
        configDir: Path,
        useVault: Boolean = true,
    ): CredentialHealth {
        val factory = ProviderRegistry.get(profile.type) ?: return CredentialHealth.Missing("Unknown provider type: ${profile.type}")
        // useVault = false for non-interactive callers: the vault may prompt, which a front-end cannot answer.
        val rp =
            try {
                ConfigSecrets.decode(
                    if (useVault && profileNeedsVaultedFields(profile)) mergeVaultCreds(profile) else profile.rawProvider,
                    profile.name,
                    baseConfigDir.resolve("config.toml"),
                )
            } catch (e: org.krost.unidrive.auth.CredentialLockedException) {
                // Sealed under the vault key and read locked: neither missing nor corrupt.
                return CredentialHealth.Warning(e.message ?: "a config.toml secret field is sealed; unlock the vault")
            }
        val properties = rawProviderToProperties(rp)
        return factory.checkCredentialHealth(properties, configDir)
    }

    /** Returns the base config directory (exposed for multi-provider status). */
    fun configBaseDir(): Path = baseConfigDir

    fun loadSyncConfig(): SyncConfig = SyncConfig.load(baseConfigDir.resolve("config.toml"), resolveCurrentProfile().name)

    fun providerConfigDir(): Path = baseConfigDir.resolve(resolveCurrentProfile().name)

    /** The per-profile lock in SYNC mode; on contention prints [lockContentionLines] and exits 1. */
    fun acquireProfileLock(): org.krost.unidrive.sync.ProcessLock {
        val lockFile = providerConfigDir().resolve(".lock")
        java.nio.file.Files.createDirectories(lockFile.parent)
        val lock = org.krost.unidrive.sync.ProcessLock(lockFile)
        if (!lock.tryLock(org.krost.unidrive.sync.ProcessLock.Mode.SYNC)) {
            val profile = resolveCurrentProfile()
            for (line in lockContentionLines(lock.readLiveHolderInfo(), profile.name, org.krost.unidrive.sync.ProcessLock.Mode.SYNC, Os.isWindows())) {
                System.err.println(line)
            }
            System.exit(1)
        }
        return lock
    }

    override fun run() {
        val profile = resolveCurrentProfile()
        val authenticated = isProviderAuthenticated()
        val alwaysAvailable = setOf("log", "profile", "vault", "migrate")
        val cmd = spec.commandLine()

        val help = cmd.helpFactory.create(spec, cmd.colorScheme)
        System.out.print(help.headerHeading())
        System.out.print(help.header())
        System.out.print(help.synopsisHeading())
        System.out.print(help.synopsis(0))
        System.out.print(help.descriptionHeading())
        System.out.print(help.description())
        System.out.print(help.optionListHeading())
        System.out.print(help.optionList())

        System.out.println("Commands:")
        for ((name, sub) in cmd.subcommands) {
            val desc =
                sub.commandSpec
                    .usageMessage()
                    .description()
                    .firstOrNull() ?: ""
            val shouldDim =
                when {
                    name in alwaysAvailable -> false
                    name == "auth" -> authenticated // dim auth when already done
                    name == "logout" -> !authenticated // dim logout when not authed
                    else -> !authenticated
                }
            if (shouldDim) {
                println(AnsiHelper.dim("  %-8s %s".format(name, desc)))
            } else {
                println("  ${AnsiHelper.bold("%-8s".format(name))} $desc")
            }
        }

        if (!authenticated) {
            println()
            println("Tip: run 'unidrive -p ${profile.name} auth' first to authenticate.")
        }
    }
}

/** Profiles whose type (by default their name, as in [SyncConfig.resolveProfile]) matches [typeQuery]. */
internal fun profilesOfType(
    typeQuery: String,
    raw: RawSyncConfig,
): List<String> {
    val q = typeQuery.lowercase()
    return raw.providers.entries
        .filter { (name, section) ->
            val type = (section.type ?: name).lowercase()
            type == q
        }.map { it.key }
}

/** The only profile of the given type; null on zero, several or an unknown type. */
internal fun tryResolveByType(
    typeQuery: String,
    raw: RawSyncConfig,
): ProfileInfo? {
    val knownLower = SyncConfig.KNOWN_TYPES.map { it.lowercase() }.toSet()
    if (typeQuery.lowercase() !in knownLower) return null
    val matches = profilesOfType(typeQuery, raw)
    if (matches.size != 1) return null
    return SyncConfig.resolveProfile(matches.single(), raw)
}

/** Is the parent an MSIX-packaged app? Errs permissive: a false positive costs one hint line. */
internal fun looksLikeMsixParent(parentCommand: String?): Boolean {
    if (parentCommand.isNullOrBlank()) return false
    return listOf("WindowsApps", "Claude").any { parentCommand.contains(it, ignoreCase = true) }
}

/** POSIX `(dev, ino)`, or on Windows `fsutil file queryfileid`; null if neither works. */
internal fun ntfsFileId(configFile: Path): String? {
    if (!Files.exists(configFile)) return null
    val viaNio =
        try {
            Files
                .readAttributes(configFile, java.nio.file.attribute.BasicFileAttributes::class.java)
                .fileKey()
                ?.toString()
        } catch (_: Exception) {
            null
        }
    if (viaNio != null) return viaNio
    if (!Os.isWindows()) return null
    return try {
        val proc =
            childProcessBuilder(listOf("fsutil", "file", "queryfileid", configFile.toAbsolutePath().toString()))
                .redirectErrorStream(true)
                .start()
        val out =
            proc.inputStream
                .bufferedReader()
                .readText()
                .trim()
        if (!proc.waitFor(2, java.util.concurrent.TimeUnit.SECONDS)) {
            proc.destroyForcibly()
            null
        } else if (proc.exitValue() != 0 || out.isBlank()) {
            null
        } else {
            out
        }
    } catch (_: Exception) {
        null
    }
}

/** Pure renderer of the config-missing error; scripts grep the one-line form. */
internal fun renderConfigMissingMessage(
    configFile: Path,
    verbose: Boolean = false,
    parentProcessCommand: String? = null,
): String =
    buildString {
        appendLine(
            "Error: no Universal Drive config found. " +
                "Run 'unidrive profile add' or " +
                "'unidrive profile add --type <type> --name <name> --mode mount|mirror' " +
                "to create your first profile.",
        )
        appendLine("  Searched: $configFile")
        if (verbose) {
            val configExists = Files.exists(configFile)
            val configSize =
                if (configExists) {
                    try {
                        Files.size(configFile)
                    } catch (_: Exception) {
                        -1L
                    }
                } else {
                    -1L
                }
            appendLine()
            appendLine("[verbose] Diagnostic:")
            appendLine("  APPDATA env:  ${System.getenv("APPDATA") ?: "(unset)"}")
            appendLine("  HOME env:     ${System.getenv("HOME") ?: "(unset)"}")
            appendLine("  Files.exists: $configExists")
            appendLine("  Files.size:   $configSize")
            if (!configExists) {
                appendLine()
                appendLine(
                    "No config.toml at that path. Create one via " +
                        "'unidrive profile add --type <type> --name <name> --mode mount|mirror',",
                )
                appendLine("or copy docs/config-schema/config.example.toml to the path above.")
            } else if (configSize == 0L) {
                appendLine()
                appendLine("config.toml exists but is empty.")
            } else {
                appendLine()
                appendLine("config.toml is visible to this process but parsed as empty.")
                appendLine("If you believe the file has content, this shell/launcher may be imposing a")
                appendLine("filtered filesystem view over %APPDATA% (known: Store-packaged PowerShell,")
                appendLine("some launcher sandboxes). Try running from cmd.exe, PowerShell 5.1")
                appendLine("(powershell.exe), or an MSI-installed PowerShell 7 (pwsh.exe).")
            }
        }
        // MSIX sandbox hint, also without -v: whoever hit it needs the workaround.
        if (looksLikeMsixParent(parentProcessCommand)) {
            val fileId = ntfsFileId(configFile) ?: "(unavailable — file may not exist at this path view)"
            appendLine()
            appendLine("Hint: this process is an MSIX-packaged-app child (Claude Desktop / similar).")
            appendLine("wcifs virtualization may be redirecting %APPDATA% reads to a sandbox-private")
            appendLine("copy, so the file a sibling native shell sees at this path may differ from")
            appendLine("what we see here. Workaround:")
            appendLine("  1. Pass `-c <non-virtualized-path>`, e.g. `-c C:\\Users\\<you>\\.unidrive`.")
            appendLine("  2. Or set the UNIDRIVE_CONFIG_DIR env var to a path outside %APPDATA%.")
            appendLine("  3. Or move your config to %USERPROFILE%\\.config\\unidrive\\config.toml — it")
            appendLine("     wins over %APPDATA% when present (UD-407) and is outside the MSIX overlay.")
            appendLine("  Parent process: $parentProcessCommand")
            appendLine("  NTFS FileID at this path (compare against your native shell's view): $fileId")
        }
    }

/** One `Error:` line and exit 1; a [ConfigValueException] exits 78. */
internal val cliExecutionExceptionHandler =
    CommandLine.IExecutionExceptionHandler { ex, _, parseResult ->
        if (parseResult.jsonRequested()) {
            // A `--json` command always answers with one JSON object.
            val refusal =
                ex as? LifecycleError
                    ?: unreachableRefusal(ex)
                    ?: LifecycleError("internal_error", "unexpected failure: ${ex.javaClass.simpleName}")
            emitJson(lifecycleErrorJson(refusal))
            return@IExecutionExceptionHandler refusal.exitCode
        }
        System.err.println("Error: ${ex.message ?: ex.javaClass.simpleName}")
        if (ex is ConfigValueException) MountCommand.EX_CONFIG else 1
    }

fun main(rawArgs: Array<String>) {
    // Windows delivers arguments in the ANSI code page; recover them from the UTF-16 command line.
    val args = WindowsArgv.recover(rawArgs)
    // Before anything prints: redirected output must be UTF-8.
    CliEncoding.apply()
    if (printVersionFastPath(args, System.out)) exitProcess(0)
    org.slf4j.MDC.put("build", BuildInfo.COMMIT)
    stampLogProperty("build", BuildInfo.COMMIT)
    org.krost.unidrive.ClientVersion.announce(BuildInfo.versionString())
    // The version anchor of every captured log, with a WARN for a dirty build.
    val log = org.slf4j.LoggerFactory.getLogger("org.krost.unidrive.cli.Main")
    LogLevelPolicy.warnIfUnknown(log)
    log.info("unidrive {} starting (built {})", BuildInfo.versionString(), BuildInfo.BUILD_INSTANT)
    if (BuildInfo.DIRTY) {
        log.warn(
            "Build was made from a dirty git worktree (uncommitted changes). " +
                "Bug reports against this build cannot be reproduced from main.",
        )
    }
    val mainInstance = Main()
    val cmd = CommandLine(mainInstance)
    cmd.executionExceptionHandler = cliExecutionExceptionHandler
    cmd.executionStrategy = pinSqliteNativeDirStrategy(mainInstance)
    val services =
        org.krost.unidrive.cli.ext.internal
            .CliServicesImpl(mainInstance)
    org.krost.unidrive.cli.ext.internal.CliExtensionLoader
        .loadInto(cmd, services)
    try {
        val exitCode = cmd.execute(*args)
        forceExitAfterGracePeriod(exitCode)
        System.exit(exitCode)
    } catch (e: Exception) {
        System.err.println("Error: ${e.message ?: e.javaClass.simpleName}")
        forceExitAfterGracePeriod(1)
        System.exit(1)
    }
}

/** The system property sqlite-jdbc extracts its native library under (it falls back to `java.io.tmpdir`). */
internal const val SQLITE_TMPDIR_PROPERTY = "org.sqlite.tmpdir"

/**
 * sqlite-jdbc copies its native library into `org.sqlite.tmpdir` in every JVM, lists that folder first, and
 * leaks a copy when the JVM is halted: in a crowded system temp dir that cost 13-19 s per start. Pins it to
 * `<config dir>/.sqlite-native` (the dot keeps it apart from profile folders; beside the jar is read-only under
 * MSIX). An operator's own `-Dorg.sqlite.tmpdir` wins.
 */
internal fun pinSqliteNativeDir(configDir: Path) {
    if (System.getProperty(SQLITE_TMPDIR_PROPERTY) != null) return
    val dir = configDir.resolve(".sqlite-native").toAbsolutePath()
    try {
        Files.createDirectories(dir)
    } catch (_: Exception) {
        return
    }
    if (!Files.isWritable(dir)) return
    System.setProperty(SQLITE_TMPDIR_PROPERTY, dir.toString())
}

/**
 * Backstop for worker threads we don't own (socket.io's dispatcher among them) that keep `System.exit` from
 * finishing: `Runtime.halt()` with the same exit code after a grace period.
 */
private fun forceExitAfterGracePeriod(exitCode: Int) {
    val watchdog =
        Thread({
            try {
                Thread.sleep(2000)
            } catch (_: InterruptedException) {
                // The JVM is already shutting down.
                return@Thread
            }
            Runtime.getRuntime().halt(exitCode)
        }, "unidrive-exit-watchdog")
    watchdog.isDaemon = true
    watchdog.start()
}

/** Names the profile and its type. */
internal fun configurationErrorLine(
    profileName: String,
    type: String,
    message: String,
): String = "Configuration error: profile '$profileName' ($type): $message"

/** One stderr line, then exit; [Nothing] lets a guard type-check. */
internal fun fatal(
    message: String,
    exitCode: Int = 1,
): Nothing {
    System.err.println(message)
    exitProcess(exitCode)
}
