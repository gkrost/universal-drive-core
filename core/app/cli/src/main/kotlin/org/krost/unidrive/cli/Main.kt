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
        // Git-style three-verb split — refresh = sync without byte
        // transfers; apply = drain pending transfers without re-fetching deltas.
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
// open so tests can drive a command against a fake provider by overriding [createProvider]
// (ShareCommandTest's authentication-order fake).
open class Main : Runnable {
    @Option(names = ["-c", "--config-dir"], description = ["Config directory path"])
    var configDir: String? = null

    // UD-252: no picocli-level defaultValue. When the user omits -p we resolve
    // the default via [SyncConfig.resolveDefaultProfile] in [resolveCurrentProfile]
    // so the CLI honours [general] default_profile from config.toml. The MCP jar
    // uses the same resolver, keeping the two invocation surfaces in lock-step.
    @Option(names = ["-p", "--provider"], description = ["Profile name or type. Without -p: [general] default_profile, else the only configured profile; several profiles need -p"])
    var provider: String? = null

    // UD-271: scope = INHERIT propagates -v / --verbose down to every subcommand
    // and sub-subcommand spec at picocli parse time. Pre-fix `unidrive auth -v`
    // and `unidrive relocate --from X -v` rejected the flag with a misleading
    // "Possible solutions: --version" hint that pointed users at a worse bug
    // (silent --version exit on subcommands). With INHERIT the same boolean
    // field receives the value regardless of where on the command line it
    // appears, so existing `parent.verbose` consumers (SyncCommand) keep working.
    @Option(
        names = ["-v", "--verbose"],
        description = ["Verbose output"],
        scope = CommandLine.ScopeType.INHERIT,
    )
    var verbose: Boolean = false

    @Spec
    lateinit var spec: CommandSpec

    // internal: the daemon-vault start resolution (issue#796) lives beside this class, in DaemonVaultStart.kt.
    internal val baseConfigDir: Path
        get() = configDirCache.get(configDir)

    // gkrost/unidrive-cli#1087: resolved once per --config-dir value; every credential check used to ask the environment and the disk.
    internal val configDirCache = ConfigDirCache { SyncConfig.defaultConfigDir(explicitOverride = it) }

    // @Volatile: the daemon reuses this instance across threads, so a cached value must publish safely.
    @Volatile
    private var _profile: ProfileInfo? = null

    @Volatile
    internal var vaultDataCache: Map<String, Map<String, String>>? = null

    /**
     * UD-213: clear the memoised profile + vault caches so the next call to
     * [resolveCurrentProfile] / [loadVaultData] re-parses against the current
     * [provider]. [org.krost.unidrive.cli.ext.internal.CliServicesImpl.withProfile]
     * is the primary caller; any future multi-profile-per-JVM code path must
     * invoke this on provider mutation or it will read stale data from the
     * first profile ever resolved in this JVM.
     */
    /** #845: set by a caller or test to force (true) or forbid (false) non-interactive mode; null derives it from `--json`. */
    internal var nonInteractive: Boolean? = null

    /** The passphrase chain's sources; a test replaces it to supply a fake console (see NonInteractive.kt). */
    internal var passphraseSourcesFactory: () -> PassphraseSources = { PassphraseSources() }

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
        // UD-242: unified config-missing wording. See `reportConfigMissing` — one line for
        // normal users, plus an 8-line diagnostic block gated behind -v/--verbose for
        // diagnosing MSIX sandboxing, broken symlinks, and similar filtered-FS issues
        // (originally UD-219 diagnostic scaffolding, now opt-in).
        if (raw.providers.isEmpty()) {
            reportConfigMissingAndExit(configFile)
        }
        val dupError = SyncConfig.detectRootIsolationConflicts(raw)
        if (dupError != null) {
            refuse("config_invalid", dupError, listOf("Error: $dupError"))
        }

        // No -p: [general] default_profile, else the only configured profile, else a refusal that
        // lists the configured profiles. Shared with the MCP jar and the lifecycle commands.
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
                // UD-237: when a bare name doesn't match, see if the user typed a
                // provider TYPE (e.g. `-p Internxt`) and there's exactly one
                // configured profile of that type — auto-select it + emit a
                // one-line "matched by type" notice so they know what happened.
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
        // UD-212: stamp the SLF4J MDC so every log line in this process carries the active
        // profile. `logback.xml` pulls this via `%X{profile:-*}`. For coroutines spawned under
        // runBlocking, the SyncCommand runBlocking wraps itself in MDCContext() to propagate
        // the MDC across dispatcher workers.
        MDC.put("profile", resolved.name)
        stampLogProperty("profile", resolved.name)
        return resolved
    }

    /**
     * archive#603 (U4, the hosting contract): the gate every mode-bound command runs right after
     * [resolveCurrentProfile], before any provider write or mutable startup recovery. A profile without
     * a `mode` is refused with one clear message (owner decision: no legacy support, nothing assumes a
     * legacy profile); a profile of the wrong mode is refused with what to run instead. A profile's
     * mode is fixed — the way to the other mode is a second profile (archive#564 defers a switch).
     *
     * Does not return on refusal — exits 78 ([MountCommand.EX_CONFIG], a config-shaped refusal).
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

    /**
     * The [requireProfileMode] gate for a command that serves BOTH modes (`daemon run`): only the
     * modeless case is refused, and the resolved mode comes back for the caller to pass on.
     */
    fun requireAnyProfileMode(
        profile: ProfileInfo,
        command: String,
    ): ProfileMode =
        profile.mode
            ?: fatal("Error: ${ProfileMode.modelessMessage(profile.name, command)}", MODE_REFUSAL_EXIT)

    /** Exit code of a hosting-contract refusal (archive#603): config-shaped, like [MountCommand.EX_CONFIG]. */
    val MODE_REFUSAL_EXIT: Int = 78


    /**
     * UD-242: unified "no Universal Drive config" error surface used by every subcommand that
     * requires a config.toml. Prints a single actionable line by default; `-v`/`--verbose`
     * appends the legacy 8-line diagnostic dump (APPDATA / HOME / Files.exists / Files.size
     * plus the MSIX-sandbox hint) that used to always print.
     *
     * Does not return — calls [System.exit] with code 1.
     */
    fun reportConfigMissingAndExit(configFile: Path): Nothing {
        // UD-235: query parent-process command so the renderer can surface the
        // MSIX-sandbox hint when the caller is a packaged-app child.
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
     * issue#796: true while this daemon's vault data is not available (a locked start, or after
     * `vault.lock`). Then [loadVaultData] throws [VaultLockedException] instead of exiting: a verb
     * handler asking for the vault must get a refusal, not a dead daemon. The daemon-vault start
     * resolution beside this class (DaemonVaultStart.kt) sets it.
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
                        // A daemon that locked itself (a start with no unlock source, or vault.lock)
                        // never exits from here: the caller is a verb handler, and the answer is the
                        // refusal of that verb, not the death of the daemon (issue#796).
                        throw VaultLockedException("the vault is locked; unlock it first (vault.unlock)")
                    } else {
                        // A daemon must not silently continue without vaulted credentials: that turns
                        // an operator configuration error into provider auth failures and restart loops.
                        // Exit 78 is already treated as a clean stop by the shipped systemd units.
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
        // issue#786: config secret fields are protected at rest; decode before anything — including the
        // vault fallback below — reads them. An undecodable protected value throws naming the field and
        // is never silently replaced by the vault's copy.
        // #859: a value sealed under the vault key decodes only once the vault is open and its key installed.
        // #1392: nothing of this profile comes out of the vault (the daemon start gate's verdict), so no
        // vault read and no overlay — a sealed field or a vaulted one keeps the read (profileNeedsVaultedFields).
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

    /**
     * [createProvider] for a lifecycle command's explicit target (logout's `--profile`): the same vault merge
     * and construction, resolved by name instead of `-p`/default, so `--profile work` signs out `work` even
     * when `-p` names (or defaults to) another profile. The name was resolved from the same config moments
     * before; an unknown one is a caller bug.
     */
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

    /**
     * The same message for a provider that could not be built (gkrost/unidrive-cli#455): [providerId] is the profile's type,
     * and its display name comes from the registry, so no second attempt to build the failing provider is needed.
     */
    fun handleAuthErrorForProfile(e: AuthenticationException) {
        val id = runCatching { resolveCurrentProfile().type }.getOrDefault("")
        handleAuthError(e, id, ProviderRegistry.get(id)?.metadata?.displayName ?: id)
    }

    private fun handleAuthError(
        e: AuthenticationException,
        providerId: String,
        displayName: String,
    ) {
        // The hint must name what `-p` accepts: the profile. It is always resolvable
        // here (the provider was built from it); fall back to the provider id rather
        // than fail an error path.
        val profileName = runCatching { resolveCurrentProfile().name }.getOrNull()
        System.err.print(renderAuthError(e, providerId, displayName, verbose, profileName))
        System.exit(1)
    }

    /**
     * Render the auth-error output to a string (no I/O, no exit) so it can be
     * unit-tested. Default (non-verbose) output is the two-line form the CLI has
     * always emitted; under `-v` it appends UD-210 cause details so operators
     * can tell "wrong password" from "host-key mismatch" from "missing
     * authorized_keys" without tailing a log or patching the CLI.
     */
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
            // The hint names the profile (what `-p` accepts), not the provider id:
            // `unidrive -p onedrive auth` re-authenticates the wrong or no profile
            // when the configured profile is e.g. onedrive_test.
            appendLine("Run: unidrive -p ${profileName ?: providerId} auth")
            if (verbose) {
                appendLine("Cause: ${e.message}")
                val cause = e.cause
                if (cause != null) {
                    appendLine("Root cause: ${cause.javaClass.name}: ${cause.message}")
                }
            }
        }

    /**
     * Checks whether the current provider is likely authenticated, without
     * throwing or performing network calls.
     * - Token-based (onedrive): token file exists
     * - Env-var / config-based (s3, sftp, webdav): required fields present
     * - External config (rclone): rclone remote configured
     */
    fun isProviderAuthenticated(): Boolean {
        val profile = resolveCurrentProfile()
        val profileDir = baseConfigDir.resolve(profile.name)
        // issue#786: the factory's isAuthenticated check needs the real values, not the at-rest references.
        val rp = ConfigSecrets.decode(profile.rawProvider, profile.name, baseConfigDir.resolve("config.toml"))

        val factory = ProviderRegistry.get(profile.type) ?: return false
        val properties = rawProviderToProperties(rp)
        return factory.isAuthenticated(properties, profileDir)
    }

    /**
     * Offline credential health check for a given profile — no network calls.
     * Delegates to the provider factory's [ProviderFactory.checkCredentialHealth].
     */
    fun checkCredentialHealth(
        profile: ProfileInfo,
        configDir: Path,
        useVault: Boolean = true,
    ): CredentialHealth {
        val factory = ProviderRegistry.get(profile.type) ?: return CredentialHealth.Missing("Unknown provider type: ${profile.type}")
        // useVault = false is the non-interactive callers' (`profile list --json`): reading the vault
        // may prompt for a passphrase on a terminal, which a front-end cannot answer.
        val rp =
            try {
                ConfigSecrets.decode(
                    if (useVault && profileNeedsVaultedFields(profile)) mergeVaultCreds(profile) else profile.rawProvider,
                    profile.name,
                    baseConfigDir.resolve("config.toml"),
                )
            } catch (e: org.krost.unidrive.auth.CredentialLockedException) {
                // #859: a secret field sealed under the vault key, read locked: neither missing nor corrupt.
                return CredentialHealth.Warning(e.message ?: "a config.toml secret field is sealed; unlock the vault")
            }
        val properties = rawProviderToProperties(rp)
        return factory.checkCredentialHealth(properties, configDir)
    }

    /** Returns the base config directory (exposed for multi-provider status). */
    fun configBaseDir(): Path = baseConfigDir

    fun loadSyncConfig(): SyncConfig = SyncConfig.load(baseConfigDir.resolve("config.toml"), resolveCurrentProfile().name)

    fun providerConfigDir(): Path = baseConfigDir.resolve(resolveCurrentProfile().name)

    /**
     * Acquire the per-profile process lock in SYNC mode. Returns the lock on
     * success. If another Universal Drive process holds the lock, prints [lockContentionLines]
     * and exits with code 1.
     */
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

        // Print standard PicoCLI help header (synopsis + options)
        val help = cmd.helpFactory.create(spec, cmd.colorScheme)
        System.out.print(help.headerHeading())
        System.out.print(help.header())
        System.out.print(help.synopsisHeading())
        System.out.print(help.synopsis(0))
        System.out.print(help.descriptionHeading())
        System.out.print(help.description())
        System.out.print(help.optionListHeading())
        System.out.print(help.optionList())

        // Print subcommands with context-aware dimming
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

/**
 * UD-242: pure (no I/O, no exit) renderer for the config-missing error. Factored
 * out so unit tests can assert on the wording without trapping System.exit or
 * redirecting stderr. The single-line default form is what scripts grep for;
 * the verbose block is what operators paste into a bug report when diagnosing
 * MSIX sandboxing or a filtered FS view.
 */

/**
 * UD-237: list profile names whose declared (or inferred) provider type matches
 * [typeQuery] case-insensitively. Section type defaults to the profile name when
 * `[providers.<name>] type = "..."` is omitted, mirroring [SyncConfig.resolveProfile].
 */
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

/**
 * UD-237: when `-p <value>` doesn't match a profile name, see if it matches a known
 * provider type (case-insensitive) AND exactly one profile of that type is configured.
 * Returns the auto-resolved [ProfileInfo] in that single-match case; null otherwise
 * (zero matches, multiple matches, or unknown type — caller falls through to the
 * existing error-list path with an extra hint when multiple).
 */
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

/**
 * UD-235: heuristic — does this process command path look like an MSIX-packaged-app
 * parent? `WindowsApps` is the install root for every Store / MSIX app; `Claude` is
 * the known offender this ticket was filed for. Substring + case-insensitive on
 * purpose so we catch packaged-PowerShell launchers and similar variants. False
 * positives only cost one extra hint line; false negatives leave the user without
 * the diagnostic, so err permissive.
 */
internal fun looksLikeMsixParent(parentCommand: String?): Boolean {
    if (parentCommand.isNullOrBlank()) return false
    return listOf("WindowsApps", "Claude").any { parentCommand.contains(it, ignoreCase = true) }
}

/**
 * UD-235: best-effort NTFS file-id lookup for comparing this process's view of a path
 * against a sibling native shell's view. Java's [java.nio.file.attribute.BasicFileAttributes.fileKey]
 * returns the POSIX `(dev, ino)` tuple on Unix but is `null` on the default Windows
 * FileSystemProvider. On Windows we fall back to `fsutil file queryfileid` — the same
 * tool documented in `project_msix_sandbox.md` as the canonical comparison. Returns
 * null if both sources fail.
 */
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
        // UD-235: MSIX sandbox hint. Emitted regardless of -v because the user
        // who hit this needs the workaround immediately; the verbose gate only
        // governs the generic filesystem-state block above.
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

/**
 * What `main` does with an exception a command throws: one `Error:` line, exit 1; a config value the schema
 * refuses ([ConfigValueException]) exits 78 like every other configuration problem.
 */
internal val cliExecutionExceptionHandler =
    CommandLine.IExecutionExceptionHandler { ex, _, parseResult ->
        if (parseResult.jsonRequested()) {
            // #845: a `--json` command always answers with one JSON object, whatever escaped it.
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
    // archive#487: on Windows the arguments arrive in the ANSI code page; read them back from the UTF-16 command line.
    val args = WindowsArgv.recover(rawArgs)
    // archive#391: choose stdout/stderr charsets before anything prints (redirected output must be UTF-8).
    CliEncoding.apply()
    if (printVersionFastPath(args, System.out)) exitProcess(0)
    org.slf4j.MDC.put("build", BuildInfo.COMMIT)
    stampLogProperty("build", BuildInfo.COMMIT)
    org.krost.unidrive.ClientVersion.announce(BuildInfo.versionString())
    // UD-733: startup banner gives every captured log a version anchor at
    // line 1 — operators reading `unidrive.log` see the build SHA without
    // having to resolve the per-line MDC `[c1dfdf7]` prefix back to a git
    // commit. WARN if the build was made from a dirty worktree so users
    // don't file bug reports against transient WIP state.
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
 * gkrost/unidrive-cli#706: sqlite-jdbc copies its native library into `org.sqlite.tmpdir` in every JVM that opens a
 * state.db, lists that folder first to clean up older copies, and leaves a copy behind whenever the JVM is halted. In
 * the system temp dir (one machine had 1.25 million entries and 332 leaked copies) that listing cost 13-19 s per start.
 * Pins the folder to `<config dir>/.sqlite-native`, which every unidrive process of this config shares and which stays
 * small; the dot keeps it apart from profile folders, whose names cannot start with one. The folder beside the jar is
 * not used: it is read-only under MSIX. An operator's own `-Dorg.sqlite.tmpdir` wins; a folder that cannot be made
 * leaves the driver's default.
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
 * Schedule a fallback `Runtime.halt()` after a grace period. Backstop for
 * non-daemon worker threads we don't own (socket.io v2.1.2's engine.io
 * dispatcher among them) that prevent `System.exit` from finishing cleanly.
 * On a healthy run the JVM exits within milliseconds of the System.exit
 * call below this watchdog and the halt is a no-op against an already-dead
 * process. On the failure mode the user was hitting — sync completes, JVM
 * camps for minutes with the WS thread still alive — the halt forces the
 * prompt back so a `unidrive sync` invocation doesn't feel like the app
 * crashed.
 *
 * 2 s is enough headroom for the normal close() sequence (HTTP client
 * shutdown, db.close, IPC socket teardown) on a hot path and short enough
 * that an interactive user doesn't notice. Halt code mirrors the requested
 * exit code so scripts wrapping `unidrive sync` see the right status.
 */
private fun forceExitAfterGracePeriod(exitCode: Int) {
    val watchdog =
        Thread({
            try {
                Thread.sleep(2000)
            } catch (_: InterruptedException) {
                // Normal exit ran fast and the JVM is shutting down — let it.
                return@Thread
            }
            // If we got here the normal shutdown is taking too long. Force.
            Runtime.getRuntime().halt(exitCode)
        }, "unidrive-exit-watchdog")
    watchdog.isDaemon = true
    watchdog.start()
}

/** The "Configuration error" line, naming the profile and its type so the user can tell which one failed. */
internal fun configurationErrorLine(
    profileName: String,
    type: String,
    message: String,
): String = "Configuration error: profile '$profileName' ($type): $message"

/** One refusal line on stderr, then exit — the [Nothing] return lets a guard's exit path type-check without `!!` or a dead throw. */
internal fun fatal(
    message: String,
    exitCode: Int = 1,
): Nothing {
    System.err.println(message)
    exitProcess(exitCode)
}
