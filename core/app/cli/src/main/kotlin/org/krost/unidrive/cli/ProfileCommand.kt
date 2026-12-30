package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.AccountName
import org.krost.unidrive.ProviderMetadata
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.generateProfileToml
import org.krost.unidrive.sync.isProfileAuthenticated
import org.krost.unidrive.sync.isReservedProfileName
import org.krost.unidrive.sync.isValidProfileName
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Callable

@Command(
    name = "profile",
    description = ["Manage provider profiles"],
    mixinStandardHelpOptions = true,
    subcommands = [
        ProfileAddCommand::class,
        ProfileDefaultCommand::class,
        ProfileListCommand::class,
        ProfileRemoveCommand::class,
        ProfileResetStateCommand::class,
        ProfileSetCommand::class,
    ],
)
class ProfileCommand : Runnable {
    @ParentCommand
    lateinit var parent: Main

    override fun run() {
        println("Usage: unidrive profile <add|list|set|default|remove|reset-state>")
    }
}

// ── profile add ──────────────────────────────────────────────────────────────

/**
 * The "no account yet?" lines the wizard prints for a provider that carries an affiliate link (Internxt's referral link);
 * empty for the others. Only the create path (`profile add`) asks for it, so a re-auth of an existing profile stays silent.
 */
internal fun newAccountHint(metadata: ProviderMetadata?): List<String> {
    val url = metadata?.affiliateUrl ?: return emptyList()
    return listOf("No ${metadata.displayName} account yet? Creating one through this link supports the project:", "  $url")
}

@Command(
    name = "add",
    description = [
        "Add a new provider profile: the interactive wizard, or with --type a non-interactive creation " +
            "(no console, no prompt, no daemon; credentials never come from arguments).",
    ],
    mixinStandardHelpOptions = true,
)
class ProfileAddCommand : Callable<Int> {
    @ParentCommand
    lateinit var profileCmd: ProfileCommand

    @Option(names = ["--type"], description = ["Provider type; selects the non-interactive creation"])
    var type: String? = null

    @Option(names = ["--name"], description = ["Profile name, the immutable id (default: the type)"])
    var nameOption: String? = null

    @Option(names = ["--mode"], description = ["mount or mirror, fixed after creation (required with --type)"])
    var modeOption: String? = null

    @Option(names = ["--sync-root"], description = ["Sync root of a mirror profile (default: the provider's)"])
    var syncRootOption: String? = null

    @Option(names = ["--label"], description = ["Free display text (the name stays the id)"])
    var labelOption: String? = null

    @Option(
        names = ["--option"],
        description = ["key=value for a non-secret setting of the provider type (repeatable); secrets are refused"],
    )
    var options: MutableList<String> = mutableListOf()

    @Option(names = ["--make-default"], description = ["Make the new profile the default profile"])
    var makeDefault: Boolean = false

    @Option(
        names = ["--secret-stdin"],
        description = ["Read the one required secret from the first line of standard input (never from an argument)"],
    )
    var secretStdin: Boolean = false

    @Option(names = ["--json"], description = ["Print the result (or the refusal) as one JSON object on stdout"])
    var json: Boolean = false

    override fun call(): Int {
        if (type == null && !json) return run()
        val main = profileCmd.parent
        return try {
            val t = type ?: throw LifecycleError("missing_type", "--type is required for a non-interactive creation")
            // #1175: with sealing on, a secret is written sealed at once; the vault is opened only when there is one.
            val opening = if (writesConfigSecret(secretStdin, options)) main.openVaultForSealing() else null
            val result =
                ProfileCreator.create(
                    main.configBaseDir(),
                    NewProfile(t, nameOption, modeOption, syncRootOption, labelOption, options, makeDefault, secretStdin),
                ).withProtectionNotes(main.configBaseDir().resolve("config.toml"), main.sealingExpected(), opening)
            val added = nameOption?.takeIf { it.isNotBlank() } ?: t
            // #1458: a warning, never a refusal; known here only when the profile folder kept an earlier sign-in. With
            // --json it is one more entry of the reply's `warnings`, the way the protection notes travel.
            if (json) {
                emitJson(withSharedAccountWarning(main.configBaseDir(), added, result))
            } else {
                println("Profile '$added' added.")
                printProtectionNotes(result)
                warnSharedAccount(main.configBaseDir(), added)
            }
            0
        } catch (e: LifecycleError) {
            if (json) emitJson(lifecycleErrorJson(e)) else System.err.println("Error: ${e.message}")
            1
        }
    }

    // Test seam (#845): the console the interactive wizard reads; a test drives the command path with a scripted one.
    internal var consoleSource: () -> WizardConsole? = { System.console()?.asWizardConsole() }

    private fun run(): Int {
        val console = consoleSource()
        if (console == null) {
            System.err.println("Error: 'profile add' requires an interactive terminal.")
            System.exit(1)
            return 1
        }

        val main = profileCmd.parent
        val configPath = main.configBaseDir().resolve("config.toml")

        // Step 1: Pick provider type
        val types = SyncConfig.KNOWN_TYPES.toList().sorted()
        println("Select provider type:")
        types.forEachIndexed { i, t -> println("  ${i + 1}) $t") }
        print("Choice [1-${types.size}]: ")
        val choice = console.readLine()?.trim()?.toIntOrNull()
        if (choice == null || choice !in 1..types.size) fatal("Invalid choice.")
        val type = types[choice - 1]
        val accountHint = newAccountHint(org.krost.unidrive.ProviderRegistry.getMetadata(type))
        if (accountHint.isNotEmpty()) {
            println()
            accountHint.forEach { println(it) }
            println()
        }

        // Step 2: Profile name
        print("Profile name [$type]: ")
        val nameInput = console.readLine()?.trim()
        val name = if (nameInput.isNullOrBlank()) type else nameInput

        // Validate profile name is a valid TOML bare key (no dots, spaces, brackets)
        if (isReservedProfileName(name)) {
            System.err.println("Error: Profile name '$name' is a reserved Windows device name.")
            System.exit(1)
        }
        if (!isValidProfileName(name)) {
            System.err.println("Error: Profile name '$name' is invalid.")
            System.err.println("Use only letters, digits, hyphens, and underscores.")
            System.exit(1)
        }

        // Validate no duplicate profile name
        val raw =
            if (Files.exists(configPath)) {
                SyncConfig.parseRaw(Files.readString(configPath), configPath.toString())
            } else {
                SyncConfig.parseRaw("[general]\n")
            }
        if (raw.providers.keys.any { it.equals(name, ignoreCase = true) }) {
            System.err.println("Error: Profile '$name' already exists.")
            System.exit(1)
        }

        // Step 3: Mode (archive#603, archive#646) — chosen before the sync-root question, because the mode
        // decides whether that question exists at all. Fixed after creation; there is no
        // default: nothing may assume a legacy profile, and a profile without a mode is
        // refused by every command.
        val mode = promptProfileMode(console)

        // Step 4: Sync root (archive#646). A mount profile works on the client-chosen mount root, so
        // it is not asked and gets a private folder under its own profile directory instead.
        // A mirror profile keeps the question, but the suggestion never lands on the official
        // Internxt Desktop client's folders (~\Internxt, ~\InternxtDrive*) — the owner
        // reserves those for that client.
        val syncRoot =
            when (mode) {
                org.krost.unidrive.sync.ProfileMode.MOUNT -> main.configBaseDir().resolve(name).resolve("sync-root").toString()
                org.krost.unidrive.sync.ProfileMode.MIRROR -> promptMirrorSyncRoot(console, type)
            }

        // Validate no duplicate sync root
        val dupCheck =
            SyncConfig.detectRootIsolationConflicts(
                raw.copy(
                    providers =
                        raw.providers + (
                            name to
                                org.krost.unidrive.sync.RawProvider(
                                    type = type,
                                    mode = mode.wireName,
                                    sync_root = syncRoot,
                                )
                        ),
                ),
            )
        if (dupCheck != null) {
            System.err.println("Error: $dupCheck")
            System.exit(1)
        }

        // Step 5: Credential prompts per type — driven by SPI capability
        val creds = mutableMapOf<String, String>()
        val factory =
            org.krost.unidrive.ProviderRegistry
                .get(type)
                ?: error("ProviderRegistry returned null for type=$type after resolveId; impossible state.")
        for (prompt in factory.credentialPrompts()) {
            val default = prompt.default
            val value =
                when {
                    prompt.isMasked -> String(console.readPassword("${prompt.label}: ") ?: charArrayOf())
                    default != null -> promptOptional(console, prompt.label, default)
                    prompt.required -> promptRequired(console, prompt.label)
                    else -> promptOptional(console, prompt.label, "")
                }
            if (prompt.required && value.isBlank()) {
                System.err.println("Error: ${prompt.label} is required.")
                System.exit(1)
            }
            // Don't write empty optional values into config
            if (value.isNotBlank()) {
                creds[prompt.key] = value
            }
        }
        exitOnPreflightRefusal(factory, creds)

        // Step 6: Generate TOML, then re-read and revalidate under the shared config lock.
        val toml = generateProfileToml(type, name, syncRoot, creds, mode)
        val wantsDefault =
            if (raw.general.default_profile.isNullOrBlank()) {
                print("Make '${name}' the default profile? [Y/n]: ")
                val answer = console.readLine()?.trim()?.lowercase()
                answer == null || answer.isEmpty() || answer == "y" || answer == "yes"
            } else {
                false
            }
        val writeResult = writeInteractiveProfile(configPath, name, type, mode, syncRoot, toml, wantsDefault)
        val refusal = interactiveWriteRefusal(writeResult)
        if (refusal != null) {
            System.err.println("Error: $refusal")
            return 1
        }

        println()
        println("Profile '${AnsiHelper.bold(name)}' added.")
        println("  Config: $configPath")
        if (factory.supportsInteractiveAuth()) {
            println("  Next: run ${AnsiHelper.bold("unidrive -p $name auth")}")
        }

        if (writeResult == "default") println("  Default: ${AnsiHelper.bold(name)}")
        return 0
    }

    private fun writeInteractiveProfile(
        configPath: Path,
        name: String,
        type: String,
        mode: org.krost.unidrive.sync.ProfileMode,
        syncRoot: String,
        toml: String,
        wantsDefault: Boolean,
    ): String? =
        ConfigFileTransaction.withLock(configPath) {
            val latestText = if (Files.exists(configPath)) Files.readString(configPath) else "[general]\n\n"
            val latest =
                try {
                    SyncConfig.parseRaw(latestText, configPath.toString())
                } catch (_: Exception) {
                    System.err.println("Error: config.toml could not be parsed.")
                    return@withLock null
                }
            if (latest.providers.keys.any { it.equals(name, ignoreCase = true) }) {
                return@withLock "Profile '$name' already exists."
            }
            val latestConflict =
                SyncConfig.detectRootIsolationConflicts(
                    latest.copy(
                        providers =
                            latest.providers + (
                                name to
                                    org.krost.unidrive.sync.RawProvider(
                                        type = type,
                                        mode = mode.wireName,
                                        sync_root = syncRoot,
                                    )
                            ),
                    ),
                )
            if (latestConflict != null) return@withLock latestConflict

            val defaultNowMissing = latest.general.default_profile.isNullOrBlank()
            val anchored =
                if (wantsDefault && defaultNowMissing && latestText.lineSequence().none { it.trim() == "[general]" }) {
                    "[general]\n\n$latestText"
                } else {
                    latestText
                }
            var updated = anchored.trimEnd('\n') + "\n\n" + toml
            val makeDefault = wantsDefault && defaultNowMissing
            if (makeDefault) updated = org.krost.unidrive.sync.setDefaultProfile(updated, name)
            // #1175: the wizard's secret is written sealed at once with sealing on; its protection is said on stderr.
            val opening = if (tomlSetsSecret(toml)) profileCmd.parent.openVaultForSealing() else null
            ConfigFileTransaction.writeAtomically(configPath, updated)
            if (opening != null) {
                configSecretNotes(configPath, name, profileCmd.parent.sealingExpected(), opening).forEach { System.err.println("Note: $it") }
            }
            // #1458: a warning, never a refusal; known here only when the profile folder kept an earlier sign-in.
            warnSharedAccount(configPath.parent, name)
            if (makeDefault) "default" else "added"
        }

    // The same refusals as `profile add --json`: a value the config could not read back is never written.
    private fun exitOnPreflightRefusal(
        factory: org.krost.unidrive.ProviderFactory,
        creds: Map<String, String>,
    ) {
        val refusal = factory.preflightAdd(creds) ?: return
        System.err.println("Error: ${refusal.message}")
        System.exit(1)
    }

    private fun promptRequired(
        console: WizardConsole,
        label: String,
    ): String {
        print("$label: ")
        val value = console.readLine()?.trim()
        if (value.isNullOrBlank()) fatal("Error: $label is required.")
        return value
    }

    /**
     * The mode prompt of profile creation (archive#603): a required choice between the two modes, with what
     * each means. A blank answer is refused — there is no default to assume.
     */
    private fun promptProfileMode(console: WizardConsole): org.krost.unidrive.sync.ProfileMode {
        println("Mode (fixed after creation, #603):")
        println("  1) mount  — the drive as a filesystem (Explorer/FUSE; uploads from the engine's cache)")
        println("  2) mirror — bidirectional folder sync over a sync_root")
        while (true) {
            print("Choice [1-2]: ")
            when (console.readLine()?.trim()) {
                "1" -> return org.krost.unidrive.sync.ProfileMode.MOUNT
                "2" -> return org.krost.unidrive.sync.ProfileMode.MIRROR
                null, "" -> System.err.println("Error: the mode is required; pick 1 (mount) or 2 (mirror).")
                else -> System.err.println("Invalid choice — enter 1 (mount) or 2 (mirror).")
            }
        }
    }

    private fun promptOptional(
        console: WizardConsole,
        label: String,
        default: String,
    ): String {
        print("$label [$default]: ")
        val value = console.readLine()?.trim()
        return if (value.isNullOrBlank()) default else value
    }

    /**
     * archive#646: the sync-root question for a mirror profile. The suggestion is the canonical
     * default for the provider — except when that is one of the official Internxt Desktop
     * client's folders (~\Internxt, ~\InternxtDrive*): the owner reserves those for that
     * client, so the suggestion moves aside (~\InternxtSync). A root the user types anyway
     * draws a warning, not a refusal — it is their machine; the point is that accepting the
     * default must not silently aim a unidrive profile at the other client's folder.
     */
    private fun promptMirrorSyncRoot(
        console: WizardConsole,
        type: String,
    ): String {
        val defaultRoot = mirrorSyncRootDefault(type)
        print("Sync root [$defaultRoot]: ")
        val rootInput = console.readLine()?.trim()
        val syncRoot = if (rootInput.isNullOrBlank()) defaultRoot else rootInput
        if (isOfficialInternxtClientFolder(java.nio.file.Path.of(syncRoot).fileName.toString())) {
            println("Warning: '$syncRoot' is the official Internxt Desktop client's folder — the two clients will fight over it.")
        }
        return syncRoot
    }
}

/**
 * archive#646: the folder names the official Internxt Desktop client uses for its sync root — the
 * sync root itself and the Drive-named variants. File-scope so the prompt and the tests share
 * one predicate.
 */
/** unidrive-cli#387: why a profile's `auth` (see [ProfileCommand]) is not `ok`; null when it is. */
internal fun authReasonOf(auth: String): String? =
    when (auth) {
        "none" -> "no_credentials"
        "expired" -> "expired"
        else -> null
    }

internal fun isOfficialInternxtClientFolder(fileName: String): Boolean =
    fileName.equals("Internxt", ignoreCase = true) || fileName.startsWith("InternxtDrive", ignoreCase = true)

// ── profile list ─────────────────────────────────────────────────────────────

@Command(name = "list", description = ["List configured profiles"], mixinStandardHelpOptions = true)
class ProfileListCommand : Callable<Int> {
    @ParentCommand
    lateinit var profileCmd: ProfileCommand

    @Option(
        names = ["--json"],
        description = [
            "Print the profiles as one JSON object: {\"default_profile\":...,\"profiles\":[{name, type, mode, label, " +
                "sync_root (mount_root instead for a mount profile), sync_path, hydration_cache_max_bytes, daemon_poll_seconds, honor_gitignore, ignore_rules, " +
                "trash_folder_name, backups_folder_name, show_backups, shared_folder_name, shared_view, recents_folder_name, recents_view, recents_limit, favorites_folder_name, favorites_view, authority_url, application_id, xtra_algorithm_stored, xtra_name_encryption, " +
                "xtra_name_encryption_acknowledged, xtra_name_encryption_available, xtra_name_disclaimer_version, " +
                "require_presence (the profile's own value), require_presence_effective (own, else [general], else off), " +
                "max_concurrent_transfers, max_concurrent_transfers_effective (what runs), max_concurrent_transfers_cap (the provider's audited cap), " +
                "max_download_kbps, max_download_kbps_effective, max_upload_kbps, max_upload_kbps_effective (own, else [general], else [general].max_bandwidth_kbps; 0 = no cap), " +
                "verify_integrity, verify_integrity_effective (own, else [general], else off), auth}]}. " +
                "Read-only; unknown values are null, never a made-up default (honor_gitignore, ignore_rules and " +
                "shared_view, recents_view, recents_limit and favorites_view report their effective default, false, [], true, true, 50 and true, when unset).",
        ],
    )
    var json: Boolean = false

    override fun call(): Int {
        val main = profileCmd.parent
        val configPath = main.configBaseDir().resolve("config.toml")
        val raw =
            try {
                if (Files.exists(configPath)) {
                    SyncConfig.parseRaw(Files.readString(configPath), configPath.toString())
                } else {
                    SyncConfig.parseRaw("[general]\n")
                }
            } catch (e: Exception) {
                if (!json) throw e
                // The parser's message can quote the offending config line, which may hold a credential.
                printJson(errorJson(ProfileCommandError("config_invalid", "config.toml could not be parsed")))
                return 1
            }
        if (json) {
            printJson(profilesJson(main, raw))
            return 0
        }

        if (raw.providers.isEmpty()) {
            println("No profiles configured.")
            println("Add one with: unidrive profile add")
            return 0
        }

        println("%-20s %-10s %-7s %-30s %s".format("PROFILE", "TYPE", "MODE", "ROOT", "AUTH"))
        println(GlyphRenderer.boxHorizontal().repeat(83))
        val dash = GlyphRenderer.dash()
        for ((name, rp) in raw.providers.toSortedMap()) {
            val type = rp.type ?: name
            val syncRoot = listedRoot(name, raw, rp, type)
            val authLabel =
                when (authState(main, name, rp)) {
                    "ok" -> AnsiHelper.green(GlyphRenderer.tick())
                    "expired" -> AnsiHelper.yellow("${GlyphRenderer.warn()} expired")
                    // unidrive-cli#387: say where the engine looked, not a bare dash.
                    "none" -> AnsiHelper.yellow("${GlyphRenderer.warn()} no credentials in ${main.configBaseDir().resolve(name)}")
                    else -> AnsiHelper.dim(dash)
                }
            println("%-20s %-10s %-7s %-30s %s".format(name, type, rp.mode ?: dash, syncRoot, authLabel))
        }
        return 0
    }

    /**
     * `ok` (credentials present and usable), `expired` (present but they need a re-auth: an expired
     * Internxt JWT is still a credentials.json) or `none` (no credentials on disk).
     */
    private fun authState(
        main: Main,
        name: String,
        rp: org.krost.unidrive.sync.RawProvider,
        useVault: Boolean = true,
    ): String {
        val baseDir = main.configBaseDir()
        val type = rp.type ?: name
        if (!isProfileAuthenticated(type, name, rp, baseDir)) return "none"
        val syncRoot = rp.sync_root ?: SyncConfig.defaultSyncRoot(type).toString()
        // A sync_root that is not a path on this system must not abort the whole listing (and with it
        // the JSON): the credential check looks at the profile folder, the root only fills the record.
        val rootPath = runCatching { Path.of(syncRoot) }.getOrElse { baseDir.resolve(name) }
        val health = main.checkCredentialHealth(ProfileInfo(name, type, rootPath, rp), baseDir.resolve(name), useVault)
        return if (credentialNeedsReauth(health)) "expired" else "ok"
    }

    private fun listedMode(rp: org.krost.unidrive.sync.RawProvider): ProfileMode? = runCatching { ProfileMode.fromConfig(rp.mode) }.getOrNull()

    private fun listedRoot(
        name: String,
        raw: org.krost.unidrive.sync.RawSyncConfig,
        rp: org.krost.unidrive.sync.RawProvider,
        type: String,
    ): String =
        runCatching { SyncConfig.resolveProfile(name, raw).syncRoot.toString() }
            .getOrElse { rp.sync_root ?: raw.general.sync_root ?: SyncConfig.defaultSyncRoot(type).toString() }

    private fun profilesJson(
        main: Main,
        raw: org.krost.unidrive.sync.RawSyncConfig,
    ): JsonObject =
        buildJsonObject {
            put("default_profile", raw.general.default_profile?.takeIf { it.isNotBlank() })
            put(
                "profiles",
                JsonArray(
                    raw.providers.toSortedMap().map { (name, rp) ->
                        val type = rp.type ?: name
                        buildJsonObject {
                            put("name", name)
                            put("type", type)
                            // Absent stays absent: a modeless profile is reported as such, never defaulted.
                            put("mode", rp.mode)
                            val root = listedRoot(name, raw, rp, type)
                            // #1413 (contract level 39): a mount profile's root under its mount name only; the TOML key stays sync_root.
                            put(if (listedMode(rp) == ProfileMode.MOUNT) "mount_root" else "sync_root", root)
                            for (spec in ProfileSettings.SPECS) put(spec.key, spec.read(rp))
                            // #1553: the policy the profile's daemon runs with (its own value, else [general]'s); null when
                            // either value is not one of the three, never a made-up one.
                            put(
                                "require_presence_effective",
                                runCatching {
                                    org.krost.unidrive.sync.PresencePolicy.effective(raw.general.require_presence, rp.require_presence, name).wire
                                }.getOrNull(),
                            )
                            putEffectiveSettings(raw.general, rp, type)
                            put("xtra_algorithm_stored", ProfileSettings.storedXtraAlgorithm(rp) != null)
                            // #1007: the accepted disclaimer version (null when none), whether this engine implements
                            // name encryption at all, and the version a turn-on must acknowledge now.
                            put(XtraNameEncryption.ACK_KEY, rp.xtra_name_encryption_acknowledged)
                            put("xtra_name_encryption_available", XtraNameEncryption.available)
                            put("xtra_name_disclaimer_version", XtraNameEncryption.DISCLAIMER_VERSION)
                            val auth = authState(main, name, rp, useVault = false)
                            put("auth", auth)
                            // unidrive-cli#387: why it is not "ok" and the profile folder the check looked in (additive; same reading as daemon.status auth).
                            put("auth_reason", authReasonOf(auth))
                            put("profile_dir", main.configBaseDir().resolve(name).toString())
                            // Kept at sign-in, read offline; null for a profile signed in before it was kept.
                            put("account", AccountName.read(main.configBaseDir().resolve(name)))
                        }
                    },
                ),
            )
        }
}

// ── profile remove ───────────────────────────────────────────────────────────

@Command(
    name = "remove",
    description = [
        "Remove a provider profile: its config section, its profile folder (state, credentials), its IPC tokens and socket. " +
            "Refuses while a daemon holds the profile (--stop asks it to stop first), and while a stopped profile still has " +
            "uploads on their way (--force-pending removes it anyway; failed uploads alone do not block). The local sync root or mount root is never deleted.",
    ],
    mixinStandardHelpOptions = true,
)
class ProfileRemoveCommand : Callable<Int> {
    @ParentCommand
    lateinit var profileCmd: ProfileCommand

    @Parameters(index = "0", description = ["Profile name to remove"])
    lateinit var name: String

    @Option(names = ["--keep-data"], description = ["Keep profile data (tokens, state.db)"])
    var keepData: Boolean = false

    @Option(names = ["-y", "--yes"], description = ["Skip confirmation prompt"])
    var yes: Boolean = false

    @Option(
        names = ["--stop"],
        description = ["Ask the profile's running daemon to stop over IPC first (waits a bounded time; never kills it)"],
    )
    var stop: Boolean = false

    @Option(
        names = ["--force-pending"],
        description = ["Remove a stopped profile even though uploads are still pending (refusal token uploads_pending)"],
    )
    var forcePending: Boolean = false

    @Option(
        names = ["--force-mount"],
        description = ["With --stop, stop the daemon even though a FUSE mount it serves is live (refusal token mount_live)"],
    )
    var forceMount: Boolean = false

    @Option(
        names = ["--json"],
        description = ["Print the result (or the refusal) as one JSON object on stdout; needs --yes, never prompts"],
    )
    var json: Boolean = false

    override fun call(): Int {
        val main = profileCmd.parent
        val configDir = main.configBaseDir()
        val configPath = configDir.resolve("config.toml")
        val authorize = {
            val params =
                buildJsonObject {
                    put("profile", name)
                    put("keep_data", keepData)
                    put("force_pending", forcePending)
                    put("force_mount", forceMount)
                }
            CliPresence.proofFor(configDir, { name }, "profile.remove", params)
            Unit
        }

        if (json) {
            return try {
                if (!yes) throw LifecycleError("confirmation_required", "--yes is required with --json; the command never prompts")
                val result = ProfileRemover.remove(configDir, name, keepData, stop, forcePending, guard = RemoveGuard(forceMount, authorize)) ?: error("no confirmation was asked")
                emitJson(result.json)
                0
            } catch (e: LifecycleError) {
                emitJson(lifecycleErrorJson(e))
                1
            }
        }

        if (!Files.exists(configPath)) {
            main.reportConfigMissingAndExit(configPath)
        }
        val raw = SyncConfig.parseRaw(Files.readString(configPath), configPath.toString())
        if (name !in raw.providers) {
            System.err.println("Error: Profile '$name' not found.")
            System.err.println("Configured: ${raw.providers.keys.joinToString(", ")}")
            return 1
        }
        if (!yes && System.console() == null) {
            System.err.println("Error: interactive terminal required for confirmation. Use -y to skip.")
            return 1
        }

        val result =
            try {
                ProfileRemover.remove(configDir, name, keepData, stop, forcePending, interactive = true, guard = RemoveGuard(forceMount, authorize)) {
                    if (yes) {
                        true
                    } else {
                        val console = System.console()
                        print("Remove profile '$name'? [y/N] ")
                        console.readLine()?.trim()?.lowercase() == "y"
                    }
                }
            } catch (e: LifecycleError) {
                System.err.println("Error: ${e.message}")
                return 1
            }
        if (result == null) {
            println("Cancelled.")
            return 0
        }
        if (result.deletedProfileDir) println("  Deleted: ${result.profileDir}")
        if (result.vaultEntryRemoved) println("  Vault entry of profile '$name' removed.")
        if (result.cachesRemoved) println("  Deleted the hydration and ignore-rules caches.")
        if (result.keptCaches.any { it != null }) {
            println("  Kept the caches (edits that never reached the cloud, or --keep-data):")
            result.keptCaches.filterNotNull().forEach { println("    $it") }
        }
        result.newDefault?.let { println("  default_profile is now '$it'.") }
        result.vaultWarning?.let { System.err.println("Warning: ${it.removePrefix("vault: ")}") }
        println("Profile '$name' removed.")
        return 0
    }
}

// ── Pure utility functions (testable) ────────────────────────────────────────
//
// UD-216: the helpers listed here used to live in this file but are now shared with the MCP
// server. They moved to org.krost.unidrive.sync.ProfileConfigEditor so
// :app:mcp can use them without dragging :app:cli into its classpath. Import
// site kept identical for test and source callers.
//
//   generateProfileToml, removeProfileSection, isValidProfileName,
//   escapeTomlValue, isProfileAuthenticated, updateProfileKey

// ── profile reset-state ──────────────────────────────────────────────────────

@Command(
    name = "reset-state",
    description = [
        "Reset the state of a stopped profile whose account was emptied or changed (gkrost/unidrive-cli#863): drops the " +
            "DELETED tombstones of state.db and rewrites it, and deletes scan-staging.db and history.db. " +
            "Works on the profile's own files only: no daemon is started, no cloud call is made, and the sync root " +
            "and mount root are never touched. Refused while a daemon or another Universal Drive process holds the profile, " +
            "while uploads never reached the cloud, and while a rename, replace or upload operation is on record. " +
            "Reports rows and MB before and after for each file. " +
            "Unlike `refresh --reset`, which re-reads the cloud through the running daemon and keeps the files' size, " +
            "this one is offline and gives the space back.",
    ],
    mixinStandardHelpOptions = true,
)
class ProfileResetStateCommand : Callable<Int> {
    @ParentCommand
    lateinit var profileCmd: ProfileCommand

    @Parameters(index = "0", description = ["Profile whose state to reset"])
    lateinit var name: String

    @Option(
        names = ["--all"],
        description = [
            "Also drop the alive rows and the sync state, as `sync --reset` does (the next scan reads the whole drive again). " +
                "state.db is copied aside first, as state-before-reset-<UTC time>.db next to it.",
        ],
    )
    var all: Boolean = false

    @Option(names = ["-y", "--yes"], description = ["Do not ask first"])
    var yes: Boolean = false

    @Option(
        names = ["--json"],
        description = ["Print the result (or the refusal) as one JSON object on stdout; needs --yes, never prompts"],
    )
    var json: Boolean = false

    override fun call(): Int {
        val configDir = profileCmd.parent.configBaseDir()
        if (json) {
            return try {
                if (!yes) throw LifecycleError("confirmation_required", "--yes is required with --json; the command never prompts")
                val result = ProfileStateResetter.reset(configDir, name, all) ?: error("no confirmation was asked")
                emitJson(result.json)
                0
            } catch (e: LifecycleError) {
                emitJson(lifecycleErrorJson(e))
                1
            }
        }
        val confirm: (() -> Boolean)? =
            if (yes) {
                { true }
            } else {
                StateReset.console()?.let { ask ->
                    {
                        ask(
                            "Reset the state of profile '$name'? Tombstones are dropped${if (all) ", and so are the alive rows" else ""}; " +
                                "scan-staging.db and history.db are deleted.",
                        )
                    }
                }
            }
        if (confirm == null) {
            System.err.println("Error: profile reset-state needs a confirmation: run it on a terminal, or pass --yes. Nothing was reset.")
            return 1
        }
        val result =
            try {
                ProfileStateResetter.reset(configDir, name, all, confirm)
            } catch (e: LifecycleError) {
                System.err.println("Error: ${e.message}")
                return 1
            }
        if (result == null) {
            System.err.println("Cancelled. Nothing was reset.")
            return 1
        }
        ProfileStateResetReport.summaryLines(result).forEach { println(it) }
        return 0
    }
}
