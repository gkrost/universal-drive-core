package org.krost.unidrive.sync

import com.akuleshov7.ktoml.Toml
import com.akuleshov7.ktoml.TomlInputConfig
import com.akuleshov7.ktoml.exceptions.TomlDecodingException
import kotlinx.serialization.KSerializer
import kotlinx.serialization.SerializationException
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.descriptors.elementNames
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.Os
import org.krost.unidrive.sync.model.ConflictPolicy
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

private val ktoml = Toml(inputConfig = TomlInputConfig(ignoreUnknownNames = true))
private val configLog = LoggerFactory.getLogger("org.krost.unidrive.sync.SyncConfig")

// Top-level so the @Serializable-generated companion is in scope; rethrows ktoml failures with file/line/key context.
internal fun decodeRawSyncConfig(
    content: String,
    source: String = "config.toml",
): RawSyncConfig =
    try {
        ktoml.decodeFromString(RawSyncConfig.serializer(), content).also { require(findInvalidTomlEscape(content)?.sequence !in setOf("\\e", "\\x")) }
    } catch (e: Exception) {
        val bad =
            findInvalidTomlEscape(content)?.let { invalidEscapeMessage(source, it) }
                ?: wrongTypeMessage(source, content, configKeyTypes, e)
                ?: leadingZeroMessage(source, content, e)
                ?: throw e
        throw IllegalArgumentException(bad, e)
    }

/** Recents view settings; null [folderName] uses the engine default. */
data class RecentsSettings(
    val folderName: String?,
    val view: Boolean,
    val limit: Int,
)

/** Favorites view settings; null [folderName] uses the engine default. */
data class FavoritesSettings(
    val folderName: String?,
    val view: Boolean,
)

/** Backups folder settings. [show] is true for `true`, or `auto` when unscoped. [rootAlways] is true only for explicit `true`. */
data class BackupsSettings(
    val folderName: String?,
    val show: Boolean,
    val rootAlways: Boolean = false,
)

fun SyncConfig.backups(profileName: String): BackupsSettings {
    val provider = providers[profileName]
    val show =
        when (provider?.showBackups) {
            ShowBackups.ON -> true
            ShowBackups.AUTO -> !provider.hasSyncPath
            else -> false
        }
    return BackupsSettings(provider?.backupsFolderName, show, rootAlways = provider?.showBackups == ShowBackups.ON)
}

/** TOML section header not matching `[general]` or `[providers.X]`. */
data class UnknownTomlSection(
    val section: String,
    val lineNumber: Int,
    val suggestion: String?,
)

private val knownTopLevelSections = setOf("general", "providers")

private val commonSectionTypos =
    mapOf(
        "profiles" to "providers",
        "profile" to "providers",
        "provider" to "providers",
        "general_settings" to "general",
        "globals" to "general",
        "global" to "general",
        "settings" to "general",
    )

// Pure scan for unknown top-level headers; ktoml's ignoreUnknownNames would drop `[profiles.X]` silently.
internal fun validateTomlSections(content: String): List<UnknownTomlSection> {
    val unknowns = mutableListOf<UnknownTomlSection>()
    val sectionRegex = Regex("""^\s*\[([^\]]+)]\s*(#.*)?$""")
    content.lines().forEachIndexed { idx, line ->
        if (line.trimStart().startsWith("#")) return@forEachIndexed
        val m = sectionRegex.matchEntire(line) ?: return@forEachIndexed
        val section = m.groupValues[1].trim()
        val topLevel = section.substringBefore('.')
        if (topLevel !in knownTopLevelSections) {
            unknowns.add(
                UnknownTomlSection(
                    section = section,
                    lineNumber = idx + 1,
                    suggestion = suggestKnownSection(section, topLevel),
                ),
            )
        }
    }
    return unknowns
}

internal data class UnknownProfileKey(
    val profile: String,
    val key: String,
    val lineNumber: Int,
)

private val knownProviderKeys: Set<String> by lazy { RawProvider.serializer().descriptor.elementNames.toSet() }

// Reports unknown keys inside `[providers.X]` (excluding sub-tables and quoted/dotted profile names).
internal fun validateProviderKeys(content: String): List<UnknownProfileKey> {
    val unknown = mutableListOf<UnknownProfileKey>()
    val sectionRegex = Regex("""^\s*\[([^\]]+)]\s*(#.*)?$""")
    val keyRegex = Regex("""^\s*([A-Za-z0-9_-]+)\s*=""")
    var profile: String? = null
    content.lines().forEachIndexed { idx, line ->
        if (line.trimStart().startsWith("#")) return@forEachIndexed
        sectionRegex.matchEntire(line)?.let { header ->
            val parts = header.groupValues[1].trim().split('.')
            profile = if (parts.size == 2 && parts[0].trim() == "providers") parts[1].trim().takeIf { it.none { c -> c == '"' || c == '\'' } } else null
            return@forEachIndexed
        }
        val current = profile ?: return@forEachIndexed
        val key = keyRegex.find(line)?.groupValues?.get(1) ?: return@forEachIndexed
        if (key !in knownProviderKeys) unknown.add(UnknownProfileKey(current, key, idx + 1))
    }
    return unknown
}

private fun suggestKnownSection(
    fullSection: String,
    topLevel: String,
): String? {
    commonSectionTypos[topLevel.lowercase()]?.let { fixed ->
        val rest = fullSection.substringAfter('.', "")
        return if (rest.isEmpty()) fixed else "$fixed.$rest"
    }
    val best =
        knownTopLevelSections.minByOrNull { levenshteinDistance(topLevel.lowercase(), it.lowercase()) }
            ?: return null
    val distance = levenshteinDistance(topLevel.lowercase(), best.lowercase())
    if (distance > 3) return null
    val rest = fullSection.substringAfter('.', "")
    return if (rest.isEmpty()) best else "$best.$rest"
}

private fun levenshteinDistance(
    a: String,
    b: String,
): Int {
    if (a == b) return 0
    if (a.isEmpty()) return b.length
    if (b.isEmpty()) return a.length
    var prev = IntArray(b.length + 1) { it }
    var curr = IntArray(b.length + 1)
    for (i in 1..a.length) {
        curr[0] = i
        for (j in 1..b.length) {
            val cost = if (a[i - 1] == b[j - 1]) 0 else 1
            curr[j] = minOf(curr[j - 1] + 1, prev[j] + 1, prev[j - 1] + cost)
        }
        val tmp = prev
        prev = curr
        curr = tmp
    }
    return prev[b.length]
}

internal fun isStrictConfigMode(): Boolean = System.getenv("UNIDRIVE_STRICT_CONFIG")?.lowercase() in setOf("1", "true", "yes")

enum class SyncDirection { BIDIRECTIONAL, UPLOAD, DOWNLOAD }

data class ProfileInfo(
    val name: String,
    val type: String,
    val syncRoot: Path,
    val rawProvider: RawProvider?,
    /** Null when `mode` is absent; commands refuse modeless profiles. */
    val mode: ProfileMode? = null,
    /** True when discovered from a directory with no matching `[providers.<name>]` section. */
    val isOrphan: Boolean = false,
)

class NoDefaultProfileException(message: String) : IllegalStateException(message)

@Suppress("TooManyFunctions")
data class SyncConfig(
    val syncRoot: Path,
    val pollInterval: Int,
    val minPollInterval: Int = 10,
    val maxPollInterval: Int = 300,
    val conflictPolicy: ConflictPolicy,
    val logFile: Path?,
    val maxBandwidthKbps: Int? = null, val directionKbps: DirectionKbps = DirectionKbps(),
    val maxDeletePercentage: Int = 50,
    val maxDeleteAbsolute: Int = 50,
    val maxDeletePerSubtreePercent: Int = 80,
    val maxDeleteMajority: Boolean = true,
    val syncDirection: SyncDirection = SyncDirection.BIDIRECTIONAL,
    val clientLocation: String? = null,
    val clientNetwork: String? = null,
    val globalExcludePatterns: List<String> = emptyList(),
    val desktopNotifications: Boolean = false,
    val verifyIntegrity: Boolean = false,
    // TTL of daemon quota snapshot in minutes; 0 = off.
    val quotaRefreshMinutes: Int = 15,
    val useTrash: Boolean = true,
    val trashEmulation: Boolean = false,
    val trashRetentionDays: Int = 30,
    val fileVersioning: Boolean = false,
    val maxVersions: Int = 5,
    val versionRetentionDays: Int = 90,
    val streamingReconciliation: Boolean? = null,
    // Normalized `[providers.<profile>] sync_path`; empty = whole drive.
    val syncPaths: List<String> = emptyList(),
    internal val providers: Map<String, ProviderConfig>,
) {
    fun providerPinIncludes(providerId: String): List<String> = providers[providerId]?.pinIncludes ?: emptyList()

    fun providerPinExcludes(providerId: String): List<String> = providers[providerId]?.pinExcludes ?: emptyList()

    fun providerConflictOverrides(providerId: String): Map<String, ConflictPolicy> = providers[providerId]?.conflictOverrides ?: emptyMap()

    fun providerExcludePatterns(providerId: String): List<String> = providers[providerId]?.excludePatterns ?: emptyList()

    /** Hydration cache budget in bytes; 0 = unlimited, < 0 = off. */
    fun hydrationCacheMaxBytes(profileName: String): Long =
        providers[profileName]?.hydrationCacheMaxBytes ?: DEFAULT_HYDRATION_CACHE_MAX_BYTES

    fun daemonPollSeconds(profileName: String): Int =
        (providers[profileName]?.daemonPollSeconds ?: DEFAULT_DAEMON_POLL_SECONDS).coerceAtLeast(0)

    fun quotaRefreshMs(): Long = quotaRefreshMinutes.toLong() * 60_000L

    fun ignoreSettings(profileName: String): org.krost.unidrive.sync.ignore.IgnoreSettings =
        org.krost.unidrive.sync.ignore.UploadIgnore.settingsFor(
            honorGitignore = providers[profileName]?.honorGitignore ?: false,
            accountRules = providers[profileName]?.ignoreRules ?: emptyList(),
        )

    fun trashFolderName(profileName: String): String? = providers[profileName]?.trashFolderName

    fun sharedFolderName(profileName: String): String? = providers[profileName]?.sharedFolderName

    fun sharedView(profileName: String): Boolean = providers[profileName]?.sharedView ?: DEFAULT_SHARED_VIEW

    fun recents(profileName: String): RecentsSettings {
        val p = providers[profileName]
        return RecentsSettings(p?.recentsFolderName, p?.recentsView ?: DEFAULT_RECENTS_VIEW, p?.recentsLimit ?: DEFAULT_RECENTS_LIMIT)
    }

    fun favorites(profileName: String): FavoritesSettings {
        val p = providers[profileName]
        return FavoritesSettings(p?.favoritesFolderName, p?.favoritesView ?: DEFAULT_FAVORITES_VIEW)
    }

    fun effectiveExcludePatterns(providerId: String): List<String> =
        ExcludePatterns.accepted(
            DEFAULT_EXCLUDE_PATTERNS + globalExcludePatterns + (providers[providerId]?.excludePatterns ?: emptyList()),
        )

    data class ProviderConfig(
        val pinIncludes: List<String> = emptyList(),
        val pinExcludes: List<String> = emptyList(),
        val conflictOverrides: Map<String, ConflictPolicy> = emptyMap(),
        val excludePatterns: List<String> = emptyList(),
        val hydrationCacheMaxBytes: Long? = null,
        val maxConcurrentTransfersOverride: Int? = null,
        val maxConcurrentLargeDownloadsOverride: Int? = null,
        val uploadQueueDepth: Int? = null,
        val cacheAccessGraceMs: Long? = null,
        val downloadStallTimeoutSeconds: Long? = null,
        val tombstoneRetentionDays: Int? = null,
        val bulkReapGuard: Boolean = false,
        val topLevelGuard: Boolean = false,
        val daemonPollSeconds: Int? = null,
        val honorGitignore: Boolean = false,
        val ignoreRules: List<String> = emptyList(),
        val trashFolderName: String? = null,
        val sharedFolderName: String? = null,
        val sharedView: Boolean? = null,
        val recentsFolderName: String? = null,
        val recentsView: Boolean? = null,
        val recentsLimit: Int? = null,
        val favoritesFolderName: String? = null,
        val favoritesView: Boolean? = null,
        val backupsFolderName: String? = null,
        val showBackups: ShowBackups? = null,
        // True when sync_path names a subtree. Absent, empty, and "/" (the whole drive) are not.
        val hasSyncPath: Boolean = false,
        val verifyIntegrityOverride: Boolean? = null,
        val maxPendingAttemptsOverride: Int? = null, val directionKbps: DirectionKbps = DirectionKbps(),
    )

    companion object {
        const val DEFAULT_HYDRATION_CACHE_MAX_BYTES: Long = -1L

        const val MIN_POLL_INTERVAL_SECONDS: Int = 5

        const val DEFAULT_SHARED_VIEW: Boolean = true

        const val DEFAULT_RECENTS_VIEW: Boolean = true

        const val DEFAULT_FAVORITES_VIEW: Boolean = true

        const val DEFAULT_RECENTS_LIMIT: Int = 50

        const val MAX_RECENTS_LIMIT: Int = 1000

        const val DEFAULT_DAEMON_POLL_SECONDS: Int = 60

        val DEFAULT_EXCLUDE_PATTERNS: List<String> = DefaultExcludePatterns.PATTERNS

        private val home: String = System.getenv("HOME") ?: System.getProperty("user.home")

        /** Precedence: [cliOverride] > [tomlValue] > [sentinel] > `false`. */
        fun resolveStreamingReconciliation(
            cliOverride: Boolean?,
            tomlValue: Boolean?,
            sentinel: Boolean?,
        ): Boolean = cliOverride ?: tomlValue ?: sentinel ?: false

        const val STREAMING_RECONCILIATION_SENTINEL_KEY: String = "streaming_reconciliation_enabled"

        /** Precedence: [explicitOverride] > `UNIDRIVE_CONFIG_DIR` > `~/.config/unidrive/config.toml` > `%APPDATA%\unidrive` > `~/.config/unidrive`. */
        fun defaultConfigDir(explicitOverride: Path? = null): Path =
            resolveConfigDir(
                explicitOverride = explicitOverride,
                envConfigDir = System.getenv("UNIDRIVE_CONFIG_DIR"),
                appData = System.getenv("APPDATA"),
                home = home,
                xdgConfigExists = { Files.exists(it) },
            )

        internal fun resolveConfigDir(
            explicitOverride: Path?,
            envConfigDir: String?,
            appData: String?,
            home: String,
            xdgConfigExists: (Path) -> Boolean,
        ): Path {
            if (explicitOverride != null) return explicitOverride
            if (envConfigDir != null) return Paths.get(envConfigDir)
            val xdg = Paths.get(home, ".config", FrozenNames.DATA_DIR_NAME)
            if (xdgConfigExists(xdg.resolve("config.toml"))) return xdg
            return if (appData != null) Paths.get(appData, FrozenNames.DATA_DIR_NAME) else xdg
        }

        fun load(
            configFile: Path,
            providerId: String = org.krost.unidrive.ProviderRegistry.defaultProvider(),
        ): SyncConfig {
            if (!Files.exists(configFile)) return defaults(providerId)
            val content = Files.readString(configFile)
            return parse(content, providerId, configFile.toString())
        }

        fun defaultSyncRoot(providerId: String): Path {
            val dirName =
                org.krost.unidrive.ProviderRegistry.getMetadata(providerId)?.syncRootDirName
                    ?: providerId.replaceFirstChar { it.uppercase() }
            return Paths.get(home, dirName)
        }

        val KNOWN_TYPES: Set<String> get() = org.krost.unidrive.ProviderRegistry.knownTypes

        // Use Paths.get instead of string concat so Windows doesn't mix `\` and `/`.
        private fun expandTilde(path: String): String =
            if (path.startsWith("~")) Paths.get(home, path.substring(1)).toString() else path

        fun resolveProfile(
            name: String,
            raw: RawSyncConfig,
        ): ProfileInfo {
            val section = raw.providers[name]
            if (section != null) {
                val type = section.type ?: name
                if (type !in KNOWN_TYPES) {
                    throw IllegalArgumentException(
                        "Unknown provider type '$type' in profile '$name'. Supported: ${org.krost.unidrive.ProviderRegistry.knownTypes.joinToString(
                            ", ",
                        )}",
                    )
                }
                val syncRoot =
                    section.sync_root?.let { Paths.get(expandTilde(it)).toAbsolutePath().normalize() }
                        ?: raw.general.sync_root?.let { Paths.get(expandTilde(it)).toAbsolutePath().normalize() }
                        ?: defaultSyncRoot(type)
                return ProfileInfo(
                    name = name,
                    type = type,
                    syncRoot = syncRoot,
                    rawProvider = section,
                    mode = ProfileMode.fromConfig(section.mode),
                )
            } else if (name in KNOWN_TYPES) {
                val syncRoot =
                    raw.general.sync_root?.let { Paths.get(expandTilde(it)).toAbsolutePath().normalize() }
                        ?: defaultSyncRoot(name)
                return ProfileInfo(name = name, type = name, syncRoot = syncRoot, rawProvider = null, mode = null)
            } else {
                val configured = raw.providers.keys
                throw IllegalArgumentException(
                    buildString {
                        append("Unknown profile: $name\n")
                        if (configured.isNotEmpty()) append("Configured profiles: ${configured.joinToString(", ")}\n")
                        append("Supported provider types: ${KNOWN_TYPES.joinToString(", ")}")
                    },
                )
            }
        }

        fun defaults(providerId: String = org.krost.unidrive.ProviderRegistry.defaultProvider()) =
            SyncConfig(
                syncRoot = defaultSyncRoot(providerId),
                pollInterval = 60,
                minPollInterval = 10,
                maxPollInterval = 300,
                conflictPolicy = ConflictPolicy.KEEP_BOTH,
                logFile = null,
                maxBandwidthKbps = null,
                maxDeletePercentage = 50,
                maxDeleteAbsolute = 50,
                maxDeletePerSubtreePercent = 80,
                syncDirection = SyncDirection.BIDIRECTIONAL,
                clientLocation = null,
                clientNetwork = null,
                globalExcludePatterns = emptyList(),
                desktopNotifications = false,
                verifyIntegrity = false,
                useTrash = true,
                trashEmulation = false,
                trashRetentionDays = 30,
                fileVersioning = false,
                maxVersions = 5,
                versionRetentionDays = 90,
                providers = emptyMap(),
            )

        fun parseRaw(
            content: String,
            source: String = "config.toml",
        ): RawSyncConfig {
            val unknowns = validateTomlSections(content)
            if (unknowns.isNotEmpty()) {
                val strict = isStrictConfigMode()
                unknowns.forEach { u ->
                    val msg =
                        buildString {
                            append("config.toml line ${u.lineNumber}: ignored unknown section '[${u.section}]'")
                            if (u.suggestion != null) {
                                append(" — did you mean '[${u.suggestion}]'?")
                            }
                        }
                    if (strict) {
                        throw IllegalArgumentException(
                            msg + " (UNIDRIVE_STRICT_CONFIG is set; remove the typo or unset the env var)",
                        )
                    } else {
                        configLog.warn(msg)
                    }
                }
            }
            validateProviderKeys(content).forEach { k ->
                configLog.warn("config.toml line ${k.lineNumber}: ignored unknown key '${k.key}' in [providers.${k.profile}]")
            }
            return decodeRawSyncConfig(content, source)
        }

        /** Uses `[general] default_profile`, else the sole configured profile, else throws [NoDefaultProfileException]. */
        fun resolveDefaultProfile(raw: RawSyncConfig): String {
            raw.general.default_profile?.takeIf { it.isNotBlank() }?.let { return it }
            if (raw.providers.size == 1) return raw.providers.keys.first()
            throw NoDefaultProfileException(noDefaultProfileMessage(raw))
        }

        fun resolveDefaultProfile(configDir: Path): String {
            val configFile = configDir.resolve("config.toml")
            val raw =
                if (Files.exists(configFile)) parseRaw(Files.readString(configFile), configFile.toString()) else parseRaw("[general]\n")
            return resolveDefaultProfile(raw)
        }

        fun noDefaultProfileMessage(raw: RawSyncConfig): String =
            if (raw.providers.isEmpty()) {
                "No profile configured: add an account first (unidrive profile add)."
            } else {
                val listed = raw.providers.entries.joinToString(", ") { (name, p) -> "$name (${p.type ?: name})" }
                "No default profile is set and several profiles are configured: $listed. " +
                    "Pass -p <name>, or set default_profile in [general] (unidrive profile default <name>)."
            }

        /**
         * Returns a conflict message if two mirror profiles share/nest/alias roots or differ only in case.
         * Mount `sync_root` is ignored; localfs `root_path` is checked against sync roots (two localfs may share one).
         */
        fun detectRootIsolationConflicts(
            raw: RawSyncConfig,
            caseInsensitive: Boolean = Os.isWindows(),
        ): String? {
            val seenNames = HashMap<String, String>() // lower-case name → first profile
            class Root(
                val profile: String,
                val lexical: java.nio.file.Path,
                val real: java.nio.file.Path,
                // A localfs `root_path` is the profile's "cloud": the engine reads and deletes below it.
                val isProviderRoot: Boolean = false,
            )

            fun rootOf(
                profile: String,
                configured: String,
                isProviderRoot: Boolean,
            ): Root {
                val lexical = Paths.get(expandTilde(configured)).normalize().toAbsolutePath()
                val real = runCatching { lexical.toRealPath() }.getOrDefault(lexical)
                return Root(profile, lexical, real, isProviderRoot)
            }

            val roots = mutableListOf<Root>()
            for ((name, rp) in raw.providers) {
                val lower = name.lowercase()
                val prior = seenNames[lower]
                if (prior != null && prior != name) {
                    return "Profiles '$prior' and '$name' differ only in case; their profile folders, " +
                        "IPC sockets and caches would collide. Rename one of them."
                }
                seenNames[lower] = name
                if ((rp.type ?: name).lowercase() == "localfs") {
                    rp.root_path?.let { roots.add(rootOf(name, it, isProviderRoot = true)) }
                }
                if (rp.mode?.lowercase() == "mount") continue // touches no sync root after the cutover
                val syncRoot = rp.sync_root ?: continue
                roots.add(rootOf(name, syncRoot, isProviderRoot = false))
            }
            // Compare on '/'-separated strings so the rules read the same on every OS.
            fun fold(p: java.nio.file.Path): String {
                val s = p.toString().replace('\\', '/')
                return if (caseInsensitive) s.lowercase() else s
            }

            fun nested(x: String, y: String): Boolean = x.startsWith("$y/") || y.startsWith("$x/")
            for (i in roots.indices) {
                for (j in roots.indices) {
                    if (j <= i) continue
                    val (a, b) = roots[i] to roots[j]
                    // Two localfs profiles may share one provider directory; only a sync root against any other
                    // root is compared when one side is a provider root.
                    if (a.isProviderRoot && b.isProviderRoot) continue
                    val la = fold(a.lexical)
                    val lb = fold(b.lexical)
                    val ra = fold(a.real)
                    val rb = fold(b.real)
                    when {
                        ra == rb ->
                            return "Profiles '${a.profile}' and '${b.profile}' reach the same sync root " +
                                "(${a.real}). Each profile needs its own root."
                        nested(ra, rb) ->
                            return "Profiles '${a.profile}' and '${b.profile}' have nested sync roots " +
                                "(${a.real} is inside ${b.real}, or the reverse). Each profile needs its own root."
                        nested(la, lb) ->
                            return "Profiles '${a.profile}' and '${b.profile}' have nested sync roots " +
                                "(${a.lexical} is inside ${b.lexical}, or the reverse). Each profile needs its own root."
                    }
                }
            }
            return null
        }

        fun parse(
            content: String,
            profileName: String = org.krost.unidrive.ProviderRegistry.defaultProvider(),
            source: String = "config.toml",
        ): SyncConfig {
            val raw = decodeRawSyncConfig(content, source)
            return raw.toSyncConfig(profileName)
        }

        private fun parseDirection(value: String): SyncDirection =
            when (value.lowercase()) {
                "bidirectional" -> SyncDirection.BIDIRECTIONAL
                "upload" -> SyncDirection.UPLOAD
                "download" -> SyncDirection.DOWNLOAD
                else ->
                    throw ConfigValueException(
                        "sync_direction = \"$value\": expected \"bidirectional\", \"upload\" or \"download\". " +
                            "An unknown spelling would otherwise sync both ways.",
                    )
            }

        private fun parsePolicy(value: String): ConflictPolicy =
            when (value.lowercase()) {
                "last_writer_wins" -> ConflictPolicy.LAST_WRITER_WINS
                else -> ConflictPolicy.KEEP_BOTH
            }

        private fun RawSyncConfig.toSyncConfig(profileName: String): SyncConfig {
            val profile = providers[profileName]
            val providerType = profile?.type ?: profileName
            // Normalize sync_root so resolved child paths compare as inside it.
            val syncRoot =
                profile?.sync_root?.let { Paths.get(expandTilde(it)).toAbsolutePath().normalize() }
                    ?: general.sync_root?.let { Paths.get(expandTilde(it)).toAbsolutePath().normalize() }
                    ?: defaultSyncRoot(providerType)
            val logFile = general.log_file?.let { Paths.get(expandTilde(it)) }
            val providerConfigs =
                providers.mapValues { (name, rp) ->
                    validateDaemonLimit(name, "max_concurrent_transfers", rp.max_concurrent_transfers?.toLong(), 1, MAX_CONCURRENT_TRANSFERS.toLong())
                    validateDaemonLimit(name, "max_concurrent_large_downloads", rp.max_concurrent_large_downloads?.toLong(), 1, MAX_CONCURRENT_LARGE_DOWNLOADS.toLong())
                    validateDaemonLimit(name, "upload_queue_depth", rp.upload_queue_depth?.toLong(), 1, MAX_UPLOAD_QUEUE_DEPTH.toLong())
                    validateDaemonLimit(name, "max_pending_attempts", rp.max_pending_attempts?.toLong(), 1, MAX_PENDING_ATTEMPTS.toLong())
                    validateDaemonLimit(name, "cache_access_grace_ms", rp.cache_access_grace_ms, 0, MAX_CACHE_ACCESS_GRACE_MS)
                    validateDaemonLimit(name, "download_stall_timeout", rp.download_stall_timeout, MIN_DOWNLOAD_STALL_TIMEOUT_SECONDS, MAX_DOWNLOAD_STALL_TIMEOUT_SECONDS)
                    validateDaemonLimit(name, "tombstone_retention_days", rp.tombstone_retention_days?.toLong(), 0, MAX_TOMBSTONE_RETENTION_DAYS.toLong())
                    ProviderConfig(
                        pinIncludes = rp.pin_patterns?.include ?: emptyList(),
                        pinExcludes = rp.pin_patterns?.exclude ?: emptyList(),
                        conflictOverrides =
                            (rp.conflict_overrides ?: emptyMap())
                                .mapKeys { (k, _) -> k.removeSurrounding("\"") }
                                .mapValues { (_, v) -> parsePolicy(v) },
                        excludePatterns = rp.exclude_patterns ?: emptyList(),
                        hydrationCacheMaxBytes = rp.hydration_cache_max_bytes,
                        maxConcurrentTransfersOverride = rp.max_concurrent_transfers,
                        maxConcurrentLargeDownloadsOverride = rp.max_concurrent_large_downloads,
                        uploadQueueDepth = rp.upload_queue_depth,
                        maxPendingAttemptsOverride = rp.max_pending_attempts,
                        cacheAccessGraceMs = rp.cache_access_grace_ms,
                        downloadStallTimeoutSeconds = rp.download_stall_timeout,
                        tombstoneRetentionDays = rp.tombstone_retention_days,
                        bulkReapGuard = rp.bulk_reap_guard ?: false,
                        topLevelGuard = rp.top_level_guard ?: false,
                        daemonPollSeconds = rp.daemon_poll_seconds,
                        honorGitignore = rp.honor_gitignore ?: false,
                        ignoreRules = rp.ignore_rules ?: emptyList(),
                        trashFolderName = rp.trash_folder_name,
                        sharedFolderName = rp.shared_folder_name,
                        sharedView = rp.shared_view,
                        recentsFolderName = rp.recents_folder_name,
                        recentsView = rp.recents_view,
                        recentsLimit = rp.recents_limit,
                        favoritesFolderName = rp.favorites_folder_name,
                        favoritesView = rp.favorites_view,
                        backupsFolderName = rp.backups_folder_name,
                        showBackups = rp.show_backups,
                        hasSyncPath = rp.sync_path?.let { SyncScope.normalize(it).isNotEmpty() } == true,
                        verifyIntegrityOverride = rp.verify_integrity, directionKbps = directionKbps("[providers.$name]", rp.max_download_kbps, rp.max_upload_kbps),
                    )
                }
            val pollInt = general.poll_interval ?: 60
            if (pollInt < MIN_POLL_INTERVAL_SECONDS) {
                throw ConfigValueException("[general] poll_interval = $pollInt: must be at least $MIN_POLL_INTERVAL_SECONDS (seconds).")
            }
            val rawMin = general.min_poll_interval ?: 10
            val rawMax = general.max_poll_interval ?: 300
            return SyncConfig(
                syncRoot = syncRoot,
                pollInterval = pollInt,
                minPollInterval = rawMin.coerceIn(MIN_POLL_INTERVAL_SECONDS, pollInt),
                maxPollInterval = rawMax.coerceAtLeast(pollInt),
                conflictPolicy = general.conflict_policy?.let { parsePolicy(it) } ?: ConflictPolicy.KEEP_BOTH,
                logFile = logFile,
                maxBandwidthKbps = general.max_bandwidth_kbps, directionKbps = directionKbps("[general]", general.max_download_kbps, general.max_upload_kbps),
                maxDeletePercentage = (general.max_delete_percentage ?: 50).coerceIn(0, 100),
                maxDeleteAbsolute = (general.max_delete_absolute ?: 50).coerceAtLeast(0),
                maxDeletePerSubtreePercent = (general.max_delete_per_subtree_percent ?: 80).coerceIn(0, 100),
                maxDeleteMajority = general.max_delete_majority ?: true,
                syncDirection = (profile?.sync_direction ?: general.sync_direction)?.let { parseDirection(it) } ?: SyncDirection.BIDIRECTIONAL,
                clientLocation = general.client_location,
                clientNetwork = general.client_network,
                globalExcludePatterns = general.exclude_patterns ?: emptyList(),
                desktopNotifications = general.desktop_notifications ?: false,
                verifyIntegrity = general.verify_integrity ?: false,
                quotaRefreshMinutes = (general.quota_refresh_minutes ?: 15).coerceAtLeast(0),
                useTrash = general.use_trash ?: true,
                // Default trash emulation on Windows to avoid cross-drive copies to ~/.local/share/Trash.
                trashEmulation = profile?.trash_emulation ?: general.trash_emulation ?: Os.isWindows(),
                trashRetentionDays = (profile?.trash_retention_days ?: general.trash_retention_days ?: 30).coerceAtLeast(1),
                fileVersioning = profile?.file_versioning ?: general.file_versioning ?: false,
                maxVersions = (profile?.max_versions ?: general.max_versions ?: 5).coerceAtLeast(1),
                versionRetentionDays = (general.version_retention_days ?: 90).coerceAtLeast(1),
                streamingReconciliation = general.streaming_reconciliation,
                syncPaths = SyncScope.fromConfig(profile?.sync_path, profileName),
                providers = providerConfigs,
            )
        }
    }
}
