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
import java.util.HexFormat

// ── ktoml-serializable intermediates ─────────────────────────────────────────

private val ktoml = Toml(inputConfig = TomlInputConfig(ignoreUnknownNames = true))
private val configLog = LoggerFactory.getLogger("org.krost.unidrive.sync.SyncConfig")

/**
 * Top-level so the @Serializable-generated companion is in scope at the call site.
 *
 * [source] names the file in error messages. When ktoml rejects the content and the content holds an
 * invalid escape in a double-quoted string, the failure is rethrown as an [IllegalArgumentException]
 * that names the file, line and key and says how to write the value (see [findInvalidTomlEscape]);
 * a value of the wrong type for its key gets the same treatment (see [wrongTypeMessage]).
 */
internal fun decodeRawSyncConfig(
    content: String,
    source: String = "config.toml",
): RawSyncConfig =
    try {
        ktoml.decodeFromString(RawSyncConfig.serializer(), content).also { require(findInvalidTomlEscape(content)?.sequence !in setOf("\\e", "\\x")) }
    } catch (e: Exception) {
        val bad = findInvalidTomlEscape(content)?.let { invalidEscapeMessage(source, it) } ?: wrongTypeMessage(source, content, configKeyTypes, e) ?: throw e
        throw IllegalArgumentException(bad, e)
    }

/** A backslash escape that TOML does not define, found in a double-quoted string. */
internal data class InvalidTomlEscape(
    val lineNumber: Int,
    val key: String?,
    val sequence: String,
)

/**
 * archive#361: first invalid escape in a double-quoted (basic) string of [content], or null. In a TOML basic
 * string a backslash starts an escape, so a Windows path like `C:\Users\me` is invalid (`\U` expects
 * eight hex digits) and ktoml fails with an opaque NumberFormatException. Scans line by line. It explains a refusal,
 * and refuses the TOML 1.1 `\e` and `\x` that ktoml accepts: they turn `D:\exports` into a control character.
 */
internal fun findInvalidTomlEscape(content: String): InvalidTomlEscape? {
    val keyRegex = Regex("""^\s*([^\s=#\[][^=]*?)\s*=""")
    var key: String? = null
    content.lines().forEachIndexed { index, line ->
        keyRegex.find(line)?.let { key = it.groupValues[1] }
        var inBasic = false
        var inLiteral = false
        var i = 0
        while (i < line.length) {
            val c = line[i]
            when {
                inLiteral -> if (c == '\'') inLiteral = false
                inBasic ->
                    when (c) {
                        '"' -> inBasic = false
                        '\\' -> {
                            val valid =
                                when (line.getOrNull(i + 1)) {
                                    'b', 't', 'n', 'f', 'r', '"', '\\' -> true
                                    'u' -> hasHexDigits(line, i + 2, 4)
                                    'U' -> hasHexDigits(line, i + 2, 8)
                                    else -> false
                                }
                            if (!valid) return InvalidTomlEscape(index + 1, key, line.substring(i, minOf(i + 2, line.length)))
                            i++
                        }
                    }
                c == '"' -> inBasic = true
                c == '\'' -> inLiteral = true
                c == '#' -> return@forEachIndexed
            }
            i++
        }
    }
    return null
}

private fun hasHexDigits(
    line: String,
    from: Int,
    count: Int,
): Boolean = from + count <= line.length && (from until from + count).all { HexFormat.isHexDigit(line[it].code) }

private fun invalidEscapeMessage(
    source: String,
    bad: InvalidTomlEscape,
): String =
    buildString {
        append("$source line ${bad.lineNumber}")
        bad.key?.let { append(", key '$it'") }
        append(": invalid escape sequence '${bad.sequence}' in a double-quoted string. ")
        append("In TOML a backslash inside \"...\" starts an escape, so a Windows path must be written with ")
        append("forward slashes (\"C:/Users/me/Drive\"), doubled backslashes (\"C:\\\\Users\\\\me\\\\Drive\"), ")
        append("or a single-quoted literal string ('C:\\Users\\me\\Drive').")
    }

/** The Recents view of a profile: its folder name (null = the engine's default), whether it is shown, and how many files it lists. */
data class RecentsSettings(
    val folderName: String?,
    val view: Boolean,
    val limit: Int,
)

/** The Favorites view of a profile: its folder name (null = the engine's default) and whether it is shown. */
data class FavoritesSettings(
    val folderName: String?,
    val view: Boolean,
)

/**
 * The backups folder of a profile. [folderName] is `backups_folder_name` (null = the engine's "Backups").
 * [show] is the flag `daemon run` passes as `showBackups`, before the daemon also requires a mount profile whose
 * provider declares backups. Unset and `false` are off. `true` is on even when `sync_path` is set. `auto` is on only
 * when the profile is unscoped. Nothing here asks the account whether it has devices.
 * [rootAlways] is true where the key says `true` (not `auto`): the root then stays while nothing is in it, see BackupsNamespace.
 */
data class BackupsSettings(
    val folderName: String?,
    val show: Boolean,
    val rootAlways: Boolean = false,
)

/** The profile's backups folder: its name, and whether `daemon run` passes `showBackups` (see [BackupsSettings]). */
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

/**
 * UD-282: a TOML section header in `config.toml` that doesn't match the
 * schema (`[general]` or `[providers.X]`). Surfaced via [validateTomlSections]
 * so users get a loud signal when they typo'd `[profiles.X]` instead of the
 * silent ktoml drop.
 */
data class UnknownTomlSection(
    val section: String,
    val lineNumber: Int,
    /** Suggested correction from the common-typos table or Levenshtein search. */
    val suggestion: String?,
)

private val knownTopLevelSections = setOf("general", "providers")

/**
 * Hand-typed common section-header typos. Higher-precision than Levenshtein
 * for the patterns we've seen in real config.toml files.
 */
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

/**
 * UD-282: scan a config.toml content string for top-level section headers
 * that don't match the schema. ktoml's [TomlInputConfig.ignoreUnknownNames]
 * is `true` by default for forward-compat, but it also silently drops
 * `[profiles.X]` (the most common user typo for `[providers.X]`) without
 * any signal — the user sees `Unknown profile: X` minutes later from the
 * resolver, not at config-load time.
 *
 * Returns a list of unknown sections with line numbers and "did you mean"
 * suggestions. Empty list = clean config.
 *
 * Pure function — no logging, no side effects. The caller ([parseRaw])
 * decides whether to log a warning or throw under strict mode.
 */
internal fun validateTomlSections(content: String): List<UnknownTomlSection> {
    val unknowns = mutableListOf<UnknownTomlSection>()
    val sectionRegex = Regex("""^\s*\[([^\]]+)]\s*(#.*)?$""")
    content.lines().forEachIndexed { idx, line ->
        // Skip comments without breaking on inline `#` after the header.
        if (line.trimStart().startsWith("#")) return@forEachIndexed
        val m = sectionRegex.matchEntire(line) ?: return@forEachIndexed
        val section = m.groupValues[1].trim()
        // Tables-of-tables like `[providers.foo.pin_patterns]` are nested
        // under the top-level (`providers`), so we only check the prefix.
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

/** A key in a `[providers.X]` section that [RawProvider] does not have, so ktoml drops it. */
internal data class UnknownProfileKey(
    val profile: String,
    val key: String,
    val lineNumber: Int,
)

private val knownProviderKeys: Set<String> by lazy { RawProvider.serializer().descriptor.elementNames.toSet() }

/**
 * The keys of the `[providers.X]` sections that [RawProvider] does not know. ktoml runs with
 * `ignoreUnknownNames`, so a misspelt or misplaced key (`sync_direktion`) is otherwise dropped without a
 * word and the profile runs on the default. Sub-tables (`[providers.X.pin_patterns]`) and profile names
 * that are quoted or hold a dot are not checked. Pure function; [parseRaw] logs what it returns.
 */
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
    // Common-typo lookup first — beats Levenshtein for the patterns we've seen.
    commonSectionTypos[topLevel.lowercase()]?.let { fixed ->
        // Preserve the trailing `.X.Y` segments (e.g. `profiles.foo.pin_patterns`
        // → `providers.foo.pin_patterns`).
        val rest = fullSection.substringAfter('.', "")
        return if (rest.isEmpty()) fixed else "$fixed.$rest"
    }
    // Fallback: Levenshtein distance ≤ 3 against the known top-level set.
    val best =
        knownTopLevelSections.minByOrNull { levenshteinDistance(topLevel.lowercase(), it.lowercase()) }
            ?: return null
    val distance = levenshteinDistance(topLevel.lowercase(), best.lowercase())
    if (distance > 3) return null
    val rest = fullSection.substringAfter('.', "")
    return if (rest.isEmpty()) best else "$best.$rest"
}

/** Iterative Levenshtein distance — small input sizes; no need for memo optimization. */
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

/**
 * UD-282: opt-in strict mode that turns every unknown TOML section into a
 * fatal `IllegalArgumentException`. Useful for CI and for users who'd
 * rather see config typos halt the run than surface as `Unknown profile:`
 * minutes later.
 *
 * Reads `UNIDRIVE_STRICT_CONFIG` env var. Truthy values: `1`, `true`,
 * `yes` (case-insensitive).
 */
internal fun isStrictConfigMode(): Boolean = System.getenv("UNIDRIVE_STRICT_CONFIG")?.lowercase() in setOf("1", "true", "yes")


// ── Public API ────────────────────────────────────────────────────────────────

enum class SyncDirection { BIDIRECTIONAL, UPLOAD, DOWNLOAD }

data class ProfileInfo(
    val name: String,
    val type: String,
    val syncRoot: Path,
    val rawProvider: RawProvider?,
    /**
     * archive#603 (U4): the profile's hosting mode, from `[providers.<name>] mode`. Null when the key is
     * absent: a modeless profile, which every command refuses before anything is touched — it is never
     * defaulted (owner decision: no legacy support, nothing assumes a legacy profile).
     */
    val mode: ProfileMode? = null,
    /**
     * True when this profile was discovered from a directory on disk that has
     * no matching `[providers.<name>]` section in config.toml. An orphan profile
     * has no declared type, credentials, or sync_root — treat it as read-only
     * diagnostic data. The profile dir may contain a state.db from a prior
     * `unidrive auth` run against a type-resolved name.
     */
    val isOrphan: Boolean = false,
)

class NoDefaultProfileException(message: String) : IllegalStateException(message)

/** A config value the schema refuses (out of range, not one of the enum spellings); the message names the key. The CLI exits 78. */
class ConfigValueException(message: String) : IllegalArgumentException(message)

@Suppress("TooManyFunctions") // one accessor per documented profile-key family; the count is the config surface's, not complexity
data class SyncConfig(
    val syncRoot: Path,
    val pollInterval: Int,
    val minPollInterval: Int = 10,
    val maxPollInterval: Int = 300,
    val conflictPolicy: ConflictPolicy,
    val logFile: Path?,
    val maxBandwidthKbps: Int? = null,
    val maxDeletePercentage: Int = 50,
    // UD-265: defaults chosen to trip on the 2026-05-16 incident shape
    // (405 deletes of a never-locally-hydrated subtree) while staying out
    // of the way of routine sync activity (single-folder cleanups, small
    // local-rm batches).
    val maxDeleteAbsolute: Int = 50,
    val maxDeletePerSubtreePercent: Int = 80,
    val maxDeleteMajority: Boolean = true,
    val syncDirection: SyncDirection = SyncDirection.BIDIRECTIONAL,
    val clientLocation: String? = null,
    val clientNetwork: String? = null,
    val globalExcludePatterns: List<String> = emptyList(),
    val desktopNotifications: Boolean = false,
    val verifyIntegrity: Boolean = false,
    // archive#655: TTL of the daemon's quota snapshot in daemon.status (quota), in minutes; 0 = off.
    val quotaRefreshMinutes: Int = 15,
    val useTrash: Boolean = true,
    val trashEmulation: Boolean = false,
    val trashRetentionDays: Int = 30,
    val fileVersioning: Boolean = false,
    val maxVersions: Int = 5,
    val versionRetentionDays: Int = 90,
    // Raw TOML value of `[general] streaming_reconciliation`. Null when the
    // key is absent. Final resolution (CLI > TOML > sync_state sentinel >
    // hard default) happens in [resolveStreamingReconciliation] so the CLI
    // can pass the same constant set without re-implementing the precedence.
    val streamingReconciliation: Boolean? = null,
    // Validated, normalised `[providers.<profile>] sync_path`; empty = whole drive.
    val syncPaths: List<String> = emptyList(),
    internal val providers: Map<String, ProviderConfig>,
) {
    fun providerPinIncludes(providerId: String): List<String> = providers[providerId]?.pinIncludes ?: emptyList()

    fun providerPinExcludes(providerId: String): List<String> = providers[providerId]?.pinExcludes ?: emptyList()

    fun providerConflictOverrides(providerId: String): Map<String, ConflictPolicy> = providers[providerId]?.conflictOverrides ?: emptyMap()

    fun providerExcludePatterns(providerId: String): List<String> = providers[providerId]?.excludePatterns ?: emptyList()

    /**
     * archive#450: this profile's hydration cache budget in bytes; 0 = unlimited, below 0 = no content cache.
     * A profile without the key has the cache off (#404).
     */
    fun hydrationCacheMaxBytes(profileName: String): Long =
        providers[profileName]?.hydrationCacheMaxBytes ?: DEFAULT_HYDRATION_CACHE_MAX_BYTES

    /** archive#463: seconds between the daemon's polls of the cloud for this profile; 0 = off. */
    fun daemonPollSeconds(profileName: String): Int =
        (providers[profileName]?.daemonPollSeconds ?: DEFAULT_DAEMON_POLL_SECONDS).coerceAtLeast(0)

    /**
     * archive#655: TTL of the daemon's quota snapshot in daemon.status (`quota`), in ms; 0 = refresh
     * off. The snapshot itself is served from memory/cache even when stale — the TTL only
     * decides whether a client's status request triggers a provider fetch.
     */
    fun quotaRefreshMs(): Long = quotaRefreshMinutes.toLong() * 60_000L

    /**
     * archive#660: the ignore rules of a profile (its `honor_gitignore` and `ignore_rules` keys). The rule files themselves
     * (`.unidrive.ignore`, `.gitignore` when honoured) are found where the profile keeps its local copy.
     */
    fun ignoreSettings(profileName: String): org.krost.unidrive.sync.ignore.IgnoreSettings =
        org.krost.unidrive.sync.ignore.UploadIgnore.settingsFor(
            honorGitignore = providers[profileName]?.honorGitignore ?: false,
            accountRules = providers[profileName]?.ignoreRules ?: emptyList(),
        )

    /** The profile's `trash_folder_name`, null when unset (the engine then names the folder "Papierkorb"). */
    fun trashFolderName(profileName: String): String? = providers[profileName]?.trashFolderName

    /** The profile's `shared_folder_name`, null when unset (the engine then names the folder "Shared"). */
    fun sharedFolderName(profileName: String): String? = providers[profileName]?.sharedFolderName

    /** Whether the profile shows the Shared view: its `shared_view`, [DEFAULT_SHARED_VIEW] when unset. */
    fun sharedView(profileName: String): Boolean = providers[profileName]?.sharedView ?: DEFAULT_SHARED_VIEW

    /** The profile's Recents view as configured: its three keys, each at its default when unset. */
    fun recents(profileName: String): RecentsSettings {
        val p = providers[profileName]
        return RecentsSettings(p?.recentsFolderName, p?.recentsView ?: DEFAULT_RECENTS_VIEW, p?.recentsLimit ?: DEFAULT_RECENTS_LIMIT)
    }

    /** The profile's Favorites view as configured: its two keys, each at its default when unset. */
    fun favorites(profileName: String): FavoritesSettings {
        val p = providers[profileName]
        return FavoritesSettings(p?.favoritesFolderName, p?.favoritesView ?: DEFAULT_FAVORITES_VIEW)
    }

    /** The built-in, [general] and profile patterns that [ExcludePatterns] accepts: the set sync and every command match (#218). */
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
        val maxPendingAttemptsOverride: Int? = null,
    )

    companion object {
        /**
         * archive#450: the hydration cache budget a profile without the key gets (#404): a negative value, which
         * [hydrationCacheMaxBytes] passes through and the hydration layer reads as "no content cache".
         */
        const val DEFAULT_HYDRATION_CACHE_MAX_BYTES: Long = -1L

        /** The floor of `poll_interval` and `min_poll_interval`, in seconds. */
        const val MIN_POLL_INTERVAL_SECONDS: Int = 5

        /**
         * Whether a profile shows the Shared view when its `shared_view` is unset. On: the daemon shows the folder only where the
         * provider declares the view (a provider without it gets no folder). The default is the owner's to change, here.
         */
        const val DEFAULT_SHARED_VIEW: Boolean = true

        /** Whether a profile shows the Recents view when its `recents_view` is unset; as for Shared, only where the provider declares it. */
        const val DEFAULT_RECENTS_VIEW: Boolean = true

        /** Whether a profile shows the Favorites view when its `favorites_view` is unset; as for Shared, only where the provider declares it. */
        const val DEFAULT_FAVORITES_VIEW: Boolean = true

        /** How many files the Recents view lists when `recents_limit` is unset; a front-end asks for the ones after them page by page. */
        const val DEFAULT_RECENTS_LIMIT: Int = 50

        /** The most `recents_limit` may be: what the server's recents route answers at most. */
        const val MAX_RECENTS_LIMIT: Int = 1000

        /**
         * archive#463: default interval of the daemon's poll for remote changes, in seconds. An incremental
         * poll is one cheap delta query per provider (Internxt: two updatedAt-filtered listings, about
         * 0.24 s on a large account; OneDrive: one delta request), the same cadence `sync --watch` uses.
         */
        const val DEFAULT_DAEMON_POLL_SECONDS: Int = 60

        /**
         * Patterns excluded from sync for every profile, before any user
         * (TOML global / per-provider / CLI --exclude) patterns. Consolidates
         * the unidrive-internal excludes (formerly hardcoded in SyncEngine)
         * with desktop/OS/editor junk that must never reach the cloud.
         * Matched by Reconciler.matchesGlob (handles **&#47;, *, ?, and
         * escapes other chars incl. dollar-sign).
         *
         * The list itself lives in the engine core ([DefaultExcludePatterns.PATTERNS],
         * #265 E1), which the mirror engine depends on; every consumer keeps this name.
         */
        val DEFAULT_EXCLUDE_PATTERNS: List<String> = DefaultExcludePatterns.PATTERNS

        private val home: String = System.getenv("HOME") ?: System.getProperty("user.home")

        /**
         * UD-407: canonical config-dir resolver, used by both the CLI and MCP
         * entry points so the same `unidrive` invocation lands on the same
         * config file regardless of how it was launched.
         *
         * Precedence (highest first):
         *  1. [explicitOverride] — the CLI's `-c/--config-dir` flag, when set.
         *  2. `UNIDRIVE_CONFIG_DIR` env var. Documented at [Main.kt:reportConfigMissing]
         *     as the workaround for MSIX-virtualised `%APPDATA%`; before
         *     UD-407 the CLI advertised but ignored it.
         *  3. `~/.config/unidrive/` if `config.toml` exists there. Lets users
         *     opt out of `%APPDATA%` per-machine without setting an env var,
         *     and converges Linux/Mac/Windows-MSIX users on the same default.
         *  4. `%APPDATA%\unidrive\` on Windows.
         *  5. `~/.config/unidrive/` as the cross-platform fallback.
         *
         * The MSIX angle: Claude Desktop and other MSIX-packaged hosts
         * redirect `%APPDATA%` reads/writes to a per-package overlay
         * (memory: project_msix_sandbox.md). A subprocess spawned from such
         * a host sees a different on-disk file at the same nominal path
         * than a native PowerShell does. Setting `UNIDRIVE_CONFIG_DIR` to a
         * non-`%APPDATA%` path (or letting `~/.config/unidrive/` win)
         * makes both views converge on the same file.
         */
        /**
         * Resolved effective value for streaming reconciliation, in
         * precedence order: CLI override > TOML key ([SyncConfig.streamingReconciliation])
         * > sync_state sentinel (`streaming_reconciliation_enabled`, written
         * by the engine after a successful streaming scan) > hard default
         * of `false`. The hard default is conservative — upgrades stay on
         * the established single-shot path until either the user explicitly
         * opts in (`--streaming-reconciliation=on` or TOML) or has at least
         * one successful streaming scan (after which the sentinel makes
         * subsequent runs default-on without re-opting).
         *
         * Takes raw inputs rather than a `SyncConfig` + DB pair so it stays
         * testable as a pure function.
         */
        fun resolveStreamingReconciliation(
            cliOverride: Boolean?,
            tomlValue: Boolean?,
            sentinel: Boolean?,
        ): Boolean = cliOverride ?: tomlValue ?: sentinel ?: false

        /** Sync-state key for the auto-flip sentinel. Written by [SyncEngine] after a successful streaming scan. */
        const val STREAMING_RECONCILIATION_SENTINEL_KEY: String = "streaming_reconciliation_enabled"

        fun defaultConfigDir(explicitOverride: Path? = null): Path =
            resolveConfigDir(
                explicitOverride = explicitOverride,
                envConfigDir = System.getenv("UNIDRIVE_CONFIG_DIR"),
                appData = System.getenv("APPDATA"),
                home = home,
                xdgConfigExists = { Files.exists(it) },
            )

        /**
         * UD-407: pure resolver, exposed for unit-testing the precedence
         * order without env-var mutation. The OS-bound [defaultConfigDir]
         * delegates here. See its doc-comment for the precedence rationale.
         */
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

        // The default sync-root directory name comes from the provider's own
        // metadata (`ProviderMetadata.syncRootDirName`), so a provider
        // self-declares any name that differs from the title-cased id. A
        // provider that doesn't set it — and any id with no discovered
        // metadata — defaults to a title-cased id (e.g. "sftp" → ~/Sftp).
        // OneDrive declares "OneDrive" to preserve existing users' ~/OneDrive
        // layout; without that, title-casing would resolve to ~/Onedrive.
        // This is the last provider-name dispatch site removed from SyncConfig.
        fun defaultSyncRoot(providerId: String): Path {
            val dirName =
                org.krost.unidrive.ProviderRegistry.getMetadata(providerId)?.syncRootDirName
                    ?: providerId.replaceFirstChar { it.uppercase() }
            return Paths.get(home, dirName)
        }

        val KNOWN_TYPES: Set<String> get() = org.krost.unidrive.ProviderRegistry.knownTypes

        // Paths-join, not string-concat: `home + "/Docs"` rendered every echoed
        // expansion as "C:\Users\alice/Docs" on Windows — half of it in the OS's
        // own separators, half in the cloud's.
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
                    mode = ProfileMode.fromConfig(section.mode), // null = modeless: the caller refuses (archive#603)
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
            // UD-282: surface ignored TOML sections (most commonly the
            // `[profiles.X]` → `[providers.X]` typo) instead of letting
            // ktoml drop them silently.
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

        /**
         * The single source of truth for "which profile does unidrive use when the user did not
         * pass `-p`?" (CLI and MCP call it, so they stay identical).
         *
         * Resolution order, the same rule as the Windows client scripts:
         *   1. `[general] default_profile = "..."`, when set and not blank.
         *   2. The ONLY configured profile, when exactly one is configured.
         *   3. Otherwise [NoDefaultProfileException]: with several profiles the message lists them
         *      (name and type) and asks for `-p`; with none it says that no profile is configured.
         * A profile of another type is never picked silently, and no profile is ever invented from
         * a provider type name.
         */
        fun resolveDefaultProfile(raw: RawSyncConfig): String {
            raw.general.default_profile?.takeIf { it.isNotBlank() }?.let { return it }
            if (raw.providers.size == 1) return raw.providers.keys.first()
            throw NoDefaultProfileException(noDefaultProfileMessage(raw))
        }

        /** [resolveDefaultProfile] over `config.toml` in [configDir]; a missing file is no profile. */
        fun resolveDefaultProfile(configDir: Path): String {
            val configFile = configDir.resolve("config.toml")
            val raw =
                if (Files.exists(configFile)) parseRaw(Files.readString(configFile), configFile.toString()) else parseRaw("[general]\n")
            return resolveDefaultProfile(raw)
        }

        /** The refusal for "no `-p`, no `default_profile`, and not exactly one profile". */
        fun noDefaultProfileMessage(raw: RawSyncConfig): String =
            if (raw.providers.isEmpty()) {
                "No profile configured: add an account first (unidrive profile add)."
            } else {
                val listed = raw.providers.entries.joinToString(", ") { (name, p) -> "$name (${p.type ?: name})" }
                "No default profile is set and several profiles are configured: $listed. " +
                    "Pass -p <name>, or set default_profile in [general] (unidrive profile default <name>)."
            }

        /**
         * archive#560 U6: the profiles' local roots must not alias each other. Two mirror profiles may
         * not share a sync root, may not nest one inside the other, may not reach the same folder
         * through different paths (a symlink alias), and two profile names may not differ only in
         * case (their profile folders, IPC sockets and cache keys would collide on a
         * case-insensitive filesystem). A mount profile's `sync_root` key is not compared: the
         * cutover left it unused, and a pending retire-or-adopt folder must not block unrelated
         * profiles. A localfs profile's `root_path` (the folder the engine reads and deletes below) is
         * compared with every sync root, its own included; two localfs profiles may share one `root_path`.
         *
         * Each root is compared both as the lexical path and as the resolved real path (symlinks
         * collapsed; a not-yet-existing path keeps its lexical form), so nesting is caught before
         * the folder exists too. Enforced by `Main` at every start and by `profile add`, before
         * anything is mutated. [caseInsensitive] defaults to the host OS; a parameter so the
         * Windows rules are testable anywhere.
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
            // #264: a hand-edited sync_root ("./Cloud", "~/x/../Cloud") must not reach the engine
            // raw: cleanEmptyParents compares against this path, and a non-normalized one never
            // equals the resolved parents it walks — the empty sync root itself and every empty
            // ancestor above it would be removed.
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
                        verifyIntegrityOverride = rp.verify_integrity,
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
                maxBandwidthKbps = general.max_bandwidth_kbps,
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
                // No explicit key: on Windows the FreeDesktop fallback (~/.local/share/Trash) is
                // neither the Recycle Bin nor purged by anything, and a root on another drive gets
                // every deleted tree copied to C: first. The emulation keeps deletions in
                // <syncRoot>/.unidrive-trash, retention-purged each pass; either key turns it off/on.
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
