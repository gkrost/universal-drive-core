package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import org.krost.unidrive.engine.BackupsNamespace
import org.krost.unidrive.engine.NameKey
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.sync.MAX_CONCURRENT_TRANSFERS as MAX_CONCURRENT_TRANSFERS_CEILING
import org.krost.unidrive.sync.MAX_CONCURRENT_LARGE_DOWNLOADS as MAX_CONCURRENT_LARGE_DOWNLOADS_CEILING
import org.krost.unidrive.sync.MAX_PENDING_ATTEMPTS as MAX_PENDING_ATTEMPTS_CEILING
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.ProfileKeyEdit
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.sync.ShowBackups
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.SyncScope
import org.krost.unidrive.sync.editProfileKey
import org.krost.unidrive.sync.escapeTomlValue
import org.krost.unidrive.sync.isValidProfileName
import picocli.CommandLine
import picocli.CommandLine.Command
import picocli.CommandLine.Model.CommandSpec
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import picocli.CommandLine.Spec
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Callable

/**
 * A refusal of a profile command, machine-readable: [token] is the stable identifier a front-end
 * switches on, [message] is for a human. Neither ever carries a secret.
 */
internal class ProfileCommandError(
    val token: String,
    message: String,
    cause: Throwable? = null,
) : Exception(message, cause)

/**
 * The profile keys `profile set` may change: the documented, non-secret ones. Everything else in a
 * profile section is either fixed at creation (`type`, `mode`), moves data (`sync_root`) or is a
 * credential, which never travels through an argument list. The registry is the single list; a
 * key that is not here is refused by name.
 */
@Suppress("TooManyFunctions") // one validator per documented key: the count is the registry's, not complexity
internal object ProfileSettings {
    const val LABEL = "label"
    const val SYNC_PATH = "sync_path"
    const val HYDRATION_CACHE_MAX_BYTES = "hydration_cache_max_bytes"
    const val VERIFY_INTEGRITY = "verify_integrity"
    const val REQUIRE_PRESENCE = "require_presence"
    const val DAEMON_POLL_SECONDS = "daemon_poll_seconds"
    const val MAX_CONCURRENT_TRANSFERS = "max_concurrent_transfers"
    const val MAX_CONCURRENT_LARGE_DOWNLOADS = "max_concurrent_large_downloads"
    const val MAX_PENDING_ATTEMPTS = "max_pending_attempts"
    const val MAX_DOWNLOAD_KBPS = "max_download_kbps"
    const val MAX_UPLOAD_KBPS = "max_upload_kbps"
    const val HONOR_GITIGNORE = "honor_gitignore"
    const val IGNORE_RULES = "ignore_rules"
    const val TRASH_FOLDER_NAME = "trash_folder_name"
    const val BACKUPS_FOLDER_NAME = "backups_folder_name"
    const val SHOW_BACKUPS = "show_backups"
    const val SHARED_FOLDER_NAME = "shared_folder_name"
    const val SHARED_VIEW = "shared_view"
    const val RECENTS_FOLDER_NAME = "recents_folder_name"
    const val RECENTS_VIEW = "recents_view"
    const val RECENTS_LIMIT = "recents_limit"
    const val FAVORITES_FOLDER_NAME = "favorites_folder_name"
    const val FAVORITES_VIEW = "favorites_view"
    const val AUTHORITY_URL = "authority_url"
    const val APPLICATION_ID = "application_id"
    const val XTRA_ENCRYPTION = "xtra_encryption"
    const val XTRA_ALGORITHM = "xtra_algorithm"

    /** Upper bound of the `ignore_rules` input, in characters; far above any real rule list. */
    const val IGNORE_RULES_MAX_CHARS = 64 * 1024

    class Spec(
        val key: String,
        /** One line for the `settable` list of the JSON replies. */
        val description: String,
        /** Whether a running daemon has to be restarted for the change to count. */
        val needsDaemonRestart: Boolean,
        /** The TOML value literal for the raw argument; throws [ProfileCommandError] `invalid_value`. */
        val toToml: (profile: String, raw: String) -> String,
        /** The key's current value in the parsed config; JSON null when unset. */
        val read: (RawProvider) -> JsonElement,
        /** The value is a block of text read from standard input, not an argument (patterns would not survive a command line). */
        val fromStdin: Boolean = false,
    )

    val SPECS: List<Spec> =
        listOf(
            Spec(
                key = LABEL,
                description = "free display text (stored as typed; the profile name stays the identity)",
                needsDaemonRestart = false,
                toToml = { _, raw -> "\"${escapeTomlValue(raw)}\"" },
                read = { it.label?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = SYNC_PATH,
                description = "remote subtree(s) to sync: one absolute path, or a JSON array of them",
                needsDaemonRestart = true,
                toToml = { profile, raw -> syncPathToml(profile, raw) },
                read = { rp -> rp.sync_path?.let { JsonArray(it.map(::JsonPrimitive)) } ?: JsonNull },
            ),
            Spec(
                key = HYDRATION_CACHE_MAX_BYTES,
                description = "hydration cache budget in bytes; 0 = unlimited, below 0 = no content cache (the default)",
                needsDaemonRestart = true,
                toToml = { _, raw ->
                    // A whole number of bytes; below 0 = no content cache, 0 = unlimited (#404).
                    val n =
                        raw.trim()
                            .takeIf { it.isNotEmpty() && (it[0] == '-' || it[0].isDigit()) && it.drop(1).all(Char::isDigit) }
                            ?.toLongOrNull()
                    if (n == null) {
                        throw ProfileCommandError(
                            "invalid_value",
                            "$HYDRATION_CACHE_MAX_BYTES must be a whole number of bytes " +
                                "(below 0 disables the cache, 0 is unlimited), got '$raw'",
                        )
                    }
                    n.toString()
                },
                read = { rp -> rp.hydration_cache_max_bytes?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = DAEMON_POLL_SECONDS,
                description = "seconds between cloud polls of the daemon; 0 = off",
                needsDaemonRestart = true,
                toToml = { _, raw -> nonNegative(DAEMON_POLL_SECONDS, raw, Int.MAX_VALUE.toLong()).toString() },
                read = { rp -> rp.daemon_poll_seconds?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = VERIFY_INTEGRITY,
                description = "Check downloaded files against the provider's recorded hash when available. An unset profile inherits [general].verify_integrity, which defaults to false.",
                needsDaemonRestart = true,
                toToml = { _, raw -> booleanToml(VERIFY_INTEGRITY, raw) },
                read = { rp -> rp.verify_integrity?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = REQUIRE_PRESENCE,
                description = "presence proofs this profile's daemon asks for: off, destructive or admin. The profile's own value wins over " +
                    "[general].require_presence, off included; an unset profile inherits [general], which defaults to off.",
                needsDaemonRestart = true,
                toToml = { _, raw -> requirePresenceToml(raw) },
                read = { rp -> rp.require_presence?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = MAX_CONCURRENT_TRANSFERS,
                description =
                    "the daemon's transfer budget for this profile (the sync pass and the mount's uploads together), " +
                        "a whole number from 1 to $MAX_CONCURRENT_TRANSFERS_CEILING (unset = the provider's audited cap)",
                needsDaemonRestart = true,
                toToml = { _, raw -> maxConcurrentTransfersToml(raw) },
                read = { rp -> rp.max_concurrent_transfers?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = MAX_CONCURRENT_LARGE_DOWNLOADS,
                description =
                    "the large-file width of the downloads' budget for this profile, " +
                        "a whole number from 1 to $MAX_CONCURRENT_LARGE_DOWNLOADS_CEILING (unset = the provider's audited cap)",
                needsDaemonRestart = true,
                toToml = { _, raw -> maxConcurrentLargeDownloadsToml(raw) },
                read = { rp -> rp.max_concurrent_large_downloads?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = MAX_PENDING_ATTEMPTS,
                description = "Maximum total attempts to apply a remote delete, folder creation, or move locally, including the first attempt. " +
                    "A value of 1 allows zero retries. Range 1 to $MAX_PENDING_ATTEMPTS_CEILING. Default 8.",
                needsDaemonRestart = true,
                toToml = { _, raw -> maxPendingAttemptsToml(raw) },
                read = { rp -> rp.max_pending_attempts?.let(::JsonPrimitive) ?: JsonNull },
            ),
            bandwidthSpec(MAX_DOWNLOAD_KBPS, "downloads") { it.max_download_kbps },
            bandwidthSpec(MAX_UPLOAD_KBPS, "uploads") { it.max_upload_kbps },
            Spec(
                key = HONOR_GITIGNORE,
                description = "also read .gitignore files as upload ignore rules: true or false (default false)",
                needsDaemonRestart = true,
                toToml = { _, raw -> booleanToml(HONOR_GITIGNORE, raw) },
                read = { rp -> JsonPrimitive(rp.honor_gitignore ?: false) },
            ),
            Spec(
                key = IGNORE_RULES,
                description = "the account's own upload ignore rules, git syntax, one per line from standard input; empty input clears them",
                needsDaemonRestart = true,
                toToml = { _, raw -> ignoreRulesToml(raw) },
                read = { rp -> JsonArray(rp.ignore_rules.orEmpty().map(::JsonPrimitive)) },
                fromStdin = true,
            ),
            Spec(
                key = TRASH_FOLDER_NAME,
                description = "name of the read-only folder that shows the provider's trash, one folder name (default Papierkorb)",
                needsDaemonRestart = true,
                toToml = { _, raw -> folderNameToml(TRASH_FOLDER_NAME, raw) },
                read = { rp -> rp.trash_folder_name?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = BACKUPS_FOLDER_NAME,
                description = "name of the read-only folder that shows the account's backups, one folder name (default Backups); must not be the trash folder's name",
                needsDaemonRestart = true,
                toToml = { _, raw -> folderNameToml(BACKUPS_FOLDER_NAME, raw) },
                read = { rp -> rp.backups_folder_name?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = SHOW_BACKUPS,
                description = "show the backups folder: auto, true or false (unset stays off, not auto)",
                needsDaemonRestart = true,
                toToml = { _, raw -> showBackupsToml(raw) },
                read = { rp ->
                    when (rp.show_backups) {
                        null -> JsonNull
                        ShowBackups.AUTO -> JsonPrimitive("auto")
                        ShowBackups.ON -> JsonPrimitive(true)
                        ShowBackups.OFF -> JsonPrimitive(false)
                    }
                },
            ),
            Spec(
                key = SHARED_FOLDER_NAME,
                description = "name of the read-only folder that lists the items the account shares, one folder name (default Shared)",
                needsDaemonRestart = true,
                toToml = { _, raw -> folderNameToml(SHARED_FOLDER_NAME, raw) },
                read = { rp -> rp.shared_folder_name?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = SHARED_VIEW,
                description = "show the read-only folder that lists the items the account shares: true or false (default ${SyncConfig.DEFAULT_SHARED_VIEW})",
                needsDaemonRestart = true,
                toToml = { _, raw -> booleanToml(SHARED_VIEW, raw) },
                read = { rp -> JsonPrimitive(rp.shared_view ?: SyncConfig.DEFAULT_SHARED_VIEW) },
            ),
            Spec(
                key = RECENTS_FOLDER_NAME,
                description = "name of the read-only folder that lists the files the account changed most recently, one folder name (default Recents)",
                needsDaemonRestart = true,
                toToml = { _, raw -> folderNameToml(RECENTS_FOLDER_NAME, raw) },
                read = { rp -> rp.recents_folder_name?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = RECENTS_VIEW,
                description = "show the read-only folder that lists the files the account changed most recently: true or false (default ${SyncConfig.DEFAULT_RECENTS_VIEW})",
                needsDaemonRestart = true,
                toToml = { _, raw -> booleanToml(RECENTS_VIEW, raw) },
                read = { rp -> JsonPrimitive(rp.recents_view ?: SyncConfig.DEFAULT_RECENTS_VIEW) },
            ),
            Spec(
                key = RECENTS_LIMIT,
                description = "how many files the Recents folder lists at most, 1 to ${SyncConfig.MAX_RECENTS_LIMIT} (default ${SyncConfig.DEFAULT_RECENTS_LIMIT})",
                needsDaemonRestart = true,
                toToml = { _, raw -> recentsLimitToml(raw) },
                read = { rp -> JsonPrimitive(rp.recents_limit ?: SyncConfig.DEFAULT_RECENTS_LIMIT) },
            ),
            Spec(
                key = FAVORITES_FOLDER_NAME,
                description = "name of the read-only folder that lists the files the account marked as favorites, one folder name (default Favorites)",
                needsDaemonRestart = true,
                toToml = { _, raw -> folderNameToml(FAVORITES_FOLDER_NAME, raw) },
                read = { rp -> rp.favorites_folder_name?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = FAVORITES_VIEW,
                description = "show the read-only folder that lists the files the account marked as favorites: true or false (default ${SyncConfig.DEFAULT_FAVORITES_VIEW})",
                needsDaemonRestart = true,
                toToml = { _, raw -> booleanToml(FAVORITES_VIEW, raw) },
                read = { rp -> JsonPrimitive(rp.favorites_view ?: SyncConfig.DEFAULT_FAVORITES_VIEW) },
            ),
            Spec(
                key = AUTHORITY_URL,
                description = "the Microsoft authority a OneDrive profile signs in at: an https://login.microsoftonline.com/{segment}/oauth2/v2.0 address; unset is the personal default, organizations signs in with a work or school account",
                needsDaemonRestart = true,
                toToml = { _, raw -> authorityUrlToml(AUTHORITY_URL, raw) },
                read = { rp -> rp.authority_url?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = APPLICATION_ID,
                description = "the Microsoft app registration (client) id a OneDrive profile signs in with: a GUID; unset is this build's own registration (for forks and redistributors that register their own public client)",
                needsDaemonRestart = true,
                toToml = { _, raw -> applicationIdToml(APPLICATION_ID, raw) },
                read = { rp -> rp.application_id?.let(::JsonPrimitive) ?: JsonNull },
            ),
            Spec(
                key = XTRA_ENCRYPTION,
                description = "client-side encryption of this profile's file content: true or false (default false); the key must already exist beside config.toml (unidrive xtra init, xtra init-age or xtra init-tink, per algorithm)",
                needsDaemonRestart = true,
                toToml = { _, raw -> booleanToml(XTRA_ENCRYPTION, raw) },
                read = { rp -> JsonPrimitive(rp.xtra_encryption ?: false) },
            ),
            Spec(
                key = XTRA_ALGORITHM,
                description = "the X-tra content algorithm when xtra_encryption is on: aes-gcm-sym, aes-gcm, age-v1, tink-aes-gcm or aes-gcm-pq (unset reads as aes-gcm; turning xtra_encryption on for a new profile writes aes-gcm-sym); switching does not re-encrypt files already stored",
                needsDaemonRestart = true,
                toToml = { _, raw -> xtraAlgorithmToml(raw) },
                read = { rp -> JsonPrimitive(effectiveXtraAlgorithm(rp)) },
            ),
            Spec(
                key = XtraNameEncryption.KEY,
                description = "encryption of file and folder names and of the folder tree on top of xtra_encryption: true or false (default false); " +
                    "turning it on needs ${XtraNameEncryption.ACK_OPTION} <version> after reading `unidrive xtra name-disclaimer`, " +
                    "xtra_encryption with aes-gcm-sym and a profile that has not synced yet",
                needsDaemonRestart = true,
                toToml = { _, raw -> booleanToml(XtraNameEncryption.KEY, raw) },
                read = { rp -> JsonPrimitive(rp.xtra_name_encryption ?: false) },
            ),
        )

    private val byKey = SPECS.associateBy { it.key }

    /** Every key a profile section can carry, from the config model itself. */
    private val knownKeys: Set<String> =
        RawProvider.serializer().descriptor.let { d -> (0 until d.elementsCount).map { d.getElementName(it) }.toSet() }

    /**
     * The spec for [key], or the refusal: `unknown_key` for a name the config does not have at all,
     * `key_not_settable` for one it has but this command will not touch.
     */
    fun specFor(key: String): Spec {
        byKey[key]?.let { return it }
        val settable = byKey.keys.joinToString(", ")
        // #1247: include_shared is retired; the refusal names it as such.
        val (code, text) =
            when {
                key == "include_shared" -> "key_retired" to "'include_shared' is retired: add a shortcut to My files in OneDrive to sync a shared item"
                key in knownKeys -> "key_not_settable" to "'$key' cannot be changed with 'profile set'. Settable keys: $settable"
                else -> "unknown_key" to "'$key' is not a profile key. Settable keys: $settable"
            }
        throw ProfileCommandError(code, text)
    }

    private fun bandwidthSpec(
        key: String,
        transfers: String,
        read: (RawProvider) -> Int?,
    ) = Spec(
        key = key,
        description = "cap of this profile's $transfers in KiB/s, 0 = no cap; an unset profile inherits [general].$key, " +
            "else the $transfers share [general].max_bandwidth_kbps",
        needsDaemonRestart = true,
        toToml = { _, raw -> nonNegative(key, raw, Int.MAX_VALUE.toLong()).toString() },
        read = { rp -> read(rp)?.let(::JsonPrimitive) ?: JsonNull },
    )

    private fun nonNegative(
        key: String,
        raw: String,
        max: Long,
    ): Long {
        val n = raw.trim().takeIf { it.isNotEmpty() && it.all(Char::isDigit) }?.toLongOrNull()
        if (n == null || n > max) {
            throw ProfileCommandError("invalid_value", "$key must be a whole number from 0 to $max, got '$raw'")
        }
        return n
    }

    // The key of a read-only virtual folder: one folder name, the rule of every such folder.
    private fun folderNameToml(
        key: String,
        raw: String,
    ): String {
        if (!TrashNamespace.isUsableName(raw)) {
            throw ProfileCommandError(
                "invalid_value",
                "$key must be one folder name: not empty, at most 100 characters, none of < > : \" / \\ | ? *, " +
                    "no control character, not . or .., no trailing dot, not a Windows device name (NUL, COM1, ...)",
            )
        }
        return "\"${escapeTomlValue(raw.trim())}\""
    }

    private fun showBackupsToml(raw: String): String =
        when (raw.trim().lowercase()) {
            "auto" -> "\"auto\""
            "true" -> "true"
            "false" -> "false"
            else -> throw ProfileCommandError("invalid_value", "$SHOW_BACKUPS must be auto, true or false, got '$raw'")
        }

    /** The stored algorithm name trimmed and lower-cased; null when unset or blank. */
    fun storedXtraAlgorithm(rp: RawProvider): String? = rp.xtra_algorithm?.trim()?.lowercase()?.takeIf { it.isNotEmpty() }

    /** The algorithm a profile runs with: the stored name, aes-gcm ([XtraAlgorithm.UNSET_DEFAULT]) when unset. */
    fun effectiveXtraAlgorithm(rp: RawProvider): String = storedXtraAlgorithm(rp) ?: XtraAlgorithm.UNSET_DEFAULT.configName

    /**
     * [editedText] plus `xtra_algorithm = "aes-gcm-sym"` when the edit turns encryption on for a new profile (owner
     * decision, #1006): one that names no algorithm, had encryption off and has no sync state. A profile with sync
     * state (reachable only with --force) keeps reading as aes-gcm, which earlier encrypted files of it were written
     * with; one that already runs encrypted is never rewritten.
     */
    fun withNewProfileAlgorithm(
        key: String,
        current: RawProvider,
        editedText: String,
        name: String,
        configDir: Path,
    ): String {
        if (key != XTRA_ENCRYPTION || current.xtra_encryption == true || storedXtraAlgorithm(current) != null) return editedText
        if (hasSyncState(configDir.resolve(name))) return editedText
        val turnsOn = runCatching { SyncConfig.parseRaw(editedText).providers[name]?.xtra_encryption == true }.getOrDefault(false)
        if (!turnsOn) return editedText
        val line = "$XTRA_ALGORITHM = \"${XtraAlgorithm.NEW_KEY_DEFAULT.configName}\""
        return (editProfileKey(editedText, name, XTRA_ALGORITHM, line) as? ProfileKeyEdit.Edited)?.text ?: editedText
    }

    /** The key file the effective algorithm needs, beside config.toml. */
    fun xtraKeyFile(
        configDir: Path,
        algorithm: String,
    ): Path = configDir.resolve((XtraAlgorithm.named(algorithm) ?: XtraAlgorithm.UNSET_DEFAULT).keyFileName)

    /** Whether the profile has sync state: a non-empty state.db (or its WAL) in the profile's folder. */
    fun hasSyncState(profileDir: Path): Boolean =
        listOf("state.db", "state.db-wal").any { f ->
            val p = profileDir.resolve(f)
            Files.isRegularFile(p) && runCatching { Files.size(p) > 0 }.getOrDefault(true)
        }

    /**
     * The guards of an xtra_encryption / xtra_algorithm edit. `state_present`: the effective value changes while the
     * profile has sync state, unless [force] (stored files are not re-encrypted); an edit that leaves the effective value
     * as it is, or unsets a key to its current default, is not a change. `key_missing`: the profile would end up with
     * encryption on and the key file of its effective algorithm is not beside config.toml; [force] does not waive it.
     */
    fun checkXtraEdit(
        key: String,
        spec: Spec,
        current: RawProvider,
        edited: RawProvider,
        configDir: Path,
        profile: String,
        force: Boolean,
    ) {
        if (key != XTRA_ENCRYPTION && key != XTRA_ALGORITHM) return
        if (!force && spec.read(current) != spec.read(edited) && hasSyncState(configDir.resolve(profile))) {
            throw ProfileCommandError(
                "state_present",
                "profile '$profile' already has sync state; changing $key does not re-encrypt the files already stored. " +
                    "Pass --force to change it anyway.",
            )
        }
        if (edited.xtra_encryption != true) return
        val algorithm = effectiveXtraAlgorithm(edited)
        val keyFile = xtraKeyFile(configDir, algorithm)
        if (!Files.exists(keyFile)) {
            val init = (XtraAlgorithm.named(algorithm) ?: XtraAlgorithm.UNSET_DEFAULT).initCommand
            throw ProfileCommandError(
                "key_missing",
                "xtra_encryption would be on with $algorithm but ${keyFile.fileName} does not exist beside config.toml; " +
                    "create it first with `$init`.",
            )
        }
    }

    private fun requirePresenceToml(raw: String): String {
        val policy =
            org.krost.unidrive.sync.PresencePolicy.entries.firstOrNull { it.wire == raw.trim().lowercase() }
                ?: throw ProfileCommandError("invalid_value", "$REQUIRE_PRESENCE must be off, destructive or admin, got '$raw'")
        return "\"${policy.wire}\""
    }

    private fun xtraAlgorithmToml(raw: String): String {
        val algorithm =
            XtraAlgorithm.named(raw.trim().lowercase()) ?: throw ProfileCommandError(
                "invalid_value",
                "$XTRA_ALGORITHM must be one of ${XtraAlgorithm.entries.joinToString(", ") { it.configName }}, got '$raw'",
            )
        return "\"${algorithm.configName}\""
    }

    /**
     * The trash folder and the backups folder must not share a name. Compared after the edit and before the file is
     * written: each side is the configured name, or Papierkorb / Backups when that key is unset. [key] is the one being
     * changed; the refusal names the other key.
     */
    internal fun refuseSharedVirtualRoot(
        key: String,
        rp: RawProvider,
    ) {
        if (key != TRASH_FOLDER_NAME && key != BACKUPS_FOLDER_NAME) return
        val trashRaw = rp.trash_folder_name?.trim().orEmpty()
        val trash = if (TrashNamespace.isUsableName(trashRaw)) PathNormalizer.nfc(trashRaw) else TrashNamespace.DEFAULT_NAME
        val backupsRaw = rp.backups_folder_name?.trim().orEmpty()
        val backups = if (TrashNamespace.isUsableName(backupsRaw)) PathNormalizer.nfc(backupsRaw) else BackupsNamespace.DEFAULT_NAME
        val same = NameKey.of(trash, NameKey.platformFoldsCase) == NameKey.of(backups, NameKey.platformFoldsCase)
        if (!same) return
        val otherKey = if (key == TRASH_FOLDER_NAME) BACKUPS_FOLDER_NAME else TRASH_FOLDER_NAME
        val otherName = if (key == TRASH_FOLDER_NAME) backups else trash
        throw ProfileCommandError(
            "invalid_value",
            "$key collides with $otherKey (\"$otherName\"): the trash folder and the backups folder must not share a name",
        )
    }

    private fun recentsLimitToml(raw: String): String {
        val n = nonNegative(RECENTS_LIMIT, raw, SyncConfig.MAX_RECENTS_LIMIT.toLong())
        if (n < 1) {
            throw ProfileCommandError("invalid_value", "$RECENTS_LIMIT must be a whole number from 1 to ${SyncConfig.MAX_RECENTS_LIMIT}, got '$raw'")
        }
        return n.toString()
    }

    // `max_concurrent_transfers`: the range the config parser enforces (SyncConfig.kt's validateDaemonLimit
    // call, 1..MAX_CONCURRENT_TRANSFERS_CEILING from SyncConfigLimits.kt), so a value this refuses and a
    // value the parser refuses are the same set. Its own digits check instead of `nonNegative`: that one's
    // refusal says "from 0", and this key's floor is 1, so every refusal here names the real bound.
    private fun maxConcurrentTransfersToml(raw: String): String {
        val n = raw.trim().takeIf { it.isNotEmpty() && it.all(Char::isDigit) }?.toLongOrNull()
        if (n == null || n < 1 || n > MAX_CONCURRENT_TRANSFERS_CEILING.toLong()) {
            throw ProfileCommandError(
                "invalid_value",
                "$MAX_CONCURRENT_TRANSFERS must be a whole number from 1 to $MAX_CONCURRENT_TRANSFERS_CEILING, got '$raw'",
            )
        }
        return n.toString()
    }

    // `max_concurrent_large_downloads`: the range the config parser enforces (SyncConfigLimits.kt's
    // MAX_CONCURRENT_LARGE_DOWNLOADS), so a value this refuses and a value the parser refuses are the same set.
    private fun maxConcurrentLargeDownloadsToml(raw: String): String {
        val n = raw.trim().takeIf { it.isNotEmpty() && it.all(Char::isDigit) }?.toLongOrNull()
        if (n == null || n < 1 || n > MAX_CONCURRENT_LARGE_DOWNLOADS_CEILING.toLong()) {
            throw ProfileCommandError(
                "invalid_value",
                "$MAX_CONCURRENT_LARGE_DOWNLOADS must be a whole number from 1 to $MAX_CONCURRENT_LARGE_DOWNLOADS_CEILING, got '$raw'",
            )
        }
        return n.toString()
    }

    private fun maxPendingAttemptsToml(raw: String): String {
        val n = raw.trim().takeIf { it.isNotEmpty() && it.all(Char::isDigit) }?.toLongOrNull()
        if (n == null || n < 1 || n > MAX_PENDING_ATTEMPTS_CEILING.toLong()) {
            throw ProfileCommandError(
                "invalid_value",
                "$MAX_PENDING_ATTEMPTS must be a whole number from 1 to $MAX_PENDING_ATTEMPTS_CEILING, got '$raw'",
            )
        }
        return n.toString()
    }

    private fun booleanToml(
        key: String,
        raw: String,
    ): String =
        when (raw.trim().lowercase()) {
            "true" -> "true"
            "false" -> "false"
            else -> throw ProfileCommandError("invalid_value", "$key must be true or false, got '$raw'")
        }

    /**
     * The Microsoft authority a OneDrive profile signs in at: exactly `https://login.microsoftonline.com/{segment}/oauth2/v2.0`,
     * with one tenant segment (organizations, a tenant id or domain) and nothing else — no query, fragment, user info or port,
     * and no trailing slash, which would double the one the token calls append. The device-code sign-in, the token endpoint and
     * the admin-consent URL all derive from it, so anything else here would break the sign-in far from the typo.
     */
    private fun authorityUrlToml(
        key: String,
        raw: String,
    ): String {
        val value = raw.trim().trimEnd('/')
        val uri =
            try {
                java.net.URI(value)
            } catch (_: Exception) {
                null
            }
        val segments = uri?.rawPath?.trimEnd('/')?.split('/')?.filter(String::isNotEmpty).orEmpty()
        val ok =
            uri != null &&
                uri.scheme?.lowercase() == "https" &&
                uri.host?.lowercase() == "login.microsoftonline.com" &&
                uri.port == -1 &&
                uri.userInfo == null &&
                uri.rawQuery == null &&
                uri.fragment == null &&
                segments.size == 3 &&
                segments[1] == "oauth2" &&
                segments[2] == "v2.0" &&
                segments[0].isNotEmpty()
        if (!ok) {
            throw ProfileCommandError(
                "invalid_value",
                "$key must be an https://login.microsoftonline.com/{segment}/oauth2/v2.0 address " +
                    "(organizations signs in with a work or school account), got '$raw'",
            )
        }
        return "\"${escapeTomlValue(value)}\""
    }

    private fun applicationIdToml(
        key: String,
        raw: String,
    ): String {
        // The id names the registration every sign-in and token request carries, so a typo would break the sign-in far away.
        val value = raw.trim()
        val guid = Regex("""^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$""")
        if (!guid.matches(value)) {
            throw ProfileCommandError(
                "invalid_value",
                "$key must be a Microsoft app registration (client) id GUID, got '$raw'",
            )
        }
        return "\"${escapeTomlValue(value)}\""
    }

    /**
     * The rules in [text], one per line (CRLF or LF); blank lines carry no rule and are dropped. Patterns are kept as
     * typed, since git's syntax has no invalid pattern; only control characters and an oversized input are refused.
     */
    fun ignoreRuleLines(text: String): List<String> {
        if (text.length > IGNORE_RULES_MAX_CHARS) {
            throw ProfileCommandError("invalid_value", "$IGNORE_RULES is larger than $IGNORE_RULES_MAX_CHARS characters")
        }
        val rules = text.split('\n').map { it.removeSuffix("\r") }.filter { it.isNotBlank() }
        if (rules.any { line -> line.any { it < ' ' || it == '\u007f' } }) {
            throw ProfileCommandError("invalid_value", "$IGNORE_RULES must not contain control characters")
        }
        return rules
    }

    private fun ignoreRulesToml(raw: String): String =
        ignoreRuleLines(raw).joinToString(", ", "[", "]") { "\"${escapeTomlValue(it)}\"" }

    private fun syncPathToml(
        profile: String,
        raw: String,
    ): String {
        val isList = raw.trimStart().startsWith("[")
        val entries =
            if (isList) {
                try {
                    Json.parseToJsonElement(raw).jsonArray.map {
                        val p = it.jsonPrimitive
                        require(p.isString)
                        p.content
                    }
                } catch (_: Exception) {
                    throw ProfileCommandError("invalid_value", "$SYNC_PATH: a list must be a JSON array of strings, e.g. [\"/a\",\"/b\"]")
                }
            } else {
                listOf(raw)
            }
        if (entries.isEmpty()) {
            throw ProfileCommandError("invalid_value", "$SYNC_PATH: the list is empty; use --unset to sync the whole drive")
        }
        try {
            SyncScope.fromConfig(entries, profile)
        } catch (e: IllegalArgumentException) {
            throw ProfileCommandError("invalid_value", e.message ?: "$SYNC_PATH is invalid")
        }
        val quoted = entries.map { "\"${escapeTomlValue(it)}\"" }
        return if (isList) quoted.joinToString(", ", "[", "]") else quoted.single()
    }
}

/** One compact JSON object on stdout: the shared reply shape of the machine-readable profile commands. */
internal fun printJson(obj: JsonObject) = println(obj.toString())

/** The `{"ok":false,"error":token,"message":...}` reply. */
internal fun errorJson(e: ProfileCommandError): JsonObject =
    buildJsonObject {
        put("ok", false)
        put("error", e.token)
        put("message", e.message ?: e.token)
    }

/** Writes [text] to [target] through a sibling temp file, so a reader never sees half a config. */
internal fun writeConfigAtomically(
    target: Path,
    text: String,
) = ConfigFileTransaction.writeAtomically(target, text)

// -- profile set ---------------------------------------------------------------

@Command(
    name = "set",
    description = [
        "Change one documented key of a profile in config.toml (label, sync_path, hydration_cache_max_bytes, verify_integrity, require_presence, " +
            "daemon_poll_seconds, max_concurrent_transfers, max_concurrent_large_downloads, max_pending_attempts, max_download_kbps, max_upload_kbps, honor_gitignore, ignore_rules, trash_folder_name, backups_folder_name, show_backups, shared_folder_name, shared_view, recents_folder_name, recents_view, recents_limit, favorites_folder_name, favorites_view, xtra_encryption, xtra_algorithm, xtra_name_encryption, authority_url, application_id). " +
            "ignore_rules takes its rules from standard input, " +
            "one per line (an empty input clears them), not from an argument. Credentials and fixed keys (type, mode, sync_root) are refused. " +
            "max_pending_attempts caps total attempts to apply a remote delete, folder creation, or move locally, including the first attempt. A value of 1 allows zero retries. A move is tried in every sync all the same; at the limit it warns. " +
            "A running daemon does not reload the config: restart it.",
        "--all instead of a profile name changes every configured profile in one write: all of them or none. It refuses " +
            "xtra_encryption, xtra_algorithm and xtra_name_encryption, and it sets authority_url and application_id only when every profile is a OneDrive one; --unset removes them from any mix.",
        "verify_integrity checks downloaded files against the provider's recorded hash when available. " +
            "An unset profile inherits [general].verify_integrity, which defaults to false.",
        "require_presence (off, destructive, admin) wins over [general].require_presence for this profile, off included; " +
            "--unset makes the profile inherit [general] again.",
    ],
    mixinStandardHelpOptions = true,
    customSynopsis = [
        "unidrive profile set [--unset] [--force] [--json] <name> <key> [<value>]",
        "unidrive profile set --all [--unset] [--json] <key> [<value>]",
    ],
)
class ProfileSetCommand : Callable<Int> {
    @ParentCommand
    lateinit var profileCmd: ProfileCommand

    @Parameters(index = "0", paramLabel = "<name>", description = ["Profile name (the immutable id); not with --all"])
    lateinit var first: String

    @Parameters(index = "1", arity = "0..1", paramLabel = "<key>", description = ["Key to change"])
    var second: String? = null

    @Parameters(index = "2", arity = "0..1", paramLabel = "<value>", description = ["New value (omit with --unset; ignore_rules reads standard input)"])
    var third: String? = null

    @Spec
    lateinit var command: CommandSpec

    @Option(names = ["--all"], description = ["Change the key in every configured profile, all or none; takes no profile name"])
    var all: Boolean = false

    private val key: String get() = if (all) first else second!!

    private val value: String? get() = if (all) second else third

    @Option(names = ["--unset"], description = ["Remove the key instead of setting it"])
    var unset: Boolean = false

    @Option(
        names = ["--force"],
        description = ["Change xtra_encryption / xtra_algorithm although the profile has sync state, or turn xtra_encryption on although the remote is not empty or cannot be listed (stored files are not re-encrypted)"],
    )
    var force: Boolean = false

    @Option(
        names = [XtraNameEncryption.ACK_OPTION],
        paramLabel = "<version>",
        description = [
            "Turning xtra_name_encryption on, or re-accepting while it is on: the version of the disclaimer you read and accept (unidrive xtra name-disclaimer)",
        ],
    )
    var acknowledgeDisclaimer: Int? = null

    @Option(names = ["--json"], description = ["Print the result (or the refusal) as one JSON object on stdout"])
    var json: Boolean = false

    override fun call(): Int {
        if (!all && second == null) throw CommandLine.ParameterException(command.commandLine(), "Missing required parameter: '<key>'")
        return try {
            val result = applyChange()
            if (json) {
                printJson(result)
            } else {
                val target = if (all) "All profiles" else "Profile '$first'"
                println("$target: ${if (unset) "unset" else "set"} $key. ${result.getValue("message").jsonPrimitive.content}")
            }
            0
        } catch (e: ProfileCommandError) {
            if (json) printJson(errorJson(e)) else System.err.println("Error: ${e.message}")
            1
        }
    }

    private fun readStdinText(): String =
        System.`in`.readNBytes(ProfileSettings.IGNORE_RULES_MAX_CHARS * 4 + 1).toString(Charsets.UTF_8)

    private fun applyChange(): JsonObject {
        val configPath = profileCmd.parent.configBaseDir().resolve("config.toml")
        return ConfigFileTransaction.withLock(configPath) {
        if (all) ProfileSetAll.refuseProfileName(first, third, configPath)
        val spec = ProfileSettings.specFor(key)
        if (all) ProfileSetAll.refuseOptions(key, force, acknowledgeDisclaimer)
        if (!all && !isValidProfileName(first)) {
            throw ProfileCommandError("invalid_profile_name", "'$first' is not a valid profile name")
        }
        if (spec.fromStdin && value != null) {
            throw ProfileCommandError("invalid_value", "$key is read from standard input, one rule per line; pass no value")
        }
        if (!unset && value == null && !spec.fromStdin) {
            throw ProfileCommandError("missing_value", "a value is required for $key (or pass --unset)")
        }
        if (unset && value != null) {
            throw ProfileCommandError("invalid_value", "--unset takes no value")
        }
        if (!Files.exists(configPath)) {
            throw ProfileCommandError("config_not_found", "no config.toml in ${configPath.parent}")
        }
        val text = Files.readString(configPath)
        val raw =
            try {
                SyncConfig.parseRaw(text, configPath.toString())
            } catch (_: Exception) {
                // The parser's message can quote the offending config line, which may hold a credential.
                throw ProfileCommandError("config_invalid", "config.toml could not be parsed")
            }

        val input = if (spec.fromStdin && !unset) readStdinText() else value
        if (spec.fromStdin && input != null && ProfileSettings.ignoreRuleLines(input).isEmpty()) unset = true
        val request = ProfileSetRequest(spec, input.takeUnless { unset }, configPath, force, acknowledgeDisclaimer)
        val main = profileCmd.parent
        val edits =
            if (all) {
                ProfileSetAll.plan(main, request, text, raw)
            } else {
                val current = raw.providers[first] ?: throw ProfileCommandError("profile_not_found", "profile '$first' is not configured")
                listOf(planProfileEdit(main, request, text, first, current))
            }
        try {
            writeConfigAtomically(configPath, edits.last().text)
        } catch (e: IOException) {
            throw ProfileCommandError("write_failed", "config.toml could not be written: ${e.javaClass.simpleName}")
        }
        for (edit in edits) {
            val profileDir = configPath.parent.resolve(edit.profile)
            // #1041: the deliberate way on or off, so the profile's marker follows it (a hand edit of config.toml does not).
            if (key == ProfileSettings.XTRA_ENCRYPTION) {
                if (edit.edited.xtra_encryption == true) XtraEncryptionMarker.set(profileDir) else XtraEncryptionMarker.clear(profileDir)
            }
            XtraNamesMarker.follow(key, edit.edited, profileDir)
        }

        profileSetReply(spec, edits, all)
        }
    }
}
