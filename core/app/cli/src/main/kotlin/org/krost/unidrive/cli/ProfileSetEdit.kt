package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.sync.ProfileKeyEdit
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.sync.RawSyncConfig
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.editProfileKey
import java.nio.file.Files
import java.nio.file.Path

/** What one `profile set` asks for, the same for every profile it touches. */
internal class ProfileSetRequest(
    val spec: ProfileSettings.Spec,
    /** The raw value; null removes the key. */
    val input: String?,
    val configPath: Path,
    val force: Boolean,
    val acknowledge: Int?,
) {
    val key: String get() = spec.key
}

/** One profile's validated edit; [text] is the whole config with it applied, nothing written yet. */
internal class ProfileEdit(
    val profile: String,
    val text: String,
    val current: RawProvider,
    val edited: RawProvider,
)

/**
 * Edits [request]'s key of profile [name] in [text] and runs every guard of the edit; throws [ProfileCommandError].
 * [current] is the profile's section before the edit.
 */
internal fun planProfileEdit(
    main: Main,
    request: ProfileSetRequest,
    text: String,
    name: String,
    current: RawProvider,
): ProfileEdit {
    val key = request.key
    val configDir = request.configPath.parent
    val line = request.input?.let { "$key = ${request.spec.toToml(name, it)}" }
    val edited =
        when (val r = editProfileKey(text, name, key, line)) {
            is ProfileKeyEdit.Edited ->
                XtraNameEncryption.withAcknowledgement(
                    key,
                    current,
                    ProfileSettings.withNewProfileAlgorithm(key, current, r.text, name, configDir),
                    name,
                    request.acknowledge,
                )
            ProfileKeyEdit.NoSuchProfile -> throw ProfileCommandError("profile_not_found", "profile '$name' is not configured")
            ProfileKeyEdit.UnsupportedLayout ->
                throw ProfileCommandError("unsupported_layout", "$key spans several lines in config.toml; edit it by hand")
        }
    // The edit must leave a config that still parses and reads back as asked.
    val reread =
        try {
            SyncConfig.parseRaw(edited, request.configPath.toString()).providers[name]
        } catch (_: Exception) {
            null
        } ?: throw ProfileCommandError("invalid_value", "the value for $key does not produce a valid config")
    ProfileSettings.refuseSharedVirtualRoot(key, reread)
    ProfileSettings.checkXtraEdit(key, request.spec, current, reread, configDir, name, request.force)
    XtraNameEncryption.checkEdit(key, current, reread, request.acknowledge, configDir, name, request.force)
    XtraNameEncryption.probeOnTurnOn(key, current, reread, name) { XtraEnableProbe.check(main, name) }
    XtraEnableProbe.guard(main, name, key, request.force, current, reread, configDir)
    return ProfileEdit(name, edited, current, reread)
}

/** `profile set --all`: every profile is planned before anything is written. */
internal object ProfileSetAll {
    // Turning encryption on or off is a per-profile decision with its own guards (--force, the disclaimer).
    private val PER_PROFILE_KEYS =
        setOf(ProfileSettings.XTRA_ENCRYPTION, ProfileSettings.XTRA_ALGORITHM, XtraNameEncryption.KEY)

    // Keys only a OneDrive profile reads.
    private val ONEDRIVE_KEYS = setOf(ProfileSettings.AUTHORITY_URL, ProfileSettings.APPLICATION_ID)

    /** A profile name beside `--all`: a third argument, or a first one that is a profile rather than a key. */
    fun refuseProfileName(
        key: String,
        extra: String?,
        configPath: Path,
    ) {
        val namesProfile =
            ProfileSettings.SPECS.none { it.key == key } &&
                runCatching { key in SyncConfig.parseRaw(Files.readString(configPath)).providers }.getOrDefault(false)
        if (extra != null || namesProfile) {
            throw ProfileCommandError("profile_with_all", "--all changes every profile; pass no profile name")
        }
    }

    fun refuseOptions(
        key: String,
        force: Boolean,
        acknowledge: Int?,
    ) {
        if (key in PER_PROFILE_KEYS) {
            throw ProfileCommandError("key_per_profile_only", "$key is set one profile at a time, not with --all")
        }
        if (force || acknowledge != null) {
            throw ProfileCommandError("invalid_value", "--force and ${XtraNameEncryption.ACK_OPTION} apply to one profile, not to --all")
        }
    }

    /**
     * Plans [request] for every configured profile, each on the text the one before left. One refusal refuses the whole
     * call and names the profile.
     */
    fun plan(
        main: Main,
        request: ProfileSetRequest,
        text: String,
        raw: RawSyncConfig,
    ): List<ProfileEdit> {
        if (raw.providers.isEmpty()) {
            throw ProfileCommandError("no_profiles", "no profile is configured in config.toml; add one with `unidrive profile add`")
        }
        var latest = text
        return raw.providers.toSortedMap().map { (name, current) ->
            val type = current.type ?: name
            if (request.input != null && request.key in ONEDRIVE_KEYS && type != "onedrive") {
                throw ProfileCommandError("key_not_for_type", "profile '$name' is of type $type; ${request.key} is a OneDrive key")
            }
            try {
                planProfileEdit(main, request, latest, name, current).also { latest = it.text }
            } catch (e: ProfileCommandError) {
                throw ProfileCommandError(e.token, "profile '$name': ${e.message}")
            }
        }
    }
}

/** The `ok` reply of `profile set`: the one profile's members, or with [all] one entry per profile. */
internal fun profileSetReply(
    spec: ProfileSettings.Spec,
    edits: List<ProfileEdit>,
    all: Boolean,
): JsonObject {
    val restart = spec.needsDaemonRestart
    return buildJsonObject {
        put("ok", true)
        if (all) {
            put("all", true)
            put("key", spec.key)
            put(
                "profiles",
                JsonArray(
                    edits.map { edit ->
                        buildJsonObject {
                            put("profile", edit.profile)
                            put("value", spec.read(edit.edited))
                            put("previous", spec.read(edit.current))
                        }
                    },
                ),
            )
        } else {
            val edit = edits.single()
            put("profile", edit.profile)
            put("key", spec.key)
            put("value", spec.read(edit.edited))
            put("previous", spec.read(edit.current))
        }
        put("restart_required", restart)
        put(
            "message",
            if (restart) {
                "Restart the daemon for the change to take effect (the config is not reloaded live)."
            } else {
                "Saved. This key is display-only; no daemon restart is needed."
            },
        )
    }
}
