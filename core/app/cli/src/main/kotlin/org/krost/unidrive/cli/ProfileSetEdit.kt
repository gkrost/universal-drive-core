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

internal class ProfileSetRequest(
    val spec: ProfileSettings.Spec,
    val input: String?,
    val configPath: Path,
    val force: Boolean,
    val acknowledge: Int?,
) {
    val key: String get() = spec.key
}

internal class ProfileEdit(
    val profile: String,
    val text: String,
    val current: RawProvider,
    val edited: RawProvider,
)

/** One profile's edit with every guard of it; [ProfileEdit.text] is the whole config, not yet written. */
@Suppress("ThrowsCount")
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

internal object ProfileSetAll {
    private val PER_PROFILE_KEYS =
        setOf(ProfileSettings.XTRA_ENCRYPTION, ProfileSettings.XTRA_ALGORITHM, XtraNameEncryption.KEY)

    private val ONEDRIVE_KEYS = setOf(ProfileSettings.AUTHORITY_URL, ProfileSettings.APPLICATION_ID)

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

    @Suppress("ThrowsCount")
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
                throw ProfileCommandError(e.token, "profile '$name': ${e.message}", e)
            }
        }
    }
}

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
