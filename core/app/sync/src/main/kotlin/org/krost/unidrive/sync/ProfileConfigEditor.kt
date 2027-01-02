package org.krost.unidrive.sync

import org.krost.unidrive.io.WindowsDeviceNames
import java.nio.file.Path

// Line-oriented TOML helpers so edits preserve user formatting, comments, and key ordering.

/** Windows device names cannot be profile folders, even with an extension. */
fun isReservedProfileName(name: String): Boolean = WindowsDeviceNames.isReserved(name)

/** TOML bare key (letters, digits, hyphens, underscores), not a Windows device name. */
fun isValidProfileName(name: String): Boolean =
    name.isNotBlank() && name.matches(Regex("[a-zA-Z0-9_-]+")) && !isReservedProfileName(name)

/** Escapes special TOML basic-string characters and control chars (U+0000..U+001F, U+007F) as `\uXXXX`. */
fun escapeTomlValue(value: String): String =
    buildString(value.length + 8) {
        for (c in value) {
            when {
                c == '\\' -> append("\\\\")
                c == '"' -> append("\\\"")
                c == '\n' -> append("\\n")
                c == '\r' -> append("\\r")
                c == '\t' -> append("\\t")
                c < ' ' || c == '\u007f' -> append("\\u").append("%04X".format(c.code))
                else -> append(c)
            }
        }
    }

/** Sets `[general] default_profile`, or removes it when [profileName] is null. Preserves all other lines and line endings. */
fun setDefaultProfile(
    configText: String,
    profileName: String?,
): String {
    val eol = if (configText.contains("\r\n")) "\r" else ""
    val lines = configText.split("\n").toMutableList()
    val generalIdx = lines.indexOfFirst { it.trim() == "[general]" }
    require(generalIdx >= 0) { "config text has no [general] section" }
    val sectionEnd =
        lines
            .drop(generalIdx + 1)
            .indexOfFirst { it.trim().startsWith("[") }
            .let { if (it < 0) lines.size else generalIdx + 1 + it }
    val existing =
        (generalIdx + 1 until sectionEnd).firstOrNull { i ->
            val t = lines[i].trim()
            t.startsWith("default_profile") && t.drop("default_profile".length).trimStart().startsWith("=")
        }
    when {
        profileName == null -> if (existing != null) lines.removeAt(existing)
        else -> {
            val line = "default_profile = \"${escapeTomlValue(profileName)}\"" + eol
            if (existing != null) lines[existing] = line else lines.add(generalIdx + 1, line)
        }
    }
    return lines.joinToString("\n")
}

/** Generates a `[providers.<name>]` TOML block. [mode] is mandatory. */
fun generateProfileToml(
    type: String,
    name: String,
    syncRoot: String,
    credentials: Map<String, String>,
    mode: ProfileMode,
): String =
    buildString {
        append("\n[providers.$name]\n")
        append("type = \"${escapeTomlValue(type)}\"\n")
        append("mode = \"${mode.wireName}\"\n")
        append("sync_root = \"${escapeTomlValue(syncRoot)}\"\n")
        for ((key, value) in credentials) {
            if (value.isNotBlank()) {
                append("$key = \"${escapeTomlValue(value)}\"\n")
            }
        }
    }

/** Replaces `mode` in `[providers.<name>]`, or inserts it right after `type`. */
fun setProfileMode(
    configText: String,
    name: String,
    mode: String,
): String {
    val section = "[providers.$name]"
    val lines = configText.lines().toMutableList()
    val start = lines.indexOfFirst { it.trim() == section }
    require(start >= 0) { "config text has no $section section" }
    val end =
        lines
            .drop(start + 1)
            .indexOfFirst { it.trim().startsWith("[") }
            .let { if (it < 0) lines.size else start + 1 + it }
    val line = "mode = \"${escapeTomlValue(mode)}\""
    val existing = (start + 1 until end).firstOrNull { lines[it].trim().startsWith("mode") }
    if (existing != null) {
        lines[existing] = line
    } else {
        val typeIdx =
            (start + 1 until end).firstOrNull { lines[it].trim().startsWith("type") }
                ?: error("the $section section has no type line to anchor the mode")
        lines.add(typeIdx + 1, line)
    }
    return lines.joinToString("\n")
}

fun removeProfileSection(
    lines: List<String>,
    name: String,
): List<String> {
    val header = "[providers.$name]"
    val result = mutableListOf<String>()
    var skipping = false
    // Blank/comment lines belong to the next section if its header follows, else to the removed section.
    val heldBack = mutableListOf<String>()

    for (line in lines) {
        val trimmed = line.trim()
        // Strip trailing inline comment on section header (`[providers.a] # main`).
        if (trimmed.substringBefore('#').trim() == header) {
            skipping = true
            heldBack.clear()
            while (result.isNotEmpty() && result.last().isBlank()) {
                result.removeLast()
            }
            continue
        }
        if (skipping) {
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                heldBack.add(line)
            } else if (trimmed.startsWith("[") && !trimmed.startsWith("[providers.$name.")) {
                skipping = false
                result.addAll(heldBack)
                heldBack.clear()
                result.add(line)
            } else {
                heldBack.clear()
            }
            continue
        }
        result.add(line)
    }
    return result
}

/** Replaces `<key> = ...` in `[providers.<name>]` or appends it. Returns null if the section is missing. */
fun updateProfileKey(
    lines: List<String>,
    profileName: String,
    key: String,
    replacementLine: String,
): List<String>? {
    val header = "[providers.$profileName]"
    val out = mutableListOf<String>()
    var inSection = false
    var headerSeen = false
    var insertBeforeIdx = -1
    var replaced = false

    for (line in lines) {
        val trimmed = line.trim()
        if (trimmed == header) {
            inSection = true
            headerSeen = true
            out.add(line)
            insertBeforeIdx = out.size
            continue
        }
        if (inSection && trimmed.startsWith("[") && !trimmed.startsWith("[providers.$profileName.")) {
            // New section starts — anchor the insertion point at the
            // previous line (just before the new section header).
            inSection = false
        }
        val isOurKey =
            inSection &&
                (
                    trimmed.startsWith("$key ") ||
                        trimmed.startsWith("$key=") ||
                        trimmed.startsWith("$key\t") ||
                        trimmed == key
                )
        if (isOurKey && !replaced) {
            out.add(replacementLine)
            replaced = true
        } else {
            out.add(line)
        }
        if (inSection) {
            insertBeforeIdx = out.size
        }
    }

    if (!headerSeen) return null
    if (!replaced) {
        out.add(insertBeforeIdx.coerceAtLeast(0), replacementLine)
    }
    return out
}

/** Checks auth status without constructing a full ProfileContext; returns false on unknown type or error. */
fun isProfileAuthenticated(
    type: String,
    profileName: String,
    rp: RawProvider,
    configDir: Path,
): Boolean {
    val profileDir = configDir.resolve(profileName)
    // Decode outside try so an undecodable secret surfaces as a named error instead of false.
    val decoded = ConfigSecrets.decode(rp, profileName, configDir.resolve("config.toml")) ?: return false
    return try {
        val factory =
            org.krost.unidrive.ProviderRegistry
                .get(type)
        if (factory != null) {
            val properties =
                mapOf(
                    "bucket" to decoded.bucket,
                    "access_key_id" to decoded.access_key_id,
                    "secret_access_key" to decoded.secret_access_key,
                    "host" to decoded.host,
                    "user" to decoded.user,
                    "password" to decoded.password,
                    "url" to decoded.url,
                    "client_id" to decoded.client_id,
                    "client_secret" to decoded.client_secret,
                    // Required by localfs.isAuthenticated.
                    "root_path" to decoded.root_path,
                )
            factory.isAuthenticated(properties, profileDir)
        } else {
            false
        }
    } catch (_: Exception) {
        false
    }
}

sealed interface ProfileKeyEdit {
    data class Edited(
        val text: String,
    ) : ProfileKeyEdit

    data object NoSuchProfile : ProfileKeyEdit

    /** Existing value is a multi-line array/string this line-oriented editor will not rewrite. */
    data object UnsupportedLayout : ProfileKeyEdit
}

/**
 * Sets (or removes when [tomlLine] is null) one key in `[providers.<name>]`, stopping before any sub-table.
 * Preserves comments, ordering, other sections, and line-ending style.
 */
fun editProfileKey(
    configText: String,
    name: String,
    key: String,
    tomlLine: String?,
): ProfileKeyEdit {
    val crlf = configText.contains("\r\n")
    val eol = if (crlf) "\r" else ""
    val lines = configText.split("\n").toMutableList()
    val start = lines.indexOfFirst { it.substringBefore('#').filterNot(Char::isWhitespace) == "[providers.$name]" }
    if (start < 0) return ProfileKeyEdit.NoSuchProfile
    val end =
        (start + 1 until lines.size).firstOrNull { lines[it].trim().startsWith("[") } ?: lines.size

    val existing =
        (start + 1 until end).firstOrNull { i ->
            val t = lines[i].trim()
            t.startsWith(key) && t.drop(key.length).trimStart().startsWith("=")
        }
    if (existing != null) {
        val value = lines[existing].substringAfter('=').trim()
        val unterminated =
            (value.startsWith("[") && !value.contains("]")) ||
                (value.startsWith("\"\"\"") && !value.drop(3).contains("\"\"\"")) ||
                (value.startsWith("'''") && !value.drop(3).contains("'''"))
        if (unterminated) return ProfileKeyEdit.UnsupportedLayout
        if (tomlLine == null) lines.removeAt(existing) else lines[existing] = tomlLine + eol
    } else if (tomlLine != null) {
        val lastBody = (end - 1 downTo start + 1).firstOrNull { lines[it].isNotBlank() } ?: start
        lines.add(lastBody + 1, tomlLine + eol)
    }
    return ProfileKeyEdit.Edited(lines.joinToString("\n"))
}
