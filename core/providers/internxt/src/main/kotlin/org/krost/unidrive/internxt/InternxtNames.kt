package org.krost.unidrive.internxt

import org.krost.unidrive.internxt.InternxtProvider.Companion.isLive
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.internxt.model.InternxtFile
import org.krost.unidrive.internxt.model.InternxtFolder
import java.time.Instant
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.time.ZoneOffset

// Generated-name and name-matching helpers, pure functions.

/**
 * Splits a leaf into (plainName, type). The listing joins them as `plainName.type` but strips control characters and
 * does not repeat a type the plainName ends in, so a name that would be listed differently is kept whole with no type:
 * `a.txt.txt`, `a.`, a dotfile (an empty plainName is refused). A renamed listing reads as a rename of the user's file.
 *
 * A stem or type with whitespace at an end is kept whole too: such names were uploaded in that shape when the listing
 * trimmed spaces, and what is sent stays the same.
 */
internal fun splitLeaf(filename: String): Pair<String, String?> {
    val dot = filename.lastIndexOf('.')
    if (dot <= 0 || dot == filename.length - 1) return filename to null
    val stem = filename.substring(0, dot)
    val type = filename.substring(dot + 1)
    if (stem != stem.trim() || type != type.trim() || stem.endsWith(".$type")) return filename to null
    return stem to type
}

internal fun stripExtension(filename: String): String = splitLeaf(filename).first

internal fun newFileType(filename: String): String? = splitLeaf(filename).second

// `${plainName}.unidrive-prev-${stamp}` in UTC, `-` for `:` (NTFS); [counter] > 1 adds `-N` for same-second collisions.
// The plainName is cut so that the whole name with `.` and [type] stays within 255 UTF-16 units.
internal fun keepOverwrittenArchiveName(
    plainName: String,
    now: Instant,
    counter: Int = 1,
    type: String? = null,
    strict: Boolean = false,
): String {
    val stamp =
        DateTimeFormatter
            .ofPattern("yyyy-MM-dd'T'HH-mm-ss")
            .withZone(ZoneOffset.UTC)
            .format(now)
    val tail = "${org.krost.unidrive.FrozenNames.ARCHIVE_PREV_INFIX}$stamp" + (if (counter <= 1) "" else "-$counter")
    return fitGeneratedStem(plainName, tail, type, strict) + tail
}

// What `.type` adds to the name a user sees.
private fun extensionUnits(type: String?): Int = if (type.isNullOrEmpty()) 0 else type.length + 1

// `$plainName (conflict $date)`, then ` (N)` from 2; cut like [keepOverwrittenArchiveName].
internal fun conflictName(
    plainName: String,
    date: String,
    counter: Int = 1,
    type: String? = null,
    strict: Boolean = false,
): String {
    val tail = " (conflict $date)" + (if (counter <= 1) "" else " ($counter)")
    return fitGeneratedStem(plainName, tail, type, strict) + tail
}

// Cut so that stem, [tail] and `.type` fit 255 UTF-16 units, with [strict] 255 UTF-8 bytes too.
private fun fitGeneratedStem(
    plainName: String,
    tail: String,
    type: String?,
    strict: Boolean,
): String {
    val stem = org.krost.unidrive.io.NameLimit.fitStem(plainName, tail.length + extensionUnits(type))
    return if (strict) InternxtNameRules.fitStem(stem, tail + if (type.isNullOrEmpty()) "" else ".$type") else stem
}

/**
 * Look-back on the delta cursor before each `/files` and `/folders` query, for items that changed between the last
 * gather's newest `updatedAt` and the cursor write. 2 minutes, as drive-desktop.
 */
internal fun rewindCursor(cursor: String): String {
    val instant = Instant.parse(cursor)
    return instant.minus(REWIND_CURSOR_SECONDS, ChronoUnit.SECONDS).toString()
}

internal const val REWIND_CURSOR_SECONDS: Long = 120

// More than one match is ambiguous: callers must not pick.
internal fun liveFilesForName(
    files: List<InternxtFile>,
    name: String,
): List<InternxtFile> = files.filter { file -> file.isLive() && fileMatchesFullName(file, name) }

// Exact full-name match, shared by getMetadata, the 409 handlers and findFileByName.
internal fun fileMatchesFullName(
    file: InternxtFile,
    name: String,
): Boolean = recomposedFullName(file) == name

// plainName + type, the type appended unless the base ends in it. Case-preserving; only the 409 near-miss folds case.
internal fun recomposedFullName(file: InternxtFile): String {
    val baseName = InternxtProvider.sanitizeName(file.plainName ?: file.name ?: "")
    val cleanType = file.type?.let { InternxtProvider.sanitizeName(it) }
    return if (!cleanType.isNullOrEmpty() && !baseName.endsWith(".$cleanType")) "$baseName.$cleanType" else baseName
}

/** The candidate pick after a 409 on POST /files. */
internal sealed interface CreateCollisionPick {
        /** One candidate for the content-identity check. */
    class Candidate(val file: InternxtFile) : CreateCollisionPick

    /** The name is held, but no live candidate can be proven or guessed: keep both (conflict copy). */
    object KeepBoth : CreateCollisionPick

    /** The refusal does not come from a name this listing can see: rethrow the original 409. */
    object Refuse : CreateCollisionPick
}

/**
 * The one live file of the exact full name; else the one live file of that name in another case (a different extension
 * is a different name); else, with a non-live holder of the name, keep both; else the listing cannot explain the 409.
 * Several exact live matches keep both.
 */
internal fun pickCreateCollisionCandidate(
    files: List<InternxtFile>,
    children: List<InternxtFolder>,
    wantedName: String,
    remotePath: String,
    log: org.slf4j.Logger,
): CreateCollisionPick {
        // Only a live folder of the name refuses the file create, not a trashed one.
    if (children.any { folder -> folder.isLive() && InternxtProvider.sanitizeName(folder.plainName ?: folder.name ?: "") == wantedName }) {
                // Nothing can prove content identity with a folder, so the refusal stands.
        log.warn("UD-366: 409 on POST /files for {}: the parent listing ({} files) holds a folder of that name; rethrowing", LogPath.of(remotePath), files.size)
        log.debug("UD-366: 409 on POST /files for {}: the parent listing ({} files) holds a folder of that name; rethrowing", remotePath, files.size)
        return CreateCollisionPick.Refuse
    }
    val namedFiles = liveFilesForName(files, wantedName)
    if (namedFiles.size == 1) return CreateCollisionPick.Candidate(namedFiles.single())
    if (namedFiles.size > 1) return CreateCollisionPick.KeepBoth
    val nearMisses =
        files.filter { candidate ->
            candidate.isLive() && recomposedFullName(candidate).equals(wantedName, ignoreCase = true)
        }
    if (nearMisses.size == 1) {
        log.warn("UD-366: 409 on POST /files for {}: no live file of that exact full name, but one live file spells the same full name in another case form; running the content-identity check on it", LogPath.of(remotePath))
        log.debug("UD-366: 409 on POST /files for {}: no live file of that exact full name, but one live file spells the same full name in another case form; running the content-identity check on it", remotePath)
        return CreateCollisionPick.Candidate(nearMisses.single())
    }
    val hiddenHolders = files.count { candidate -> !candidate.isLive() && fileMatchesFullName(candidate, wantedName) }
    if (hiddenHolders > 0) {
        log.warn("UD-366: 409 on POST /files for {}: the name is held by {} non-live (trashed) item(s) the live filter drops; keeping both — the local file lands as a conflict copy", LogPath.of(remotePath), hiddenHolders)
        log.debug("UD-366: 409 on POST /files for {}: the name is held by {} non-live (trashed) item(s) the live filter drops; keeping both — the local file lands as a conflict copy", remotePath, hiddenHolders)
        return CreateCollisionPick.KeepBoth
    }
    log.warn("UD-366: 409 on POST /files for {}: the parent listing ({} files) holds no live exact match, no single case-form near-miss and no non-live holder; rethrowing — the refusal does not come from a name this listing can see", LogPath.of(remotePath), files.size)
    log.debug("UD-366: 409 on POST /files for {}: the parent listing ({} files) holds no live exact match, no single case-form near-miss and no non-live holder; rethrowing — the refusal does not come from a name this listing can see", remotePath, files.size)
    return CreateCollisionPick.Refuse
}
