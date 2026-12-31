package org.krost.unidrive.hydration

import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.io.LogPath
import org.slf4j.Logger
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime

/** Refusal of an `mtime_ms` that is not a whole number in [CLIENT_SET_TIME_RANGE]. */
internal const val INVALID_MTIME_MS = "invalid_mtime_ms"

/** Years 0001 to 9999 UTC, what the providers' ISO-8601 fields hold. */
internal val CLIENT_SET_TIME_RANGE = -62_135_596_800_000L..253_402_300_799_999L

/**
 * An open_write's `mtime_ms`, to re-stamp the cache copy (the only carrier of the time). Absent: null and no refusal.
 * Before the epoch is legal.
 */
internal fun clientSetTimeOf(request: HydrationRequest): Pair<Long?, String?> {
    val millis = request.signedWholeNumber("mtime_ms")?.takeIf { it in CLIENT_SET_TIME_RANGE }
    return if (request.has("mtime_ms") && millis == null) null to INVALID_MTIME_MS else millis to null
}

/**
 * Stamps the copy before any upload is queued. Best effort: on failure the copy's own mtime carries.
 */
@Suppress("TooGenericExceptionCaught") // whatever the stamp throws, the copy's own mtime stays the carrier
internal fun carryClientSetTime(
    path: String,
    cachePath: Path,
    mtimeMillis: Long,
    log: Logger,
) {
    try {
        Files.setLastModifiedTime(cachePath, FileTime.fromMillis(mtimeMillis))
    } catch (e: Exception) {
        log.warn(
            "open_write of '{}' could not carry the client's set time ({} ms) on its cache copy: {}",
            LogPath.of(path),
            mtimeMillis,
            e.javaClass.simpleName,
        )
        log.debug(
            "open_write of '{}' could not carry the client's set time ({} ms) on its cache copy: {}",
            CachePaths.forLog(path),
            mtimeMillis,
            e.message,
        )
    }
}
