package org.krost.unidrive.onedrive

import org.krost.unidrive.io.ensureDirectory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.temporal.ChronoUnit

/**
 * The `delta_last_seen` file of a profile: when a delta pass last succeeded, the clock behind the "cursor is stale, deletions
 * may have aged out" warning (whose unit is days). Read once; written only when the stamp, cut to the hour, changes, so that
 * frequent polls do not rewrite it.
 */
internal class DeltaSeenClock(
    private val file: Path,
    private val now: () -> Instant = Instant::now,
    // Test seam.
    private val write: (Path, String) -> Unit = { path, text ->
        path.parent?.let { ensureDirectory(it) }
        Files.writeString(path, text)
    },
) {
    private var loaded = false
    private var lastSeen: Instant? = null

    @Synchronized
    fun lastSeen(): Instant? {
        if (!loaded) {
            loaded = true
            lastSeen = runCatching { Instant.parse(Files.readString(file).trim()) }.getOrNull()
        }
        return lastSeen
    }

    /**
     * Stamps now, cut to the hour. Returns whether the file was written. A failed write is not an error (the clock is advisory)
     * and is tried again by the next pass.
     */
    @Synchronized
    fun record(): Boolean {
        val stamp = now().truncatedTo(ChronoUnit.HOURS)
        if (stamp == lastSeen()) return false
        val written = runCatching { write(file, stamp.toString()) }.isSuccess
        if (written) lastSeen = stamp
        return written
    }
}
