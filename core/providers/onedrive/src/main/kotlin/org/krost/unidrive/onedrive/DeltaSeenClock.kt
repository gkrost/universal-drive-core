package org.krost.unidrive.onedrive

import org.krost.unidrive.io.ensureDirectory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.temporal.ChronoUnit

/** Tracks the last successful delta pass in `delta_last_seen`, truncated to the hour to avoid rewriting on every poll. */
internal class DeltaSeenClock(
    private val file: Path,
    private val now: () -> Instant = Instant::now,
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

    @Synchronized
    fun record(): Boolean {
        val stamp = now().truncatedTo(ChronoUnit.HOURS)
        if (stamp == lastSeen()) return false
        val written = runCatching { write(file, stamp.toString()) }.isSuccess
        if (written) lastSeen = stamp
        return written
    }
}
