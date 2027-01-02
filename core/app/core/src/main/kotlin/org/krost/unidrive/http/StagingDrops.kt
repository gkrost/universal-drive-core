package org.krost.unidrive.http

import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap

/**
 * Notifies readers watching a growing staging file when bytes they may have read are discarded or replaced.
 * Writers call [dropped] after removing bytes; readers call [watch] before exposing the staging file path.
 */
object StagingDrops {
    private val watchers = ConcurrentHashMap<Path, () -> Unit>()

    /** Counts the drops of [destination] with [onDropped] until [unwatch]. */
    fun watch(
        destination: Path,
        onDropped: () -> Unit,
    ) {
        watchers[key(destination)] = onDropped
    }

    fun unwatch(
        destination: Path,
        onDropped: () -> Unit,
    ) {
        watchers.remove(key(destination), onDropped)
    }

    /** Bytes of the staging file of [destination] that a reader may have read are gone. */
    fun dropped(destination: Path) {
        if (watchers.isEmpty()) return
        watchers[key(destination)]?.invoke()
    }

    private fun key(p: Path): Path = p.toAbsolutePath().normalize()
}
