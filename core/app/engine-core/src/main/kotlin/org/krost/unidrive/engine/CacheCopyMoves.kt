package org.krost.unidrive.engine

import org.krost.unidrive.io.LinkedEntries
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.engineKey
import org.slf4j.Logger
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path

// The cache copy of the row that moved from [from] to [to]. A copy already at the destination is never replaced, a
// move that fails is logged and leaves the copy where it is: neither loses bytes.
internal fun carryCacheCopy(
    from: String,
    to: String,
    guards: RemoteEnumeration.ReapGuards,
    log: Logger,
) {
    val source = CachePaths.forRow(from, log, guards.cachePathOf) ?: return
    val target = CachePaths.forRow(to, log, guards.cachePathOf) ?: return
    try {
        // A folder whose new place already has a cache directory (left by an earlier move of the same folder): its
        // copies go in one by one.
        if (Files.isDirectory(source) && Files.isDirectory(target) && !Files.isSameFile(source, target)) {
            for (copy in copiesIn(source)) {
                val below = source.relativize(copy)
                moveCopy(from + engineKey(below), to + engineKey(below), copy, target.resolve(below.toString()), guards, log)
            }
        } else {
            moveCopy(from, to, source, target, guards, log)
        }
    } catch (e: IOException) {
        logStayed(from, to, e, log)
    }
}

private fun moveCopy(
    from: String,
    to: String,
    source: Path,
    target: Path,
    guards: RemoteEnumeration.ReapGuards,
    log: Logger,
) = guards.aroundCopyMove(from, to) {
    try {
        when {
            !Files.exists(source) -> true
            Files.exists(target) -> Files.isSameFile(source, target)
            else -> {
                Files.createDirectories(target.parent)
                Files.move(source, target)
                true
            }
        }
    } catch (e: IOException) {
        logStayed(from, to, e, log)
        false
    }
}

private fun logStayed(
    from: String,
    to: String,
    e: IOException,
    log: Logger,
) {
    log.warn("enumerate: the cache copy of {} could not follow the row to {}: {}", LogPath.of(from), LogPath.of(to), e.javaClass.simpleName)
    log.debug("enumerate: the cache copy of {} could not follow the row to {}: {}", from, to, e.message)
}

// Only files inside [source]: a junction or link below it is not entered, so nothing it leads to is moved.
private fun copiesIn(source: Path): List<Path> =
    buildList { LinkedEntries.forEachEntry(source) { entry, attrs -> if (attrs.isRegularFile) add(entry) } }
