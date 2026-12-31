package org.krost.unidrive.hydration

import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.io.LogPath
import org.slf4j.Logger
import java.nio.file.Path

/**
 * Whether [candidate], handed back to `hydration.open_write`, is strictly inside [cacheDir]: by normalised and, as far
 * as the path exists, real paths, so a link leading out does not count. The engine's [CachePaths.isInside].
 */
internal fun isInsideCacheFolder(
    cacheDir: Path,
    candidate: Path,
): Boolean = CachePaths.isInside(cacheDir, candidate)

/**
 * Logs and answers the refusal of an outside cache path, before any state is touched.
 */
internal fun refusedOutsideCache(
    path: String,
    cachePath: Path,
    log: Logger,
): OpenResult {
    log.warn(
        "open_write of '{}' refused: its cache path '{}' is not inside the profile's hydration cache",
        LogPath.of(path),
        LogPath.of(cachePath),
    )
    log.debug(
        "open_write of '{}' refused: its cache path '{}' is not inside the profile's hydration cache",
        CachePaths.forLog(path),
        CachePaths.forLog(cachePath.toString()),
    )
    return OpenResult.Failed(HydrationError.InvalidPath)
}
