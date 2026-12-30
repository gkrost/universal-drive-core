package org.krost.unidrive.sync

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.stagingSiblingName
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption

internal fun placeKeepingCurrent(
    source: Path,
    dest: Path,
    keepCurrent: () -> Unit,
) {
    val staging = dest.resolveSibling(stagingSiblingName(dest.fileName.toString(), ".restore${FrozenNames.STAGING_SUFFIX}"))
    try {
        Files.copy(source, staging, StandardCopyOption.REPLACE_EXISTING)
        if (Files.isRegularFile(dest) && Files.mismatch(dest, staging) != -1L) keepCurrent()
        Files.move(staging, dest, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
    } finally {
        Files.deleteIfExists(staging)
    }
}
