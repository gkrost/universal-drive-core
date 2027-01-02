package org.krost.unidrive.hydration

import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import org.krost.unidrive.io.ensureDirectory

internal fun stampOf(file: Path): String? =
    runCatching {
        val attrs = Files.readAttributes(file, java.nio.file.attribute.BasicFileAttributes::class.java)
        "${fileKeyOf(file)}|${attrs.size()}|${attrs.lastModifiedTime().toMillis()}"
    }.getOrNull()

internal fun String?.keyPart(): String? = this?.substringBefore('|')

internal fun install(
    from: Path,
    to: Path,
) {
    ensureDirectory(to.parent)
    try {
        Files.move(from, to, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    } catch (_: AtomicMoveNotSupportedException) {
        Files.move(from, to, StandardCopyOption.REPLACE_EXISTING)
    }
    forceFolder(to.parent)
}

internal fun forceFolder(folder: Path) {
    try {
        FileChannel.open(folder, StandardOpenOption.READ).use { it.force(true) }
    } catch (_: IOException) {
        // Windows refuses a folder; the file's own flush stands.
    }
}
