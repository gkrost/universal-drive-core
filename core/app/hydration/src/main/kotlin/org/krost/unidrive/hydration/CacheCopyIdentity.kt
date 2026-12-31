package org.krost.unidrive.hydration

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import org.krost.unidrive.io.WindowsFileIdentity

/**
 * The file system's identity of [path] (inode, or the Win32 file index, for which the JDK answers no key), or null when
 * unreadable. A dehydrate compares it beside (mtime, size): a swapped-in copy of the same millisecond and size is
 * another file.
 */
internal fun fileKeyOf(path: Path): Any? {
    val posix = runCatching { Files.readAttributes(path, BasicFileAttributes::class.java).fileKey() }.getOrNull()
    if (posix != null) return posix
    return WindowsFileIdentity.of(path)
}

/** What a dehydrate saw of the cache copy when it vetted it: its (mtime, size) [stat] (null: no copy) and its file [key]. */
internal data class CacheCopyIdentity(
    val stat: Pair<Long, Long>?,
    val key: Any?,
)
