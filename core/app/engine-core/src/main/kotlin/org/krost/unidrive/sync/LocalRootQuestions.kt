package org.krost.unidrive.sync

import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.Paths

// What the remote gather asks the profile's local root, on a mirror and on a mount (which may be a converted mirror).
class LocalRootQuestions(
    private val syncRoot: Path,
    val xdgUserDirsOverrides: Map<String, String> = hostUserDirs(),
) {
    // #22: whether the sync root holds a folder at [remotePath], spelled exactly so: a file system that folds case answers
    // for any spelling, and a scope root spelled otherwise than the local folder is the typo case, not a folder to create.
    fun holdsFolder(remotePath: String): Boolean {
        val local = safeResolveLocalOrNull(syncRoot, remotePath) ?: return false
        if (!Files.isDirectory(local, LinkOption.NOFOLLOW_LINKS)) return false
        val real = runCatching { local.toRealPath(LinkOption.NOFOLLOW_LINKS) }.getOrNull() ?: return false
        return PathNormalizer.nfc(real.toString().replace(real.fileSystem.separator, "/")).endsWith(PathNormalizer.nfc(remotePath))
    }

    companion object {
        private fun hostUserDirs(): Map<String, String> =
            parseUserDirsFile(
                Paths.get(
                    System.getenv("HOME") ?: System.getProperty("user.home"),
                    ".config", "user-dirs.dirs",
                ),
            )
    }
}
