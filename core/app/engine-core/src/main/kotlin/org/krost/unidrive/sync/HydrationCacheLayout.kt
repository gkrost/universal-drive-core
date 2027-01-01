package org.krost.unidrive.sync

import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.StandardCopyOption
import org.krost.unidrive.FrozenNames

/**
 * The layout of a profile's hydration cache and rule-file folders on disk, home of `SyncEngine`'s cache-layout
 * statics since #265 E1: a mount daemon's host derives the same folders from the same [ProfileDiskName] rule
 * without the mirror engine on the classpath. [SyncEngine] keeps delegating statics, so its callers are unchanged.
 */
object HydrationCacheLayout {
    fun defaultHydrationCacheRoot(): Path =
        System.getenv("XDG_CACHE_HOME")?.let { Paths.get(it) }
            ?: Paths.get(System.getProperty("user.home"), ".cache")

    fun hydrationCacheRoot(cacheRoot: Path, cacheKey: String): Path =
        cacheRoot
            .resolve(FrozenNames.HYDRATION_CACHE_DIR)
            // archive#135: the same canonical disk name the IPC socket uses, so the two never
            // disagree about what identifies a profile on disk for long profile names.
            .resolve(ProfileDiskName.canonicalDiskName(cacheKey.ifBlank { "default" }, ProfileDiskName.diskNameDirectory()))

    /** archive#660: where a mount keeps the rule files it downloaded only to read them (beside the hydration cache, not in it). */
    fun ignoreRuleFilesRoot(cacheRoot: Path, cacheKey: String): Path =
        cacheRoot
            .resolve(FrozenNames.IGNORE_RULES_CACHE_DIR)
            .resolve(ProfileDiskName.canonicalDiskName(cacheKey.ifBlank { "default" }, ProfileDiskName.diskNameDirectory()))

    fun writeStagingRoot(cacheRoot: Path, cacheKey: String): Path =
        cacheRoot
            .resolve(FrozenNames.HYDRATION_WRITES_DIR)
            .resolve(ProfileDiskName.canonicalDiskName(cacheKey.ifBlank { "default" }, ProfileDiskName.diskNameDirectory()))

    /** Move a pre-canonical profile cache into the new directory before the daemon scans it. */
    fun migrateLegacyHydrationCacheRoot(cacheRoot: Path, cacheKey: String) {
        val key = cacheKey.ifBlank { "default" }
        val parent = cacheRoot.resolve(FrozenNames.HYDRATION_CACHE_DIR)
        val legacy = parent.resolve(key)
        val canonical = hydrationCacheRoot(cacheRoot, key)
        if (legacy == canonical || !Files.exists(legacy, LinkOption.NOFOLLOW_LINKS)) return

        Files.createDirectories(parent)
        if (Files.exists(canonical, LinkOption.NOFOLLOW_LINKS)) {
            val hasContents = Files.list(canonical).use { it.findAny().isPresent }
            if (hasContents) {
                throw IllegalStateException(
                    "Both legacy and canonical hydration cache directories exist for profile '$key'; " +
                        "refusing to merge or discard either directory automatically.",
                )
            }
            Files.delete(canonical)
        }
        try {
            Files.move(legacy, canonical, StandardCopyOption.ATOMIC_MOVE)
        } catch (_: AtomicMoveNotSupportedException) {
            Files.move(legacy, canonical)
        }
    }
}
