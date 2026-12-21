package org.krost.unidrive.localfs

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path

/**
 * Root usability probes shared by the factory (`profile add`) and the provider (`authenticate`). The account is a
 * two-way mirror, so the root must be both readable and writable.
 *
 * The probes are real operations, not attribute checks: on Windows `Files.isReadable`/`isWritable` consult the
 * read-only attribute and cannot see an ACL that denies traversal.
 */
internal object RootAccess {
    private val log = LoggerFactory.getLogger(RootAccess::class.java)

    /**
     * Returns a refusal token when [root] is not usable as a sync root, null when it is. With [create] false a missing
     * root is not created: it passes when its nearest existing ancestor is a directory this user can write to.
     */
    fun validate(
        root: Path,
        create: Boolean = true,
    ): String? {
        if (Files.exists(root) && !Files.isDirectory(root)) return "root_not_directory"
        if (!create && !Files.exists(root)) return creatableUnder(root)
        try {
            Files.createDirectories(root)
        } catch (e: IOException) {
            log.warn("localfs root probe: cannot create {}: {}", LogPath.of(root), e.javaClass.simpleName)
            log.debug("localfs root probe: cannot create {}: {}", root, e.message)
            return "root_not_creatable"
        }
        try {
            Files.newDirectoryStream(root).use { }
        } catch (e: IOException) {
            log.warn("localfs root probe: cannot read {}: {}", LogPath.of(root), e.javaClass.simpleName)
            log.debug("localfs root probe: cannot read {}: {}", root, e.message)
            return "root_not_readable"
        }
        try {
            val probe = Files.createTempFile(root, FrozenNames.WRITE_PROBE_PREFIX, null)
            Files.deleteIfExists(probe)
        } catch (e: IOException) {
            log.warn("localfs root probe: cannot write {}: {}", LogPath.of(root), e.javaClass.simpleName)
            log.debug("localfs root probe: cannot write {}: {}", root, e.message)
            return "root_not_writable"
        }
        return null
    }

    private fun creatableUnder(root: Path): String? {
        var ancestor: Path? = root.parent
        while (ancestor != null && !Files.exists(ancestor)) ancestor = ancestor.parent
        if (ancestor == null || !Files.isDirectory(ancestor)) return "root_not_creatable"
        return try {
            Files.deleteIfExists(Files.createTempFile(ancestor, FrozenNames.WRITE_PROBE_PREFIX, null))
            null
        } catch (e: IOException) {
            log.warn("localfs root probe: cannot create {} under {}: {}", LogPath.of(root), LogPath.of(ancestor), e.javaClass.simpleName)
            log.debug("localfs root probe: cannot create {} under {}: {}", root, ancestor, e.message)
            "root_not_creatable"
        }
    }
}
