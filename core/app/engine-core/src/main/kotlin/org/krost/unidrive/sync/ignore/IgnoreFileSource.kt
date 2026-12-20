package org.krost.unidrive.sync.ignore

import org.krost.unidrive.io.WindowsPathPresence
import java.io.File
import java.io.IOException
import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.LinkOption
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.util.concurrent.TimeUnit

/** What [IgnoreFileSource.probe] found at a rule file's path. */
sealed interface RuleFileProbe {
    /** No rule file there (nothing, or a directory of that name). */
    data object Absent : RuleFileProbe

    /** A regular file. Size and modification time are its stamp: a different stamp means "read it again". */
    data class Present(
        val size: Long,
        val modified: Long,
    ) : RuleFileProbe

    /** There, but not to be read: a symbolic link, or a file outside the root. Treated as absent, and reported. */
    data class NotFollowed(
        val reason: String,
    ) : RuleFileProbe

    /** There, but it cannot be checked. Everything below its directory is held back (ignored) and it is reported. */
    data class Unreadable(
        val reason: String,
    ) : RuleFileProbe

    /**
     * The cloud listing has not decided whether a rule file is there. A fail-open answer must not be cached:
     * a later probe in the same pass may see the file.
     */
    data object Undecided : RuleFileProbe
}

/**
 * Where an [IgnoreTree] reads rule files. Paths are relative to the sync root, `/`-separated and canonical.
 *
 * The mount front-end needs a source of its own: reading a rule file through a cloud placeholder must not hydrate it.
 */
interface IgnoreFileSource {
    fun probe(path: String): RuleFileProbe

    /** The file's bytes, or null when it has more than [maxBytes] bytes. Throws [IOException] when it cannot be read. */
    fun read(
        path: String,
        maxBytes: Long,
    ): ByteArray?

    /** A scan starts ([IgnoreTree.revalidate]): whatever the source remembered about the rule files is to be asked again. */
    fun newScan() {}

    /** The rule file at [path] (relative to the root) was written through the engine: forget what was remembered of it now. */
    fun ruleFileWritten(path: String) {}
}

/**
 * Rule files on the local file system below [root]. A symbolic link is never followed (git does not follow a
 * symlinked `.gitignore` either), and a file whose real path is outside the root (reached through a linked
 * directory or a junction) is not read.
 */
class FileSystemIgnoreSource(
    root: Path,
) : IgnoreFileSource {
    private val root: Path = root.toAbsolutePath().normalize()
    private val realRoot: Path by lazy { this.root.toRealPath() }

    override fun probe(path: String): RuleFileProbe {
        val file = resolve(path) ?: return RuleFileProbe.Absent
        if (absentWithoutThrowing(file)) return RuleFileProbe.Absent
        val attrs =
            try {
                Files.readAttributes(file, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
            } catch (ignored: NoSuchFileException) {
                return RuleFileProbe.Absent
            } catch (e: IOException) {
                // A path through a regular file (ENOTDIR on POSIX, a plain FileSystemException there): no such file.
                val parentIsDir = Files.isDirectory(file.parent ?: root, LinkOption.NOFOLLOW_LINKS)
                return if (parentIsDir) RuleFileProbe.Unreadable(e.toString()) else RuleFileProbe.Absent
            }
        return when {
            attrs.isSymbolicLink -> RuleFileProbe.NotFollowed("a symbolic link")
            attrs.isDirectory -> RuleFileProbe.Absent
            !attrs.isRegularFile -> RuleFileProbe.NotFollowed("not a regular file")
            else -> contained(file) ?: RuleFileProbe.Present(attrs.size(), attrs.lastModifiedTime().to(TimeUnit.NANOSECONDS))
        }
    }

    /**
     * True for a rule file that is not there (the common case: most directories have none), answered without
     * constructing the exceptions a failed attribute read throws (gkrost/unidrive-cli#1080, #1159). The existence
     * and directory probes are the java.io calls: on Windows they go through `GetFileAttributesExW` and answer
     * an absent path with `INVALID_FILE_ATTRIBUTES` instead of the `WindowsException` plus translated
     * `NoSuchFileException` every `java.nio.file.Files` read of an absent path constructs there (`sun.nio.fs`
     * has errno-based fast paths for these on POSIX only). The checks follow links on purpose: a dangling
     * symbolic link reads as absent here, not as "a symbolic link" (neither is read). A file that cannot be
     * told from absent because its directory cannot be searched is left to the attribute read, which reports
     * it as unreadable: on POSIX [File.canExecute] is that search permission, on Windows only [Files.isExecutable]
     * asks the ACL (the java.io answer there is an attribute guess, true for every existing path).
     *
     * gkrost/universal-drive-core#1172: on Windows the ACL read costs `GetFileSecurity` twice and an `AccessCheck` per
     * folder (about 1 ms on NTFS, about 100 ms over SMB), paid by every cached folder at each scan of the status poll.
     * And it asks the wrong question there: Windows hides a name by denying its attributes (and the folder's listing),
     * not by denying traverse, so a rule file the user may not read passed it as absent. Windows' own error code tells
     * the cases apart, so it is asked first: "not found" or an unspellable name is absent, any other error goes to the
     * attribute read (access denied is unreadable); only a name that is there or a failed call asks as before.
     */
    private fun absentWithoutThrowing(file: Path): Boolean {
        when (presence?.invoke(file)) {
            WindowsPathPresence.Answer.ABSENT -> return true
            WindowsPathPresence.Answer.OTHER -> return false
            WindowsPathPresence.Answer.PRESENT, WindowsPathPresence.Answer.UNASKED, null -> Unit
        }
        val parent = file.parent ?: root
        return when {
            file.toFile().exists() -> false
            !parent.toFile().isDirectory -> true
            else -> {
                searchabilityAsked?.invoke(parent)
                if (File.separatorChar == '\\') Files.isExecutable(parent) else parent.toFile().canExecute()
            }
        }
    }

    // How a name's presence is asked first: Windows' own answer there, nothing elsewhere. A test seam too (#1172).
    internal var presence: ((Path) -> WindowsPathPresence.Answer)? = if (File.separatorChar == '\\') WindowsPathPresence::of else null

    // A test seam: told each time a folder's search permission is asked to tell an absent rule file from a hidden one (#1172).
    internal var searchabilityAsked: ((Path) -> Unit)? = null

    override fun read(
        path: String,
        maxBytes: Long,
    ): ByteArray? {
        val file = resolve(path) ?: throw NoSuchFileException(path)
        Files.newInputStream(file, LinkOption.NOFOLLOW_LINKS).use { input ->
            val limit = maxBytes.coerceAtMost(Int.MAX_VALUE - 1L).toInt()
            val bytes = input.readNBytes(limit + 1)
            return if (bytes.size > limit) null else bytes
        }
    }

    /** Null when [file]'s real path is inside the root, otherwise why it is not followed. */
    private fun contained(file: Path): RuleFileProbe? {
        val real =
            try {
                file.toRealPath()
            } catch (e: IOException) {
                return RuleFileProbe.Unreadable(e.toString())
            }
        return if (real.startsWith(realRoot)) null else RuleFileProbe.NotFollowed("outside the sync root")
    }

    /** Null for a name this file system cannot spell (it cannot exist here). */
    private fun resolve(path: String): Path? {
        // On Windows a backslash would be a separator and a colon a drive or a stream: no such name exists there.
        if (File.separatorChar == '\\' && (path.contains('\\') || path.contains(':'))) return null
        return try {
            root.resolve(path)
        } catch (ignored: InvalidPathException) {
            null
        }
    }
}
