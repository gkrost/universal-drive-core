package org.krost.unidrive.engine

import org.krost.unidrive.io.LogPath
import org.slf4j.Logger
import java.io.IOException
import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.LinkOption
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.util.concurrent.ConcurrentHashMap

/**
 * The containment rules of a profile's hydration cache folder (`<cacheRoot>/unidrive/hydration/<cacheKey>`): every cache
 * file the engine resolves for a logical path lies inside it. One place for the host that lays the cache out and the
 * passes over rows.
 */
object CachePaths {
    // Paths already warned about by [forRow]: a pass that runs every poll interval logs each one once.
    private val warnedRows: MutableSet<String> = ConcurrentHashMap.newKeySet()

    private const val LOG_MAX_CHARS = 200

    /**
     * The cache file of [logicalPath] below [cacheDir], normalised. Throws [SecurityException] when the result is not
     * [cacheDir] or inside it: a `..` segment that climbs out, (on Windows) a segment read as a drive, share or parent
     * folder, or a link whose target lies outside. A path with a link on its way is resolved through real paths; without
     * one the spelling decides ([plainlyInside]). A segment the platform cannot name throws [InvalidPathException].
     */
    fun resolveInside(
        cacheDir: Path,
        logicalPath: String,
    ): Path {
        val root = cacheDir.toAbsolutePath().normalize()
        val resolved = root.resolve(logicalPath.trimStart('/')).normalize()
        return if (plainlyInside(root, resolved)) resolved else Pass(cacheDir).resolveInside(logicalPath)
    }

    /**
     * Whether [candidate] (a cache path a client hands back) names a file strictly inside [cacheDir]. A spelling that
     * does not lead into the folder on normalised absolute paths does not count, however the tree resolves (the first
     * check of [resolveInside]). Neither does a link that leads out; another spelling of a file inside does (letter case
     * on Windows, a redundant `.`). When [cacheDir] does not exist yet, the spelling decides.
     */
    fun isInside(
        cacheDir: Path,
        candidate: Path,
    ): Boolean = plainlyInside(cacheDir.toAbsolutePath().normalize(), candidate) || Pass(cacheDir).isInside(candidate)

    internal val realPathObserver = ThreadLocal<() -> Unit>()

    // True when no entry between [root] and [path] is a link or another reparse point: the spelling is the place then. False is
    // "not known", and the full walk answers: a `..` (it may follow a link), a name the platform rewrites, an unreadable entry.
    private fun plainlyInside(
        root: Path,
        path: Path,
    ): Boolean {
        if (path == root || !path.startsWith(root) || path != path.normalize()) return false
        var current = root
        for (name in root.relativize(path)) {
            if (localNameIssue(name.toString()) != null) return false
            current = current.resolve(name)
            val entry =
                try {
                    current.fileSystem.provider().readAttributesIfExists(current, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
                } catch (_: IOException) {
                    return false
                }
            if (entry == null) return true
            if (entry.isSymbolicLink || entry.isOther) return false
        }
        return true
    }

    /**
     * The containment answers of one pass over the cache folder ([isInside], [resolveInside]), remembered. Asked from
     * scratch, each row repeats the walk up to its deepest existing prefix (on Windows an internal exception per absent
     * component) and the probes of every ancestor the rows share, which took minutes on a large drive. Here the folder's
     * real path is taken once, and every probed path is kept, present (with its real path) or absent.
     *
     * The answers are those of the moment a path was probed, so a pass must not outlive the tree it examines: a path
     * created or relinked while it runs is still answered as first found.
     */
    class Pass(
        cacheDir: Path,
    ) {
        private val root: Path = cacheDir.toAbsolutePath().normalize()

        // The folder's own state, resolved at the first containment question: its real path, or that it is absent and
        // the spelling decides.
        private var folderProbed = false
        private var realFolder: Path? = null
        private var folderMissing = false

        // Probed paths, through the real path they resolved to, and paths probed and found absent.
        private val present = HashMap<Path, Path>()
        private val absent = HashSet<Path>()

        // Real-path resolutions this pass has made (a filesystem walk each): what its tests count.
        internal var realPathCalls = 0
            private set

        /** [CachePaths.resolveInside] through this pass: the cache file of [logicalPath], with its rules and exception. */
        fun resolveInside(logicalPath: String): Path {
            val resolved = root.resolve(logicalPath.trimStart('/')).normalize()
            val inside =
                try {
                    val absolute = resolved.toAbsolutePath().normalize()
                    absolute.startsWith(root) && (absolute == root || isInside(resolved))
                } catch (_: java.io.IOError) {
                    // A drive-relative name ("x:name" on Windows) of a drive that does not exist.
                    false
                }
            if (!inside) throw SecurityException("path does not resolve inside the hydration cache: '${CachePaths.forLog(logicalPath)}'")
            return resolved
        }

        /** Whether [candidate] names a file strictly inside the folder — [CachePaths.isInside] through this pass. */
        fun isInside(candidate: Path): Boolean {
            val path =
                try {
                    candidate.toAbsolutePath()
                } catch (_: java.io.IOError) {
                    return false
                }
            val normalised = path.normalize()
            // Before any filesystem access, as [CachePaths.resolveInside]: a spelling that does not lead into the folder
            // does not count, however the tree resolves.
            if (normalised == root || !normalised.startsWith(root)) return false
            val realFolder = folderReal() ?: return folderMissing // absent folder: the spelling decides
            // The deepest existing part of [path] through its real path, and the names below it as given; probes are
            // remembered in [present] and [absent].
            val below = ArrayList<Path>()
            var real: Path
            var current: Path = path
            while (true) {
                val found = probe(current)
                if (found == Probe.UNRESOLVED) return false
                if (found == Probe.EXISTS) {
                    real = present.getValue(current)
                    break
                }
                val name = current.fileName ?: return false
                below.add(name)
                current = current.parent ?: return false
            }
            for (name in below.asReversed()) real = real.resolve(name)
            real = real.normalize()
            return real != realFolder && real.startsWith(realFolder)
        }

        /**
         * The size of the regular file the cache holds for [logicalPath]: `Files.size(resolveInside(path))` with one
         * real-path walk per FOLDER the pass sees instead of one per file (the walk of a file costs ~8 ms on Windows).
         * The folder above is resolved and checked once; the file itself is read as the entry it is, links not followed.
         *
         * The cases that are not that plain take the full walk and keep its answers and exceptions: a name with a `:` (a
         * stream on Windows), an absent or unresolvable folder above, and an entry that is a link or no regular file.
         * Throws what [resolveInside] and `Files.size` throw.
         */
        fun sizeOf(logicalPath: String): Long {
            val absolute = absoluteInside(logicalPath)
            val name = absolute.fileName
            val parent = absolute.parent
            if (name == null || parent == null || ':' in name.toString()) return Files.size(resolveInside(logicalPath))
            val realFolder = folderReal() ?: throw folderUnavailable(logicalPath)
            if (probe(parent) != Probe.EXISTS) return Files.size(resolveInside(logicalPath))
            val realParent = present.getValue(parent)
            if (realParent != realFolder && !realParent.startsWith(realFolder)) throw refused(logicalPath)
            val attributes =
                Files.readAttributes(realParent.resolve(name), java.nio.file.attribute.BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
            return if (attributes.isRegularFile) attributes.size() else Files.size(resolveInside(logicalPath))
        }

        /**
         * Whether the cache holds a file for [logicalPath]: `Files.exists(resolveInside(path))`, with its containment and
         * [SecurityException], at one attribute read per file (the folder above is resolved and checked once, as in
         * [sizeOf]; links not followed; no exception for the absent case). The odd cases (a `:` in the name, an absent or
         * unresolvable folder above, a link or an entry that is neither file nor folder) take the full walk.
         */
        fun exists(logicalPath: String): Boolean {
            val absolute = absoluteInside(logicalPath)
            val name = absolute.fileName
            val parent = absolute.parent
            if (name == null || parent == null || ':' in name.toString()) return Files.exists(resolveInside(logicalPath))
            val realFolder = folderReal() ?: return Files.exists(resolveInside(logicalPath))
            if (probe(parent) != Probe.EXISTS) return Files.exists(resolveInside(logicalPath))
            val realParent = present.getValue(parent)
            if (realParent != realFolder && !realParent.startsWith(realFolder)) throw refused(logicalPath)
            val entry = realParent.resolve(name)
            val attributes =
                entry.fileSystem.provider().readAttributesIfExists(
                    entry,
                    java.nio.file.attribute.BasicFileAttributes::class.java,
                    LinkOption.NOFOLLOW_LINKS,
                ) ?: return false
            return if (attributes.isRegularFile || attributes.isDirectory) true else Files.exists(resolveInside(logicalPath))
        }

        // The first check of [resolveInside], before any filesystem access: the spelling leads into the folder.
        private fun absoluteInside(logicalPath: String): Path {
            val absolute =
                try {
                    root.resolve(logicalPath.trimStart('/')).normalize().toAbsolutePath().normalize()
                } catch (_: java.io.IOError) {
                    throw refused(logicalPath) // a drive-relative name of a drive that does not exist
                }
            if (absolute == root || !absolute.startsWith(root)) throw refused(logicalPath)
            return absolute
        }

        // An absent folder holds no file (the spelling decides, and `Files.size` then finds nothing); an unreadable one
        // cannot be checked.
        private fun folderUnavailable(logicalPath: String): Exception =
            if (folderMissing) NoSuchFileException(root.toString()) else refused(logicalPath)

        private fun refused(logicalPath: String) =
            SecurityException("path does not resolve inside the hydration cache: '${CachePaths.forLog(logicalPath)}'")

        /** What the pass found when it probed a path. */
        private enum class Probe { EXISTS, ABSENT, UNRESOLVED }

        /**
         * What the pass finds at [path], remembered: [Probe.EXISTS] (the real path is in [present]), [Probe.ABSENT], or
         * [Probe.UNRESOLVED] for a path that is there but cannot be resolved, where the walk gives up.
         */
        private fun probe(path: Path): Probe {
            present[path]?.let { return Probe.EXISTS }
            if (path in absent) return Probe.ABSENT
            if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
                absent.add(path)
                return Probe.ABSENT
            }
            val real =
                try {
                    resolveRealPath(path)
                } catch (_: IOException) {
                    return Probe.UNRESOLVED
                }
            present[path] = real
            return Probe.EXISTS
        }

        private fun resolveRealPath(path: Path): Path {
            realPathCalls++
            realPathObserver.get()?.invoke()
            return path.toRealPath()
        }

        // The folder's real path, or null when it is absent ([folderMissing] decides the lexical answer) or cannot
        // be read at all (no path below it can be checked, as in [CachePaths.isInside]).
        private fun folderReal(): Path? {
            if (!folderProbed) {
                folderProbed = true
                var real: Path? = null
                var missing = false
                try {
                    real = resolveRealPath(root)
                } catch (_: NoSuchFileException) {
                    missing = true
                } catch (_: IOException) {
                    // Unreadable: nothing below it can be checked either.
                }
                realFolder = real
                folderMissing = missing
            }
            return realFolder
        }
    }

    /**
     * For passes over rows: the cache file of [path] through [resolve], or null when the path does not resolve inside the
     * cache ([SecurityException]) or names nothing the platform can hold ([InvalidPathException]). The pass then skips
     * the row's cache side. Logged at WARN once per path.
     */
    fun forRow(
        path: String,
        log: Logger,
        resolve: (String) -> Path,
    ): Path? =
        try {
            resolve(path)
        } catch (e: SecurityException) {
            warnOnce(path, log)
            null
        } catch (e: InvalidPathException) {
            warnOnce(path, log)
            null
        }

    private fun warnOnce(
        path: String,
        log: Logger,
    ) {
        if (warnedRows.add(path)) {
            log.warn("skipping the hydration cache of a row whose path does not resolve inside it: '{}'", LogPath.of(path))
            log.debug("skipping the hydration cache of a row whose path does not resolve inside it: '{}'", forLog(path))
        }
    }

    /** [path] for a log line: control characters shown as `?`, at most [LOG_MAX_CHARS] characters. */
    fun forLog(path: String): String {
        val shown = if (path.length > LOG_MAX_CHARS) path.take(LOG_MAX_CHARS) + "..." else path
        return buildString(shown.length) {
            for (c in shown) append(if (c.code < 0x20 || c.code == 0x7F) '?' else c)
        }
    }
}
