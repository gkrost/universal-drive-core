package org.krost.unidrive.io

import org.krost.unidrive.http.UrlRedaction
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.attribute.PosixFileAttributeView
import java.nio.file.attribute.PosixFilePermissions
import java.security.SecureRandom
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/**
 * How a cloud path is named in a WARN, ERROR or INFO line: a 12-hex-character HMAC-SHA256 of the path under a random key
 * that is made on first use and lives owner-only in the config folder. The same path gives the same text within one
 * install, so lines about one file can be matched, and another install, or anyone without the key, cannot turn the text
 * back into a path or test a guess. A converted site logs the clear path at DEBUG beside its WARN.
 *
 * Without [use], or when the key file cannot be read or made, a key lives in memory for the process: the text is still
 * a hash, stable until the process ends. The clear path is never the fallback.
 *
 * [warn], [error] and [info] log a line whose arguments are marked by [hashed], [hashedList] or [atDebug]: the marked
 * paths by their hash, a detail (an exception's message, which can carry a name) as "(at DEBUG)", and the same line
 * with the clear values at DEBUG. They hand the arguments on to slf4j as varargs, so they spread them.
 */
@Suppress("TooManyFunctions", "SpreadOperator")
public object LogPath {
    private val log = LoggerFactory.getLogger(LogPath::class.java)

    internal const val KEY_FILE: String = "log-path.key"

    private val processKey: ByteArray by lazy { newKey() }

    private class State(
        val key: ByteArray,
        roots: List<String>,
        ignoreRootCase: Boolean,
    ) {
        // Match roots longest first. Punctuation inside a name cannot identify where the path ends.
        val rootsPattern: Regex? =
            roots.takeIf { it.isNotEmpty() }?.let { r ->
                val alternatives = r.sortedByDescending { it.length }.joinToString("|") { Regex.escape(it) }
                Regex("(?:$alternatives)", if (ignoreRootCase) setOf(RegexOption.IGNORE_CASE) else emptySet())
            }
    }

    @Volatile private var state: State? = null

    // A seam for the repair-race tests, reporting a repair's phases in order: TEMP_WRITTEN once the repair temp
    // holds its bytes, VERIFIED once the verify re-read has passed (right before the move), MOVED once the move
    // has replaced the file (before the adopt re-read). Each phase fires at most once per repair, on the thread
    // that called [use], so a test can play another start's steps in exactly the window it pins. A hook must not
    // throw: a throw is not caught here — it leaves makeKey through loadKey's catch, and the start falls back to
    // the process key with a WARN. Acceptable for a test seam, whose own assertions then fail. Null in production.
    @Volatile internal var onRepairPhase: ((RepairPhase) -> Unit)? = null

    internal enum class RepairPhase { TEMP_WRITTEN, VERIFIED, MOVED }

    /** Reads or makes the key in [configDir] and remembers [roots] (sync roots, mount roots) for [message]. */
    public fun use(
        configDir: Path,
        roots: Collection<Path> = emptyList(),
    ) {
        state =
            State(
                loadKey(configDir.resolve(KEY_FILE)),
                roots.map { it.toString() }.filter { it.isNotEmpty() },
                Os.isWindows(),
            )
    }

    internal fun reset() {
        state = null
    }

    public fun of(path: Path): String = of(path.toString())

    public fun of(path: String): String = hash(current().key, path)

    /** A log argument that names a path: its hash on the line of the level, the clear text on the DEBUG line beside it. */
    public fun hashed(path: Any?): Any = LogArgument({ path }) { of(path.toString()) }

    public fun hashed(
        path: String,
        shown: String,
    ): Any = LogArgument({ shown }) { of(path) }

    /**
     * The same for a list of paths: each is hashed on the line, the list is joined by commas, [suffix] follows it. Each
     * text is made only for a line that goes out, so a long list costs nothing at a level that is off.
     */
    public fun hashedList(
        paths: Collection<Any?>,
        suffix: String = "",
    ): Any = LogArgument({ paths.joinToString(",") + suffix }) { paths.joinToString(",") { of(it.toString()) } + suffix }

    /** A log argument that stays off the line of the level, such as an exception's message: "(at DEBUG)" there. */
    public fun atDebug(detail: Any?): Any = LogArgument({ detail }) { AT_DEBUG }

    public fun warn(
        log: Logger,
        format: String,
        vararg arguments: Any?,
    ) {
        if (log.isWarnEnabled) log.warn(format, *onLine(arguments))
        debugBeside(log, format, arguments)
    }

    public fun error(
        log: Logger,
        format: String,
        vararg arguments: Any?,
    ) {
        if (log.isErrorEnabled) log.error(format, *onLine(arguments))
        debugBeside(log, format, arguments)
    }

    public fun info(
        log: Logger,
        format: String,
        vararg arguments: Any?,
    ) {
        if (log.isInfoEnabled) log.info(format, *onLine(arguments))
        debugBeside(log, format, arguments)
    }

    private fun onLine(arguments: Array<out Any?>): Array<Any?> =
        Array(arguments.size) { i ->
            when (val a = arguments[i]) {
                is LogArgument -> a.onLine()
                else -> a
            }
        }

    // A trailing atDebug(throwable) is the exception of the DEBUG line, so its trace is there and not on the other.
    private fun debugBeside(
        log: Logger,
        format: String,
        arguments: Array<out Any?>,
    ) {
        if (!log.isDebugEnabled) return
        log.debug(format, *Array(arguments.size) { i -> arguments[i].let { if (it is LogArgument) it.clear() else it } })
    }

    /**
     * Redacts URLs in [text] with no known-root match. If the sole match starts the text, hashes the whole text.
     * A later or repeated match is ambiguous and returns null. Use [of] when the input is a known path.
     */
    public fun message(text: String): String? {
        val s = current()
        val first = s.rootsPattern?.find(text) ?: return UrlRedaction.redact(text)
        if (first.range.first != 0 || first.next() != null) return null
        return hash(s.key, text)
    }

    private fun current(): State = state ?: State(processKey, emptyList(), ignoreRootCase = false)

    @Suppress("TooGenericExceptionCaught") // whatever goes wrong with the key, logging goes on with the process key
    private fun loadKey(keyFile: Path): ByteArray =
        try {
            readKey(keyFile) ?: makeKey(keyFile) ?: readKey(keyFile) ?: fallback("it is not a key")
        } catch (e: Exception) {
            fallback(e.javaClass.simpleName)
        }

    // Creation makes the key owner-only; a file an older version made wider is tightened when it is read, so the
    // decision's "owner-only in the config folder" holds for the file's whole life. Best effort: a failure to
    // tighten is a WARN, never a broken command. A file system without POSIX modes is left as it is.
    @Suppress("TooGenericExceptionCaught") // whatever goes wrong with the key, logging goes on with the process key
    private fun readKey(keyFile: Path): ByteArray? {
        val bytes = if (Files.isRegularFile(keyFile)) Files.readAllBytes(keyFile).takeIf { it.size == KEY_BYTES } else null
        if (bytes == null) return null
        try {
            if (!Files.getFileStore(keyFile).supportsFileAttributeView(PosixFileAttributeView::class.java)) return bytes
            if (Files.getPosixFilePermissions(keyFile) != OWNER_ONLY) {
                Files.setPosixFilePermissions(keyFile, OWNER_ONLY)
                log.warn("The path hash key log-path.key was wider than owner-only; it was tightened")
            }
        } catch (e: Exception) {
            log.warn("The path hash key log-path.key could not be tightened to owner-only ({})", e.javaClass.simpleName)
        }
        return bytes
    }

    // Written to an owner-only temp file and linked into place, so a second process never reads a half-written key.
    private fun makeKey(keyFile: Path): ByteArray? {
        val key = newKey()
        val temp = keyFile.resolveSibling("$KEY_FILE.${System.nanoTime()}.tmp")
        try {
            Files.write(createOwnerOnlyFile(temp), key)
            Files.createLink(keyFile, temp)
            return key
        } catch (_: FileAlreadyExistsException) {
            // A file in the key's place that is not a key (empty, truncated — an older version could leave it) would
            // fall back on every start, so the install never regains restart-stable hashes on its own. It is replaced
            // with one atomic move, with one WARN. Two starts that race over one corrupt file: the file is re-read
            // right before it is replaced, and it is replaced only while it still holds exactly the unusable bytes
            // just read — a key another start wrote meanwhile is kept, and this start adopts it (loadKey re-reads);
            // after the move the key on disk is adopted as well. What does not hold: the window between the verify
            // re-read and the move — a start that loses it keeps its own key until it restarts, and the install's
            // next start converges on the file's bytes; closing that window would take a file lock. A folder in the
            // key's place, or a file that cannot be replaced, stays as it is and the caller falls back.
            val unusable =
                try {
                    Files.readAllBytes(keyFile).takeIf { it.size != KEY_BYTES }
                } catch (_: IOException) {
                    null
                } ?: return null
            val repairTemp = keyFile.resolveSibling("$KEY_FILE.${System.nanoTime()}.tmp")
            try {
                Files.write(createOwnerOnlyFile(repairTemp), key)
                onRepairPhase?.invoke(RepairPhase.TEMP_WRITTEN)
                val stillUnusable =
                    try {
                        Files.readAllBytes(keyFile).contentEquals(unusable)
                    } catch (_: IOException) {
                        false
                    }
                if (!stillUnusable) return null // a key another start wrote meanwhile: keep it, adopt it
                onRepairPhase?.invoke(RepairPhase.VERIFIED)
                Files.move(repairTemp, keyFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
                log.warn("The path hash key log-path.key did not hold a key; it was replaced")
                onRepairPhase?.invoke(RepairPhase.MOVED)
                return readKey(keyFile) ?: key // adopt the key on disk; ours if no other start moved after us
            } catch (_: FileAlreadyExistsException) {
                return null // another start replaced it first; the caller re-reads its key
            } finally {
                try {
                    Files.deleteIfExists(repairTemp)
                } catch (_: IOException) {
                    // the repair temp is owner-only; nothing more to do
                }
            }
        } finally {
            try {
                Files.deleteIfExists(temp)
            } catch (_: IOException) {
                // the temp file is owner-only; nothing more to do
            }
        }
    }

    private fun fallback(why: String): ByteArray {
        log.warn("The path hash key log-path.key cannot be used ({}); hashes last until this process ends", why)
        return processKey
    }
}

private const val AT_DEBUG = "(at DEBUG)"
private const val KEY_BYTES = 32
private const val HASH_CHARS = 12
private const val ALGORITHM = "HmacSHA256"

private class LogArgument(
    val clear: () -> Any?,
    val onLine: () -> Any?,
)

private val OWNER_ONLY = PosixFilePermissions.fromString("rw-------")

private fun newKey(): ByteArray = ByteArray(KEY_BYTES).also { SecureRandom().nextBytes(it) }

private fun hash(
    key: ByteArray,
    path: String,
): String {
    val mac = Mac.getInstance(ALGORITHM).apply { init(SecretKeySpec(key, ALGORITHM)) }
    return mac.doFinal(path.toByteArray(Charsets.UTF_8)).joinToString("") { "%02x".format(it) }.take(HASH_CHARS)
}
