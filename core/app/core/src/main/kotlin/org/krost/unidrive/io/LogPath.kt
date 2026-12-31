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
import java.util.Collections
import java.util.IdentityHashMap
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/**
 * How a cloud path is named in a WARN, ERROR or INFO line: a 12-hex HMAC-SHA256 under a random key, made on first use
 * and kept owner-only in the config folder. One path gives one text per install, and without the key it cannot be
 * reversed or guessed. A converted site logs the clear path at DEBUG beside its line.
 * Without [use], or with an unreadable key file, a key lives in memory for the process; the clear path is never the
 * fallback.
 * [warn], [error] and [info] take arguments marked by [hashed], [hashedList] or [atDebug] (a detail such as an
 * exception message, which can carry a name, shows as "(at DEBUG)") and log the clear values at DEBUG.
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
        // Longest first: punctuation inside a name cannot identify where the path ends.
        val rootsPattern: Regex? =
            roots.takeIf { it.isNotEmpty() }?.let { r ->
                val alternatives = r.sortedByDescending { it.length }.joinToString("|") { Regex.escape(it) }
                Regex("(?:$alternatives)", if (ignoreRootCase) setOf(RegexOption.IGNORE_CASE) else emptySet())
            }
    }

    @Volatile private var state: State? = null

    // Test seam for the repair race. Each phase fires once per repair on the thread calling [use]: TEMP_WRITTEN, VERIFIED
    // (right before the move), MOVED (before the adopt re-read). A hook must not throw: a throw ends in the process key
    // with a WARN. Null in production.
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

    /** [hashed] for a list: joined by commas, then [suffix]. Texts are made only for a line that goes out. */
    public fun hashedList(
        paths: Collection<Any?>,
        suffix: String = "",
    ): Any = LogArgument({ paths.joinToString(",") + suffix }) { paths.joinToString(",") { of(it.toString()) } + suffix }

    /** "(at DEBUG)" on the line, such as for an exception's message. */
    public fun atDebug(detail: Any?): Any = LogArgument({ detail }) { AT_DEBUG }

    public fun frames(error: Throwable): String {
        val seen = Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
        return generateSequence(error) { it.cause }
            .takeWhile { seen.add(it) }
            .take(SHOWN_CAUSES)
            .joinToString("\nCaused by: ") { t -> t.javaClass.name + t.stackTrace.take(SHOWN_FRAMES).joinToString("") { "\n\tat $it" } }
    }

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

    // A trailing atDebug(throwable) puts the trace on the DEBUG line only.
    private fun debugBeside(
        log: Logger,
        format: String,
        arguments: Array<out Any?>,
    ) {
        if (!log.isDebugEnabled) return
        log.debug(format, *Array(arguments.size) { i -> arguments[i].let { if (it is LogArgument) it.clear() else it } })
    }

    /**
     * Redacts URLs in [text] with no known-root match. A sole match at the start hashes the whole text; a later or repeated
     * match is ambiguous and returns null. Use [of] for a known path.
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

    // A key file an older version made wider is tightened when read. Best effort: a failure is a WARN; a file system
    // without POSIX modes is left as is.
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

    // Owner-only temp file, then linked into place, so a second process never reads a half-written key.
    private fun makeKey(keyFile: Path): ByteArray? {
        val key = newKey()
        val temp = keyFile.resolveSibling("$KEY_FILE.${System.nanoTime()}.tmp")
        try {
            Files.write(createOwnerOnlyFile(temp), key)
            Files.createLink(keyFile, temp)
            return key
        } catch (_: FileAlreadyExistsException) {
            // A file in the key's place that is not a key (empty, truncated) would fall back on every start, so it is replaced by
            // one atomic move, with a WARN. It is re-read right before the move and replaced only while it holds the same unusable
            // bytes, so a key another start wrote is kept and adopted. A start losing the remaining window keeps its own key until
            // restart; closing it would take a file lock. A folder or unreplaceable file stays and the caller falls back.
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
                }
            }
        } finally {
            try {
                Files.deleteIfExists(temp)
            } catch (_: IOException) {
            }
        }
    }

    private fun fallback(why: String): ByteArray {
        log.warn("The path hash key log-path.key cannot be used ({}); hashes last until this process ends", why)
        return processKey
    }
}

private const val AT_DEBUG = "(at DEBUG)"
private const val SHOWN_FRAMES = 12
private const val SHOWN_CAUSES = 8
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
