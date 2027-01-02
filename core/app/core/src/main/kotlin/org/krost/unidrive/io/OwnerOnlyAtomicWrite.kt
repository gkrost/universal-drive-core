package org.krost.unidrive.io

import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.PosixFilePermissions

/**
 * The one way the engine replaces a file that holds secrets or paths (config.toml, the vault, credential files, the
 * verify report) without a torn or world-readable window. The bytes go to an owner-only ([OwnerOnly]) temp file in
 * the same folder before the first byte is written, are forced to disk (`channel.force(true)`: a power loss never
 * leaves a renamed-but-empty file), checked by the caller, then atomically moved over the target. A failure before
 * the move leaves the target as it was and removes the temp file.
 *
 * The file must end up owner-only or the write is refused ([IOException], nothing written). Only a caller writing
 * to a user-chosen place that may lack POSIX modes and ACLs (FAT, a share) passes `onUnrestricted`: the write then
 * proceeds and the callback gets the [OwnerOnly.Outcome]. The engine's own folders are owner-only, so a failure
 * there is a real problem. The caller creates the target's folder.
 */
public object OwnerOnlyAtomicWrite {
    private val log = LoggerFactory.getLogger(OwnerOnlyAtomicWrite::class.java)

    /**
     * @param produce the bytes, asked for once the owner-only temp file exists, so a secret is never serialized before
     *   there is a file that only the current user can read to put it in
     * @param onUnrestricted null (the default): refuse when the temp file cannot be made owner-only. Otherwise called with
     *   the outcome, and the write goes ahead
     * @param beforeCommit test seam, runs once the temp file is written and synced (a crash is an exception here)
     * @param verify throws when the temp file must not replace [target]
     */
    public fun replace(
        target: Path,
        produce: () -> ByteArray,
        onUnrestricted: ((OwnerOnly.Outcome) -> Unit)? = null,
        beforeCommit: (Path) -> Unit = {},
        verify: (Path) -> Unit = {},
    ) {
        replace(target, produce, onUnrestricted, beforeCommit, verify, Steps())
    }

    public fun replace(
        target: Path,
        bytes: ByteArray,
        onUnrestricted: ((OwnerOnly.Outcome) -> Unit)? = null,
        beforeCommit: (Path) -> Unit = {},
        verify: (Path) -> Unit = {},
    ) {
        replace(target, { bytes }, onUnrestricted, beforeCommit, verify, Steps())
    }

    // The file-system steps of [replace], replaceable by a test: [restrict] can fail like a FAT volume, [move] like a held file.
    internal class Steps(
        val restrict: (Path) -> OwnerOnly.Outcome = OwnerOnly::restrictFile,
        val lockRetry: (() -> Unit) -> Unit = { withLocalIoRetryBlocking(it) },
        val move: (Path, Path, Boolean) -> Unit = ::moveOver,
    )

    @Suppress("TooGenericExceptionCaught") // whatever fails, the temp file goes and the failure is rethrown unchanged
    internal fun replace(
        target: Path,
        produce: () -> ByteArray,
        onUnrestricted: ((OwnerOnly.Outcome) -> Unit)?,
        beforeCommit: (Path) -> Unit,
        verify: (Path) -> Unit,
        steps: Steps,
    ) {
        val restrict = steps.restrict
        val lockRetry = steps.lockRetry
        val move = steps.move
        val tmp = createTempFile(target, onUnrestricted, restrict)
        try {
            val bytes = produce()
            FileChannel.open(tmp, StandardOpenOption.WRITE).use { channel ->
                val buffer = ByteBuffer.wrap(bytes)
                while (buffer.hasRemaining()) channel.write(buffer)
                channel.force(true)
            }
            beforeCommit(tmp)
            verify(tmp)
            // On Windows a scanner, the indexer or a reader may hold the target briefly: retry the move rather than fail a save already on disk.
            lockRetry {
                try {
                    move(tmp, target, true)
                } catch (_: AtomicMoveNotSupportedException) {
                    // Local infrastructure path, intentionally unhashed.
                    log.warn("Filesystem rejected ATOMIC_MOVE at {} — falling back to non-atomic replace", target)
                    move(tmp, target, false)
                }
            }
        } catch (e: Throwable) {
            // A temp file that cannot be deleted (a scanner holds it) must not replace the failure that matters.
            runCatching { Files.deleteIfExists(tmp) }.exceptionOrNull()?.let(e::addSuppressed)
            throw e
        }
        Files.deleteIfExists(tmp)
    }

    private fun moveOver(
        from: Path,
        to: Path,
        atomic: Boolean,
    ) {
        if (atomic) {
            Files.move(from, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        } else {
            Files.move(from, to, StandardCopyOption.REPLACE_EXISTING)
        }
    }

    private fun createTempFile(
        target: Path,
        onUnrestricted: ((OwnerOnly.Outcome) -> Unit)?,
        restrict: (Path) -> OwnerOnly.Outcome,
    ): Path {
        val folder = target.toAbsolutePath().parent ?: throw IOException("path has no parent folder: $target")
        val prefix = tempPrefix(target.fileName.toString())
        val tmp =
            if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
                val ownerOnly = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))
                Files.createTempFile(folder, prefix, ".tmp", ownerOnly)
            } else {
                Files.createTempFile(folder, prefix, ".tmp")
            }
        try {
            // Before any byte is written; Windows has no mode bits, so the inherited ACL becomes an owner-only one.
            val outcome = restrict(tmp)
            if (!outcome.restricted) {
                if (onUnrestricted == null) throw IOException("Could not restrict $tmp to the current user: $outcome")
                onUnrestricted(outcome)
            }
        } catch (e: Exception) {
            Files.deleteIfExists(tmp)
            throw e
        }
        return tmp
    }

    // The target's name is cut to [MAX_PREFIX_BYTES] UTF-8 bytes (on a character boundary) so a name near the 255-byte component limit still gets a temp name that fits.
    internal fun tempPrefix(fileName: String): String {
        var end = fileName.length
        while (end > 0 && fileName.substring(0, end).toByteArray(Charsets.UTF_8).size > MAX_PREFIX_BYTES) {
            end--
            if (end > 0 && Character.isLowSurrogate(fileName[end])) end-- // never between the halves of a character
        }
        return fileName.substring(0, end) + "."
    }

    private const val MAX_PREFIX_BYTES = 100
}
