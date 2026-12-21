package org.krost.unidrive.xtra

import org.krost.unidrive.io.OwnerOnly
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.file.FileAlreadyExistsException
import java.nio.file.FileSystemException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.PosixFilePermissions
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * Installs [bytes] as the new key file [keyPath] only if no file is there, atomically: of two initializations (or
 * imports) racing for one path, the first lands and the other refuses ([IllegalStateException]) before its key
 * encrypted anything. A replace would make every file the first key sealed unreadable.
 */
internal fun createKeyFileExclusively(
    keyPath: Path,
    bytes: ByteArray,
    verify: (Path) -> Unit,
) {
    try {
        createOwnerOnlyExclusively(keyPath, bytes, verify)
    } catch (e: FileAlreadyExistsException) {
        throw IllegalStateException(
            "An X-tra key file already exists at $keyPath (another run created it first); this run's key was discarded " +
                "before it encrypted anything, and the existing key is unchanged.",
            e,
        )
    }
}

/**
 * Writes [bytes] to [target] only if nothing is there (a dangling link included), or throws
 * [FileAlreadyExistsException] and leaves what is there. The bytes go first to an owner-only staged sibling (synced and
 * checked by [verify]), which is then hard-linked to [target]: creating a link fails when the target exists, on POSIX
 * and NTFS alike, so existence check and install are one step. Without hard links (FAT, exFAT, some shares) it falls
 * back to [publishByMove].
 */
fun createOwnerOnlyExclusively(
    target: Path,
    bytes: ByteArray,
    verify: (Path) -> Unit = {},
) {
    Files.createDirectories(target.toAbsolutePath().parent)
    val staged = target.resolveSibling("${target.fileName}.new-${UUID.randomUUID()}")
    try {
        OwnerOnlyAtomicWrite.replace(staged, bytes, verify = verify)
        try {
            Files.createLink(target, staged)
        } catch (e: FileAlreadyExistsException) {
            throw e
        } catch (_: UnsupportedOperationException) {
            publishByMove(staged, target)
        } catch (_: FileSystemException) {
            publishByMove(staged, target)
        }
    } finally {
        Files.deleteIfExists(staged)
    }
}

/**
 * Publishes [staged] at [target] where hard links are unavailable: a create-new placeholder takes the name (failing on
 * anything there, a dangling link included), then one rename replaces it, so a file landing at [target] meanwhile is
 * refused instead of replaced. A crash between the two steps leaves an empty file at [target], which the next export or
 * install refuses by name.
 */
internal fun publishByMove(
    staged: Path,
    target: Path,
) {
    Files.createFile(target)
    Files.move(staged, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
}

/**
 * Runs [action] holding the one lock every replacement of the key file [keyPath] takes, across threads and processes: a
 * monitor per path for this JVM (a file lock does not exclude two threads of one process) plus an exclusive lock on the
 * persistent `<key file>.lock`. The key file is every encrypted file's only key, so check, backup of the retired key
 * and replace are one step: two forced imports interleaving would otherwise retire the same key and lose the first.
 */
internal fun <T> withKeyFileLock(
    keyPath: Path,
    action: () -> T,
): T {
    val path = keyPath.toAbsolutePath().normalize()
    val parent = path.parent ?: throw IOException("key path has no parent folder: $path")
    Files.createDirectories(parent)
    val lockPath = parent.resolve("${path.fileName}.lock")
    return synchronized(keyFileMonitors.computeIfAbsent(path) { Any() }) {
        createLockFile(lockPath)
        FileChannel.open(lockPath, StandardOpenOption.WRITE).use { channel ->
            OwnerOnly.requireFile(lockPath)
            channel.lock().use { action() }
        }
    }
}

private val keyFileMonitors = ConcurrentHashMap<Path, Any>()

/** The refusal of a change-passphrase whose loaded key is no longer the one in [keyPath]. */
internal fun keyFileChangedSinceLoad(keyPath: Path): String =
    "The X-tra key file at $keyPath changed since this run loaded it (another run replaced it); the passphrase was not " +
        "changed and the key now there is unchanged. Run the change again."

private fun createLockFile(lockPath: Path) {
    if (Files.exists(lockPath)) return
    try {
        Files.createFile(lockPath, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))
    } catch (_: UnsupportedOperationException) {
        try {
            Files.createFile(lockPath)
        } catch (_: FileAlreadyExistsException) {
            // Another process created the persistent lock file.
        }
    } catch (_: FileAlreadyExistsException) {
        // Another process created the persistent lock file.
    }
}

/**
 * Copies the key file [keyPath] to a retired sibling `<name>.bak-<millis>` (the next free millisecond if taken) before
 * a forced import replaces it, so the files the old key encrypted stay decryptable if the import was the wrong one.
 * Call it inside [withKeyFileLock].
 */
internal fun retireKeyFile(keyPath: Path) {
    var stamp = System.currentTimeMillis()
    var retired = keyPath.resolveSibling("${keyPath.fileName}.bak-$stamp")
    while (Files.exists(retired)) retired = keyPath.resolveSibling("${keyPath.fileName}.bak-${++stamp}")
    OwnerOnlyAtomicWrite.replace(retired, produce = { Files.readAllBytes(keyPath) })
}
