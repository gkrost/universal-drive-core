package org.krost.unidrive.sync

import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.FileTime
import java.time.Instant
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.io.LinkedEntries
import org.krost.unidrive.io.moveFile
import org.krost.unidrive.io.withLocalIoRetryBlocking

// The shapes a placeholder or download artifact in the sync root can have — anything else
// is real user content, which the recovery download must never overwrite:
//  - a fresh placeholder / interrupted-before-first-byte download: a 0-byte stub
//    (createPlaceholder, or applyDownload killed before writing);
//  - a partial download: applyDownload writes the sync-root path directly, so a kill
//    mid-download leaves a prefix of the remote bytes; recovery finishing it is what
//    main's UD-225 loop already does, and uploading the prefix would truncate the remote;
//  - a freed placeholder: a sparse remoteSize of zeros stamped with the remote modified
//    time (dehydrate). A tool that touches the mtime afterwards (the touch-happy
//    property handlers from archive#396) must not turn it back into an upload of the stub, so
//    the zeros themselves are checked, also at the size the row records (the cloud's changed since).
// [shorterIsPartialDownload] says whether a file shorter than the remote size counts as that
// partial download. LocalScanner passes false: every provider downloads to a temp name and renames
// it, so a short file at the real path is far more likely a user's short edit than a kill-truncated
// download, and keeping a stray prefix as a conflict copy loses nothing while overwriting an edit does.
internal fun looksLikePlaceholder(
    local: Path,
    entry: SyncEntry,
    shorterIsPartialDownload: Boolean = true,
): Boolean {
    val size = Files.size(local)
    if (size == 0L) return true
    if (shorterIsPartialDownload && size < entry.remoteSize) return true
    if (size == entry.remoteSize && entry.remoteSize > 0L) {
        val remoteModified = entry.remoteModified
        if (remoteModified != null &&
            Files.getLastModifiedTime(local).toMillis() == remoteModified.toEpochMilli()
        ) {
            return true
        }
        return isAllZero(local)
    }
    return !entry.isHydrated && size == entry.localSize && isAllZero(local)
}

internal fun isAllZero(path: Path): Boolean =
    runCatching {
        Files.newInputStream(path).use { input ->
            val buf = ByteArray(64 * 1024)
            var allZero = true
            while (allZero) {
                val n = input.read(buf)
                if (n < 0) break
                for (i in 0 until n) {
                    if (buf[i] != 0.toByte()) {
                        allZero = false
                        break
                    }
                }
            }
            allZero
        }
    }.getOrDefault(false)

@Suppress("TooManyFunctions") // the local file operations of the sync root, kept together; prepareParent is the 15th
open class PlaceholderManager(
    protected val syncRoot: Path,
) {
    /**
     * archive#737: whether a file in the way of a parent folder may go without a copy. The default never
     * lets one go; the sync engine installs a guard that checks the file's state row.
     */
    @Volatile
    var fileInTheWayGuard: FileInTheWayGuard = FileInTheWayGuard { _, _ -> false }

    /** archive#737: told about every file kept as a conflict copy: (its path, the copy's path), both sync-root-relative. */
    @Volatile
    var onFileKeptAside: ((relativePath: String, copyRelativePath: String) -> Unit)? = null

    fun resolveLocal(remotePath: String): Path = safeResolveLocal(syncRoot, remotePath)

    // UD-222: placeholders never pre-allocate bytes. A stub is a 0-byte file + isHydrated=false in
    // the DB; real content arrives via provider.download. Previously setLength(size) was used as
    // a "sparse placeholder", but NTFS does not auto-sparse setLength — it fully allocates zero
    // bytes — so a 346 GB OneDrive turned into 346 GB of NUL-byte files on disk (UD-712 run).
    // UD-209a (2026-05-01): even on Linux, RandomAccessFile.setLength(N) is JDK-implementation-
    // dependent — JDK 21 jbrsdk emits ftruncate(0)+write(zeros, N) rather than ftruncate(N), so
    // setLength-based placeholders fully allocate the file there too. Apps opening the stub see
    // NUL bytes either way, indistinguishable from corruption. True placeholders belong to CfApi
    // (UD-401/402/403).
    open fun createPlaceholder(
        remotePath: String,
        size: Long,
        modified: Instant?,
    ) {
        val local = prepareParent(remotePath)

        // archive#802: a file another process still holds open used to fail the whole staging; a short lock is retried.
        withLocalIoRetryBlocking { Files.deleteIfExists(local) }
        withLocalIoRetryBlocking { Files.createFile(local) }

        if (modified != null) {
            withLocalIoRetryBlocking { Files.setLastModifiedTime(local, FileTime.from(modified)) }
        }
    }

    // The folder a file at [remotePath] goes into, ready, and the file's local path. Split from createPlaceholder for a
    // download that places the file itself (archive#1045) and needs no stub first.
    fun prepareParent(remotePath: String): Path {
        val local = resolveLocal(remotePath)
        // A parent component may exist as a file when a folder and a same-named file share a path
        // (Internxt allows this since files and folders have separate API namespaces), or when the
        // remote turned a file into a folder. That component must become a directory so
        // createDirectories succeeds. archive#737: never by deleting the file: see [FileInTheWay.clear].
        val root = syncRoot.toAbsolutePath().normalize()
        var check: Path? = local.parent
        while (check != null && check != root) {
            if (Files.isRegularFile(check)) {
                FileInTheWay.clear(root, check, fileInTheWayGuard, onFileKeptAside, ::moveAside)
                break
            }
            check = check.parent
        }
        Files.createDirectories(local.parent)
        return local
    }

    /**
     * archive#737: renames [source] to [target], in the same directory. Never replaces an existing [target]
     * (a [java.nio.file.FileAlreadyExistsException] instead). Open for tests that need the rename to fail.
     */
    protected open fun moveAside(
        source: Path,
        target: Path,
    ) {
        withLocalIoRetryBlocking { Files.move(source, target) }
    }

    /**
     * The local half of a remote rename. Open so a test can fail it once; production is [moveFile].
     */
    open fun moveLocal(
        source: Path,
        target: Path,
        replaceExisting: Boolean,
    ) {
        moveFile(source, target, replaceExisting)
    }

    fun createFolder(
        remotePath: String,
        modified: Instant?,
    ) {
        val local = resolveLocal(remotePath)
        Files.createDirectories(local)
        if (modified != null) {
            Files.setLastModifiedTime(local, FileTime.from(modified))
        }
    }

    // UD-222: no-op on file size. Bump mtime only. See createPlaceholder for the rationale —
    // metadata bumps used to setLength(size), which on NTFS fully allocates NUL bytes.
    open fun updatePlaceholderMetadata(
        remotePath: String,
        size: Long,
        modified: Instant?,
    ) {
        val local = resolveLocal(remotePath)
        if (!Files.exists(local)) return
        if (modified != null) {
            Files.setLastModifiedTime(local, FileTime.from(modified))
        }
    }

    // UD-209a: produce a sparse file via FileChannel.truncate(0) + write-1-byte-at-N-1
    // instead of RandomAccessFile.setLength(0) + setLength(N). On JDK 21 jbrsdk on Linux,
    // the latter pattern emits ftruncate(0) + write(zeros, N) — a real page-allocating write —
    // not the ftruncate(N) hole-punch that JDK 25 emits. Strace evidence captured 2026-05-01.
    // The new pattern allocates only the trailing page (blocks=8 for any size that rounds up
    // to a single 4 KiB page), matching the isSparse(blocks * 512 < expectedSize) contract.
    open fun dehydrate(
        remotePath: String,
        remoteSize: Long,
        remoteModified: Instant?,
    ) {
        val local = resolveLocal(remotePath)
        FileChannel.open(local, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING).use { ch ->
            if (remoteSize > 0L) {
                ch.position(remoteSize - 1L)
                ch.write(ByteBuffer.wrap(byteArrayOf(0)))
            }
        }
        if (remoteModified != null) {
            Files.setLastModifiedTime(local, FileTime.from(remoteModified))
        }
    }

    fun restoreMtime(
        remotePath: String,
        modified: Instant?,
    ) {
        if (modified == null) return
        val local = resolveLocal(remotePath)
        if (Files.exists(local)) {
            Files.setLastModifiedTime(local, FileTime.from(modified))
        }
    }

    open fun deleteLocal(remotePath: String) {
        val local = resolveLocal(remotePath)
        // A junction or link below (or at) [local] goes as the entry itself, never with what it leads to.
        if (Files.isDirectory(local, LinkOption.NOFOLLOW_LINKS)) {
            LinkedEntries.deleteTree(local) { entry -> withLocalIoRetryBlocking { Files.deleteIfExists(entry) } }
        } else {
            withLocalIoRetryBlocking { Files.deleteIfExists(local) }
        }
        cleanEmptyParents(local.parent)
    }

    fun isLocallyModified(
        remotePath: String,
        lastSyncedMtime: Long?,
    ): Boolean {
        val local = resolveLocal(remotePath)
        if (!Files.exists(local)) return false
        if (lastSyncedMtime == null) return true
        return Files.getLastModifiedTime(local).toMillis() != lastSyncedMtime
    }

    fun localMtime(remotePath: String): Long? {
        val local = resolveLocal(remotePath)
        return if (Files.exists(local)) Files.getLastModifiedTime(local).toMillis() else null
    }

    fun localSize(remotePath: String): Long? {
        val local = resolveLocal(remotePath)
        return if (Files.exists(local)) Files.size(local) else null
    }

    open fun isSparse(
        path: Path,
        expectedSize: Long,
    ): Boolean {
        if (!Files.isRegularFile(path) || expectedSize == 0L) return false
        return SparseProbe.isStub(path, expectedSize)
    }

    protected fun cleanEmptyParents(dir: Path) {
        // #264: [dir] arrives absolute and normalized (safeResolveLocal); stop at any path that is
        // not at-or-inside the normalized root, so a non-normalized [syncRoot] (a hand-edited
        // config value) can never let the walk climb past the sync root and remove it.
        val root = syncRoot.toAbsolutePath().normalize()
        var current = dir
        while (current != root && current.startsWith(root) && Files.isDirectory(current)) {
            val isEmpty = Files.list(current).use { it.findFirst().isEmpty }
            if (isEmpty) {
                withLocalIoRetryBlocking { Files.deleteIfExists(current) }
                current = current.parent
            } else {
                break
            }
        }
    }
}
