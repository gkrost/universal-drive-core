package org.krost.unidrive.localfs

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CaseSensitivity
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ConditionalWrite
import org.krost.unidrive.ContentProof
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.http.StagingDrops
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.ScanContext
import org.slf4j.LoggerFactory
import java.io.FileNotFoundException
import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.file.FileAlreadyExistsException
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.SimpleFileVisitor
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.FileTime
import org.krost.unidrive.io.LinkedEntries
import org.krost.unidrive.io.engineKey
import org.krost.unidrive.io.moveFile
import org.krost.unidrive.io.stagingSiblingName
import org.krost.unidrive.io.withLocalIoRetry

/** The [ContentProof.method] of a localfs answer: both files were read and compared byte for byte. */
internal const val METHOD_BYTE_COMPARE = "byte_compare"

// A staging file whose mtime is older than this has no writer: it is the orphan of an engine killed
// mid-upload (#1560). Safe because an upload in flight touches its staging file's mtime continuously —
// every write of the copy refreshes it, and nothing else ever sets it: the source's possibly-years-old
// mtime goes onto the placed file after the placement, never onto the staging file. A live staging file
// reads fresh at every moment, however long the scheduler parks its writer between two calls; an hour
// of silence cannot be a live upload on the local storage localfs is for, it can only be a kill.
private const val STALE_STAGING_MAX_AGE_MS = 60L * 60 * 1000

/**
 * A no-auth, local-filesystem [CloudProvider]. Treats one local directory
 * ([root], the profile's `root_path`) as the "cloud": every remote path maps to
 * a file under [root].
 *
 * Purpose: offline development and testing. There is no network and no
 * credentials, and [authenticate] always succeeds — so a daemon configured with
 * a `localfs` profile passes `DaemonRuntime`'s auth-before-bind gate and binds
 * its IPC socket without any cloud round-trip. This is the missing piece that
 * `ProviderRegistry.defaultProvider()` and the `SyncConfig` docs already
 * reference ("localfs … never fails the auth step") but the greenfield rewrite
 * never carried over.
 *
 * Remote paths are POSIX-style with a leading slash (`/dir/file.txt`); `/` is the
 * root. All path mapping is anti-traversal: a resolved path that escapes [root]
 * is rejected.
 */
class LocalFsProvider(
    root: Path,
    // A file in the profile folder that says this profile has seen its root before; null: no such memory.
    private val rootSeenMarker: Path? = null,
) : CloudProvider {
    private val log = LoggerFactory.getLogger(LocalFsProvider::class.java)
    private val rootNorm: Path = root.toAbsolutePath().normalize()

    override val id: String = "localfs"
    override val displayName: String = "Local Filesystem"
    override var isAuthenticated: Boolean = false
    override val canAuthenticate: Boolean get() = true

    override fun capabilities(): Set<Capability> =
        setOf(Capability.Delta, Capability.QuotaExact, Capability.VerifyItem, Capability.PermanentDelete)

    override suspend fun authenticate() {
        withContext(Dispatchers.IO) {
            refuseVanishedRoot()
            Files.createDirectories(rootNorm)
            // archive#910: the account is a two-way mirror, so "authenticated" has to mean the root is
            // actually usable, not merely present — a profile pointed at an unreadable or
            // read-only directory must fail here with its token instead of surfacing later as
            // a mysterious `io` error on the first transfer.
            val token = RootAccess.validate(rootNorm)
            if (token != null) {
                throw ProviderException("localfs $token: $rootNorm is not usable as a sync root")
            }
            // #1560: the start is the moment the root is owed its sweep of staging files left by a killed
            // engine — before any upload of this process can stage one of its own.
            sweepStaleStagingUnderRoot()
        }
        rootSeenMarker?.let { rememberRoot(it) }
        isAuthenticated = true
        log.debug("localfs authenticated, root={}", rootNorm)
    }

    // [authenticate] is a check of the root directory alone: there are no stored credentials to pick up and
    // nothing interactive it could fall back to, so the reload decision is that same check.
    override suspend fun reloadCredentials() {
        authenticate()
    }

    // A root below a mount point that is not mounted (an unplugged drive, a share not yet connected) is gone.
    // Re-created empty, it would read as a complete, empty drive and the next sync would delete every mirrored
    // file. Only a root this profile has never seen is created, and that goes for a write below it as well:
    // createDirectories of an upload's or a folder's parent would make the root again.
    private fun refuseVanishedRoot() {
        if (rootSeenMarker != null && !Files.exists(rootNorm) && Files.exists(rootSeenMarker)) {
            throw ProviderException(vanishedRootMessage(rootNorm))
        }
    }

    private suspend fun rememberRoot(marker: Path) {
        withContext(Dispatchers.IO) {
            try {
                if (Files.notExists(marker)) {
                    Files.createDirectories(marker.parent)
                    Files.createFile(marker)
                }
            } catch (e: java.io.IOException) {
                // Without the marker the next start behaves as today: a missing root is created.
                log.warn("localfs: cannot record that the root was seen ({}): {}", LogPath.of(marker), e.javaClass.simpleName)
                log.debug("localfs: cannot record that the root was seen ({}): {}", marker, e.message)
            }
        }
    }

    // ── path mapping (anti-traversal) ───────────────────────────────────────

    private fun toLocal(remotePath: String): Path {
        // Strip only path separators, never whitespace: a remote filename may legally
        // start or end with spaces (e.g. "/dir/report "), and trimming them here would
        // silently redirect reads/writes to the wrong file.
        val rel = remotePath.trim('/')
        val resolved = if (rel.isEmpty()) rootNorm else rootNorm.resolve(rel).normalize()
        require(resolved == rootNorm || resolved.startsWith(rootNorm)) {
            "path escapes localfs root: $remotePath"
        }
        // Symlink-aware guard: a symlink *under* the root can still point outside it, and the
        // java.nio operations below follow symlinks — so the lexical check alone would let a
        // read/write/delete escape through a symlinked directory. Resolve the real path of the
        // deepest existing ancestor and require it to stay within the real root.
        if (Files.exists(rootNorm)) {
            val realRoot = realPathOf(rootNorm)
            var probe = resolved
            while (!Files.exists(probe) && probe.parent != null) probe = probe.parent
            val realProbe = realPathOf(probe)
            require(realProbe == realRoot || realProbe.startsWith(realRoot)) {
                "path escapes localfs root via symlink: $remotePath"
            }
        }
        return resolved
    }

    private fun toRemote(local: Path): String =
        engineKey(rootNorm.relativize(local.toAbsolutePath().normalize()))

    private fun toItem(local: Path): CloudItem {
        val norm = local.toAbsolutePath().normalize()
        return toItem(norm, Files.isDirectory(norm), Files.readAttributes(norm, BasicFileAttributes::class.java))
    }

    /** The item for [norm] (absolute, normalized) from attributes already read: the walk's own, no further syscall. */
    private fun toItem(
        norm: Path,
        isDir: Boolean,
        attrs: BasicFileAttributes,
    ): CloudItem {
        val remote = toRemote(norm)
        val parent = norm.parent
        val parentRemote = if (parent != null && parent.startsWith(rootNorm)) toRemote(parent) else null
        return CloudItem(
            id = remote,
            name = if (remote == "/") "" else norm.fileName.toString(),
            path = remote,
            size = if (isDir) 0L else attrs.size(),
            isFolder = isDir,
            modified = attrs.lastModifiedTime().toInstant(),
            created = attrs.creationTime().toInstant(),
            hash = null,
            mimeType = null,
            parentId = parentRemote,
        )
    }

    /**
     * True when an existing [local] entry's real path stays within the real root — the
     * symlink-safe filter for enumeration (listChildren / delta), mirroring [toLocal]'s
     * guard for direct operations. False if the path can't be resolved.
     */
    // Test seams: told of every real-path resolution (gkrost/unidrive-cli#877 item 7), of each listed child before its
    // attributes are read (it can vanish under a live sync), and of each walked folder before it reads its own afresh.
    internal var realPathObserver: ((Path) -> Unit)? = null
    internal var beforeChildAttributes: ((Path) -> Unit)? = null
    internal var beforeFolderAttributes: ((Path) -> Unit)? = null

    private fun realPathOf(path: Path): Path {
        realPathObserver?.invoke(path)
        return path.toRealPath()
    }

    private fun withinRoot(
        local: Path,
        realRoot: Path,
    ): Boolean =
        runCatching {
            val real = realPathOf(local.toAbsolutePath().normalize())
            real == realRoot || real.startsWith(realRoot)
        }.getOrDefault(false)

    /**
     * The walk's item for [path], or null when it is not to be listed. A plain file or directory reached by the walk
     * lies in a directory already proved to be within the root, so it is within the root too: no real-path check. A
     * plain file is built from the walk's [attrs] alone. A directory reads its attributes afresh: on Windows the walk
     * takes them from the parent's listing, where NTFS updates a directory's modification time late. That is one read
     * (gkrost/universal-drive-core#1172), and that read, not the walk, says folder or file. Only a link or a reparse
     * point (a Windows junction reads as "other") pays the real-path check, as before.
     */
    private fun walkedItem(
        path: Path,
        attrs: BasicFileAttributes,
        realRoot: Path,
    ): CloudItem? {
        val norm = path.toAbsolutePath().normalize()
        val plain = !attrs.isSymbolicLink && !attrs.isOther
        // The provider's own in-progress upload (#1171) is not the user's file: never listed, so no row and no tombstone follow.
        if (isUploadStagingName(norm.fileName.toString()) && plain && attrs.isRegularFile) return null
        return when {
            plain && attrs.isRegularFile -> toItem(norm, false, attrs)
            plain -> {
                beforeFolderAttributes?.invoke(norm)
                Files.readAttributes(norm, BasicFileAttributes::class.java).let { toItem(norm, it.isDirectory, it) }
            }
            !withinRoot(norm, realRoot) -> null
            else -> toItem(norm)
        }
    }

    // ── reads ──────────────────────────────────────────────────────────────

    override suspend fun listChildren(path: String): List<CloudItem> =
        withContext(Dispatchers.IO) {
            val dir = toLocal(path)
            if (!Files.isDirectory(dir)) return@withContext emptyList<CloudItem>()
            // The real root is resolved once per listing, not once per entry; only a link or a reparse point pays a real-path
            // check of its own (walkedItem), so the symlink-escape guard holds and the cost does not grow with the entry count.
            val realRoot = realPathOf(rootNorm)
            Files.newDirectoryStream(dir).use { stream ->
                // A null is the link check's deliberate exclusion. A child deleted between the directory read and its attributes is no
                // longer a child (a routine race under a live sync) and is skipped; every other error propagates, because callers take
                // the list for complete and a dropped child would be a silent undercount.
                stream.mapNotNull { entry ->
                    try {
                        beforeChildAttributes?.invoke(entry)
                        walkedItem(entry, Files.readAttributes(entry, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS), realRoot)
                    } catch (_: java.nio.file.NoSuchFileException) {
                        null
                    }
                }
            }
        }

    /** The walks' own test (#1171), name first: a staging-shaped name that is a regular file itself, a link never. */
    private fun isStagingFile(p: Path): Boolean =
        isUploadStagingName(p.fileName.toString()) &&
            Files.readAttributes(p, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS).isRegularFile

    // A name the walks hide (#1171) is never handed to a user file: the upload would be acknowledged, then read as a delete.
    private fun refuseStagingName(
        dest: Path,
        what: String,
    ) {
        if (isUploadStagingName(dest.fileName.toString())) {
            throw ProviderException("localfs: cannot $what '${dest.fileName}': the name is reserved for the provider's own upload staging")
        }
    }

    // ── stale staging sweep (#1560) ────────────────────────────────────────

    // Removes one staging file that no upload in flight owns: a true staging name (StagingName.kt — a
    // bare `x.unidrive-tmp` is a user file and stays), a regular file (a link is never followed, never
    // removed), untouched for STALE_STAGING_MAX_AGE_MS. Best effort: a file that cannot be removed (its
    // writer came back, a scanner holds it, another process swept it first) stays for the next sweep.
    private fun dropIfStaleStaging(
        file: Path,
        attrs: BasicFileAttributes,
    ) {
        if (!isUploadStagingName(file.fileName.toString()) || !attrs.isRegularFile) return
        if (System.currentTimeMillis() - attrs.lastModifiedTime().toMillis() <= STALE_STAGING_MAX_AGE_MS) return
        try {
            Files.deleteIfExists(file)
            log.debug("localfs: removed the stale staging file {} (untouched for over an hour)", file.fileName)
        } catch (e: IOException) {
            log.debug("localfs: cannot remove the stale staging file {}: {}", file.fileName, e.toString())
        }
    }

    // The next start's sweep: the whole root, one walk, every stale staging file gone. The walk's own
    // attributes describe each entry, so the sweep costs no system call per entry; a part of the tree
    // that cannot be read is skipped and left for the next start, like the delta walk skips it.
    private fun sweepStaleStagingUnderRoot() {
        try {
            Files.walkFileTree(
                rootNorm,
                object : SimpleFileVisitor<Path>() {
                    override fun visitFile(
                        file: Path,
                        attrs: BasicFileAttributes,
                    ): FileVisitResult {
                        dropIfStaleStaging(file, attrs)
                        return FileVisitResult.CONTINUE
                    }

                    override fun visitFileFailed(
                        file: Path,
                        e: IOException,
                    ): FileVisitResult = FileVisitResult.CONTINUE
                },
            )
        } catch (e: IOException) {
            log.debug("localfs: cannot sweep stale staging under {}: {}", rootNorm, e.toString())
        }
    }

    // The next upload's sweep: one pass over the destination's folder, stale staging siblings of any
    // name gone (the short form is a sibling of this destination, the `.ud-` form of a long-named one
    // into this folder). Only a staging-shaped name is asked for its attributes, so a folder without
    // leftovers pays one directory read for the whole pass — and the uploads pay it, never the
    // listings (#1172).
    private fun sweepStaleStagingBeside(dest: Path) {
        val dir = dest.parent ?: return
        try {
            Files.newDirectoryStream(dir).use { stream ->
                for (entry in stream) dropIfStaleStagingSibling(entry)
            }
        } catch (e: IOException) {
            log.debug("localfs: cannot sweep stale staging beside {}: {}", LogPath.of(dest), e.toString())
        }
    }

    // One entry of the upload sweep's pass: a staging-shaped name only (the shape check is a plain
    // string compare, the folder pays no stat for it); the attribute read races a placement or another
    // sweep, and a gone file is gone either way.
    private fun dropIfStaleStagingSibling(entry: Path) {
        if (!isUploadStagingName(entry.fileName.toString())) return
        val attrs =
            try {
                Files.readAttributes(entry, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
            } catch (_: java.nio.file.NoSuchFileException) {
                return
            }
        dropIfStaleStaging(entry, attrs)
    }

    override suspend fun getMetadata(path: String): CloudItem =
        withContext(Dispatchers.IO) {
            val p = toLocal(path)
            if (!Files.exists(p) || isStagingFile(p)) {
                throw FileNotFoundException("localfs: no such item: $path")
            }
            toItem(p)
        }

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long =
        withContext(Dispatchers.IO) {
            val src = toLocal(remotePath)
            destination.parent?.let { Files.createDirectories(it) }
            withLocalIoRetry { copyDurably(src, destination) }
            Files.size(destination)
        }

    /**
     * gkrost/unidrive-cli#580: a localfs item has no content hash ([CloudItem.hash] is null), but its bytes are one read away, so the
     * proof is the comparison itself: the sizes, then the bytes. It lets the engine tell the file a killed upload had already put
     * at the target (the same bytes: settled as done) from somebody else's file of the same name (other bytes: a conflict).
     * Null when there is nothing to compare: the item is gone, or not a regular file.
     */
    override suspend fun contentMatchesLocal(
        remoteId: String,
        remotePath: String,
        local: Path,
    ): ContentProof? =
        withContext(Dispatchers.IO) {
            val target = toLocal(remotePath)
            if (!Files.isRegularFile(target)) return@withContext null
            val same = Files.size(target) == Files.size(local) && Files.mismatch(target, local) == -1L
            ContentProof(same, METHOD_BYTE_COMPARE)
        }

    // ── writes ─────────────────────────────────────────────────────────────

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        // archive#291: a filesystem copy has no optimistic-concurrency token; a replace (existingRemoteId set) ignores it.
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem =
        withContext(Dispatchers.IO) {
            val dest = toLocal(remotePath)
            refuseStagingName(dest, "upload to")
            refuseVanishedRoot()
            dest.parent?.let { Files.createDirectories(it) }
            sweepStaleStagingBeside(dest)
            // A create (no id, no token) never replaces: a file that appeared at the name since the plan is somebody's data.
            val create = existingRemoteId == null && ifMatchETag == null
            withLocalIoRetry { copyDurably(localPath, dest, create) }
            val size = Files.size(dest)
            onProgress?.invoke(size, size)
            toItem(dest)
        }

    // GHSA-2gr6 item 2: a source with a real file is that file's upload; one without (X-tra's re-derived ciphertext) is
    // streamed into the same staging sibling, stamped with the source's own mtime, and placed the same way.
    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        source.localPath?.let { return upload(it, remotePath, existingRemoteId, ifMatchETag, onProgress) }
        return withContext(Dispatchers.IO) {
            val dest = toLocal(remotePath)
            refuseStagingName(dest, "upload to")
            refuseVanishedRoot()
            dest.parent?.let { Files.createDirectories(it) }
            sweepStaleStagingBeside(dest)
            val create = existingRemoteId == null && ifMatchETag == null
            withLocalIoRetry {
                writeDurably(dest, create, FileTime.fromMillis(source.modifiedMillis)) { staging ->
                    source.open(0).use { input -> Files.copy(input, staging, StandardCopyOption.REPLACE_EXISTING) }
                    source.ensureUnchanged()
                }
            }
            val size = Files.size(dest)
            onProgress?.invoke(size, size)
            toItem(dest)
        }
    }

    /**
     * Copies keeping the source mtime (stamped onto the placed file after the placement) and flushes the copy to
     * disk, through a staging sibling that is moved over [to] only when it is complete (archive#1057): a copy that
     * fails (the source is held open by another process, unreadable, the disk is full) leaves an existing [to] as
     * it was, where `Files.copy(REPLACE_EXISTING)` deletes it first. The copy is made writable before the flush:
     * a read-only copy can be neither flushed here nor replaced by the next copy.
     */
    private fun copyDurably(
        from: Path,
        to: Path,
        create: Boolean = false,
    ) =
        writeDurably(to, create, Files.getLastModifiedTime(from)) { staging ->
            // No COPY_ATTRIBUTES: it stamps the source's — possibly years old — mtime onto the staging file
            // at the end of the copy, and the stale-staging sweep judges by mtime age. The source's mtime
            // goes onto the placed file after the placement (writeDurably), never onto the staging file.
            // #1600: a stream copy, not Files.copy(Path, Path): on Windows that is CopyFileEx, which stamps the source's
            // last-write time onto the staging file whatever the options, and a concurrent sweep then deletes it.
            Files.newInputStream(from).use { Files.copy(it, staging, StandardCopyOption.REPLACE_EXISTING) }
        }

    // [copyDurably] for any writer of the staging sibling: fill writes the staging file, finalMtime is
    // the modified time the placed file carries, the rest is the same.
    @Suppress("TooGenericExceptionCaught") // whatever fails, the staging file goes and the failure is rethrown unchanged
    private fun writeDurably(
        to: Path,
        create: Boolean,
        finalMtime: FileTime,
        fill: (Path) -> Unit,
    ) {
        val staging = to.resolveSibling(stagingSiblingName(to.fileName.toString(), ".${java.util.UUID.randomUUID().toString().take(8)}${FrozenNames.STAGING_SUFFIX}"))
        try {
            fill(staging)
            staging.toFile().setWritable(true)
            FileChannel.open(staging, StandardOpenOption.WRITE).use { it.force(true) }
            if (create) placeWithoutReplacing(staging, to) else Files.move(staging, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
            // The source's mtime goes onto the placed file, after the placement: the staging file carries
            // only write-refreshed mtimes from its creation to its removal, so the sweep can never mistake
            // a live one for an orphan, however long the scheduler parks this thread between two calls.
            Files.setLastModifiedTime(to, finalMtime)
        } catch (e: Exception) {
            val held = runCatching { Files.size(staging) > 0L }.getOrDefault(false)
            try {
                Files.deleteIfExists(staging)
            } finally {
                if (held) StagingDrops.dropped(to) // #1407: a streamed read may hold bytes of this attempt
            }
            throw e
        }
    }

    /**
     * Puts the finished [staging] file at [to] only if nothing is there. A hard link fails atomically when the name is
     * taken, on every platform (a plain rename replaces silently on POSIX); where the file system has no hard links the
     * move without REPLACE_EXISTING is the fallback, which refuses a taken name. That move must not carry ATOMIC_MOVE:
     * an atomic move replaces an existing destination unless REPLACE_EXISTING is refused — which it cannot be together
     * with ATOMIC_MOVE — so it would silently overwrite the file that appeared since the plan.
     */
    private fun placeWithoutReplacing(
        staging: Path,
        to: Path,
    ) {
        val linked =
            !Files.exists(to, LinkOption.NOFOLLOW_LINKS) &&
                try {
                    Files.createLink(to, staging)
                    Files.deleteIfExists(staging)
                    true
                } catch (_: FileAlreadyExistsException) {
                    false
                } catch (_: UnsupportedOperationException) {
                    moveNoReplace(staging, to)
                    true
                } catch (_: IOException) {
                    // no hard links on this file system, or the name was taken meanwhile: the move decides
                    moveNoReplace(staging, to)
                    true
                }
        if (!linked) throw nameTaken(to)
    }

    // internal for the no-replace regression test: the move both fallback paths of [placeWithoutReplacing] end in.
    internal fun moveNoReplace(
        staging: Path,
        to: Path,
    ) {
        try {
            Files.move(staging, to)
        } catch (e: FileAlreadyExistsException) {
            throw nameTaken(to).also { it.addSuppressed(e) }
        }
    }

    private fun nameTaken(to: Path) =
        RemoteConflictException("localfs: '${to.fileName}' appeared at the target since the upload was planned; it is not overwritten")

    override suspend fun delete(remotePath: String, ifMatchETag: String?) {
        withContext(Dispatchers.IO) {
            val target = toLocal(remotePath)
            if (target == rootNorm) throw ProviderException("Refusing to delete the whole localfs root")
            deleteRecursivelyNoFollow(target)
        }
    }

    // archive#1178: localfs has no trash; delete already deletes for good.
    override suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> = CapabilityResult.Success(delete(remotePath, null))

    /**
     * Recursive delete that never follows symlinks: a symlinked entry is removed as the link
     * itself, not descended into. Prevents a symlink *inside* a deleted directory from
     * redirecting the delete outside root_path (kotlin's File.deleteRecursively / FileTreeWalk
     * would follow it).
     */
    private fun deleteRecursivelyNoFollow(path: Path) {
        // A junction reads as a directory without following links, too: LinkedEntries deletes it as the entry itself.
        LinkedEntries.deleteTree(path)
    }

    override suspend fun createFolder(path: String): CloudItem =
        withContext(Dispatchers.IO) {
            val dir = toLocal(path)
            refuseVanishedRoot()
            Files.createDirectories(dir)
            toItem(dir)
        }

    override suspend fun move(
        fromPath: String,
        toPath: String,
    ): CloudItem =
        withContext(Dispatchers.IO) {
            val from = toLocal(fromPath)
            val to = toLocal(toPath)
            // A folder of that name is listed, so only what the walks would hide is refused.
            if (!Files.isDirectory(from, LinkOption.NOFOLLOW_LINKS)) refuseStagingName(to, "move to")
            refuseVanishedRoot()
            to.parent?.let { Files.createDirectories(it) }
            // A move never overwrites (OneDrive and Dropbox answer 409): the item that is there is somebody's data. A rename
            // that only changes the case names that same item on a case-insensitive file system, where a plain move does
            // nothing; moveFile renames it through a name in between (archive#309).
            try {
                withLocalIoRetry { moveFile(from, to) }
            } catch (e: FileAlreadyExistsException) {
                throw ProviderException("localfs: cannot move '$fromPath' to '$toPath': the target exists already", e)
            }
            toItem(to)
        }

    // ── enumeration ──────────────────────────────────────────────────────────

    /**
     * Full-walk enumeration. localfs has no native change feed, so every call
     * returns the current inventory under [root]. The walk is tolerant (archive#910): a
     * directory that cannot be read (an NTFS `$RECYCLE.BIN` per-SID folder, a
     * `System Volume Information`) is skipped, logged (once per path), and the
     * page comes back `complete = false` — the engine must not infer deletions
     * for a part of the tree it never saw. The well-known Windows system folders
     * are skipped by policy even when readable, without flipping the page
     * incomplete: they are never meant to sync. The [cursor] is advisory (a
     * wall-clock stamp) and ignored on the next call. Folders are emitted
     * before/with their children via the natural pre-order walk.
     */
    override val deltaIsFullListing: Boolean get() = true

    // #268: a directory holds one entry per name.
    override val allowsDuplicateNames: Boolean get() = false

    // #268: a file copy carries no write token, so neither a replace nor a delete checks the one it is handed.
    override val conditionalWrite: ConditionalWrite get() = ConditionalWrite.NONE

    // The drive is a directory: it tells names apart as the file system holding the root does (asked once, at the root
    // or its nearest existing ancestor), the host's usual behaviour when the file system cannot tell.
    override val caseSensitivity: CaseSensitivity by lazy { CaseSensitivity.ofDirectory(rootNorm) ?: CaseSensitivity.host }

    /** The paths the last [delta] skipped, oldest first, capped at twenty. */
    var lastDeltaSkippedPaths: List<String> = emptyList()
        private set

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: ScanContext?,
    ): DeltaPage =
        withContext(Dispatchers.IO) {
            val items = mutableListOf<CloudItem>()
            val skips = DeltaSkips()
            // A root that is gone (an unmounted drive, a disconnected share) is not an empty drive: the
            // engine would read an empty, complete listing as "everything was deleted".
            if (!Files.exists(rootNorm)) skips.unreadable(rootNorm, java.nio.file.NoSuchFileException(rootNorm.toString()))
            if (Files.exists(rootNorm)) {
                // Resolved once per walk, not once per entry: on Windows each toRealPath opens a handle.
                val realRoot = realPathOf(rootNorm)
                // walkFileTree instead of Files.walk: a stream throws out of forEach on the
                // first unreadable directory and aborts the whole listing; the visitor skips
                // the entry (visitFileFailed) and lets the rest through.
                Files.walkFileTree(
                    rootNorm,
                    object : SimpleFileVisitor<Path>() {
                        override fun preVisitDirectory(
                            dir: Path,
                            attrs: BasicFileAttributes,
                        ): FileVisitResult {
                            val norm = dir.toAbsolutePath().normalize()
                            if (norm == rootNorm) return FileVisitResult.CONTINUE
                            val name = norm.fileName.toString()
                            if (systemFolderNames.any { it.equals(name, ignoreCase = true) }) {
                                skips.policySkip(norm)
                                return FileVisitResult.SKIP_SUBTREE
                            }
                            // A symlink whose real path escapes the root is a policy skip (see
                            // withinRoot); an unreadable directory is an incomplete one.
                            try {
                                val item = walkedItem(dir, attrs, realRoot) ?: return FileVisitResult.SKIP_SUBTREE
                                items.add(item)
                            } catch (e: IOException) {
                                skips.unreadable(norm, e)
                            }
                            return FileVisitResult.CONTINUE
                        }

                        override fun visitFile(
                            file: Path,
                            attrs: BasicFileAttributes,
                        ): FileVisitResult {
                            try {
                                val item = walkedItem(file, attrs, realRoot)
                                if (item != null) {
                                    items.add(item)
                                    if (items.size % 500 == 0) onPageProgress?.invoke(items.size)
                                }
                            } catch (e: IOException) {
                                skips.unreadable(file.toAbsolutePath().normalize(), e)
                            }
                            return FileVisitResult.CONTINUE
                        }

                        override fun visitFileFailed(
                            file: Path,
                            e: IOException,
                        ): FileVisitResult {
                            skips.unreadable(file.toAbsolutePath().normalize(), e)
                            return FileVisitResult.CONTINUE
                        }
                    },
                )
            }
            skips.summarize()
            lastDeltaSkippedPaths = skips.names
            onPageProgress?.invoke(items.size)
            DeltaPage(
                items = items,
                cursor = System.currentTimeMillis().toString(),
                hasMore = false,
                complete = !skips.hasUnreadable,
                skippedPaths = skips.unreadableNames,
            )
        }

    /** Windows folders that exist on every drive and are never meant to be synced. */
    private val systemFolderNames = setOf("\$RECYCLE.BIN", "System Volume Information")

    private val skipNamesKept = 20

    /**
     * Skips of one walk. A policy skip (system folder, symlink escape) is deliberate; an
     * unreadable entry means part of the tree is unknown and the page must not read as
     * complete. Paths are recorded once each, capped so a hostile tree cannot grow the
     * list without bound. The unreadable ones are kept apart: they are the only skips the
     * page names, and the status passes them on so the blocked folder can be told (archive#1234).
     */
    private inner class DeltaSkips {
        private val seen = linkedSetOf<String>()
        private val unreadableSeen = linkedSetOf<String>()
        var hasUnreadable = false
            private set

        val names: List<String> get() = seen.toList()

        val unreadableNames: List<String> get() = unreadableSeen.toList()

        fun policySkip(path: Path) {
            record(path)
            log.debug("localfs: skipping {} (system folder or outside the real root)", path)
        }

        fun unreadable(
            path: Path,
            e: IOException,
        ) {
            hasUnreadable = true
            if (record(path)) {
                log.warn("localfs: skipping unreadable path {} ({}); this enumeration is incomplete", LogPath.of(path), e.javaClass.simpleName)
                log.debug("localfs: skipping unreadable path {} ({}); this enumeration is incomplete", path, e.message)
            }
            if (unreadableSeen.size < skipNamesKept) unreadableSeen.add(path.toString())
        }

        fun summarize() {
            if (hasUnreadable) {
                // The skipped paths are local paths, and the local path is the cloud path: count at WARN, name at DEBUG.
                log.warn("localfs: enumeration skipped {} unreadable path(s); reporting the listing as incomplete", seen.size)
                log.debug(
                    "localfs: enumeration skipped {} unreadable path(s), first: {}; reporting the listing as incomplete",
                    seen.size,
                    seen.take(5),
                )
            }
        }

        private fun record(path: Path): Boolean =
            if (seen.size < skipNamesKept) seen.add(path.toString()) else false
    }

    override suspend fun verifyItemExists(remoteId: String): CapabilityResult<Boolean> =
        CapabilityResult.Success(withContext(Dispatchers.IO) { Files.exists(toLocal(remoteId)) })

    override suspend fun quota(): QuotaInfo =
        withContext(Dispatchers.IO) {
            var probe: Path = rootNorm
            while (!Files.exists(probe) && probe.parent != null) probe = probe.parent
            val store = Files.getFileStore(probe)
            val total = store.totalSpace
            val usable = store.usableSpace
            QuotaInfo(total = total, used = (total - usable).coerceAtLeast(0), remaining = usable)
        }
}

/** What a profile that has used its root is told when the root is gone; the factory and [LocalFsProvider.authenticate] refuse alike. */
internal fun vanishedRootMessage(root: Path): String =
    "localfs root_not_creatable: $root does not exist; it is not re-created for a profile that has " +
        "used it before (mount or restore it, or create the folder by hand)"
