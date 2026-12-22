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

// A staging file older than this has no writer: it is the orphan of an engine killed mid-upload. Safe because every
// write of a live copy refreshes the staging file's mtime and nothing else sets it (the source's mtime goes onto the
// placed file only after the placement).
private const val STALE_STAGING_MAX_AGE_MS = 60L * 60 * 1000

/**
 * A no-auth, local-filesystem [CloudProvider] for offline development and testing: one local directory ([root], the
 * profile's `root_path`) is the "cloud". Remote paths are POSIX-style with a leading slash; `/` is the root. A
 * resolved path that escapes [root] is rejected.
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
            // "Authenticated" means the root is usable, not merely present: fail here with the token, not as an `io` error later.
            val token = RootAccess.validate(rootNorm)
            if (token != null) {
                throw ProviderException("localfs $token: $rootNorm is not usable as a sync root")
            }
            // Before any upload of this process stages a file of its own.
            sweepStaleStagingUnderRoot()
        }
        rootSeenMarker?.let { rememberRoot(it) }
        isAuthenticated = true
        log.debug("localfs authenticated, root={}", rootNorm)
    }

    // authenticate is a check of the root alone: there are no stored credentials to reload.
    override suspend fun reloadCredentials() {
        authenticate()
    }

    // A root below an unmounted mount point (unplugged drive, share not connected) is gone. Re-created empty it would
    // read as a complete, empty drive and the next sync would delete every mirrored file. Only a never-seen root is
    // created, and writes call this first because createDirectories of a parent would make the root again.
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
                // Without the marker the next start creates a missing root.
                log.warn("localfs: cannot record that the root was seen ({}): {}", LogPath.of(marker), e.javaClass.simpleName)
                log.debug("localfs: cannot record that the root was seen ({}): {}", marker, e.message)
            }
        }
    }

    private fun toLocal(remotePath: String): Path {
        // Only separators, never whitespace: a name may legally start or end with spaces ("/dir/report ").
        val rel = remotePath.trim('/')
        val resolved = if (rel.isEmpty()) rootNorm else rootNorm.resolve(rel).normalize()
        require(resolved == rootNorm || resolved.startsWith(rootNorm)) {
            "path escapes localfs root: $remotePath"
        }
        // A symlink under the root can point outside it and java.nio follows it, so the lexical check alone is not
        // enough: the deepest existing ancestor's real path must stay within the real root.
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

    // Test seams: told of every real-path resolution, of each listed child before its attributes are read (it can
    // vanish under a live sync), and of each walked folder before it reads its own afresh.
    internal var realPathObserver: ((Path) -> Unit)? = null
    internal var beforeChildAttributes: ((Path) -> Unit)? = null
    internal var beforeFolderAttributes: ((Path) -> Unit)? = null

    private fun realPathOf(path: Path): Path {
        realPathObserver?.invoke(path)
        return path.toRealPath()
    }

    // The symlink-safe filter for enumeration, mirroring toLocal's guard; false if the path cannot be resolved.
    private fun withinRoot(
        local: Path,
        realRoot: Path,
    ): Boolean =
        runCatching {
            val real = realPathOf(local.toAbsolutePath().normalize())
            real == realRoot || real.startsWith(realRoot)
        }.getOrDefault(false)

    // The walk's item for [path], or null when it is not to be listed. A plain file or directory lies in a directory
    // already proved to be within the root: no real-path check; only a link or reparse point (a Windows junction
    // reads as "other") pays one. A directory reads its attributes afresh because on Windows the walk takes them from
    // the parent's listing, where NTFS updates a directory's mtime late.
    private fun walkedItem(
        path: Path,
        attrs: BasicFileAttributes,
        realRoot: Path,
    ): CloudItem? {
        val norm = path.toAbsolutePath().normalize()
        val plain = !attrs.isSymbolicLink && !attrs.isOther
        // The provider's own in-progress upload is not the user's file: never listed, so no row and no tombstone follow.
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

    override suspend fun listChildren(path: String): List<CloudItem> =
        withContext(Dispatchers.IO) {
            val dir = toLocal(path)
            if (!Files.isDirectory(dir)) return@withContext emptyList<CloudItem>()
            // The real root is resolved once per listing, not once per entry.
            val realRoot = realPathOf(rootNorm)
            Files.newDirectoryStream(dir).use { stream ->
                // A child deleted between the directory read and its attributes is skipped (a routine race under a live
                // sync); every other error propagates, because callers take the list for complete.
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

    // Name first: a staging-shaped name that is a regular file itself, a link never.
    private fun isStagingFile(p: Path): Boolean =
        isUploadStagingName(p.fileName.toString()) &&
            Files.readAttributes(p, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS).isRegularFile

    // A name the walks hide is never handed to a user file: the upload would be acknowledged, then read as a delete.
    private fun refuseStagingName(
        dest: Path,
        what: String,
    ) {
        if (isUploadStagingName(dest.fileName.toString())) {
            throw ProviderException("localfs: cannot $what '${dest.fileName}': the name is reserved for the provider's own upload staging")
        }
    }

    // Removes a staging file no upload in flight owns: a true staging name (a bare `x.unidrive-tmp` is a user file),
    // a regular file (a link is never followed), untouched for STALE_STAGING_MAX_AGE_MS. Best effort: a file that
    // cannot be removed (its writer came back, a scanner holds it, another sweep got it first) waits for the next sweep.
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

    // The start-up sweep: one walk of the whole root, using the walk's own attributes (no call per entry); an
    // unreadable part of the tree is skipped, as the delta walk skips it.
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

    // The upload's sweep: one pass over the destination's folder for stale staging siblings of any name (the `.ud-`
    // form belongs to a long-named destination). Only a staging-shaped name is stat'ed, so a folder without leftovers
    // pays one directory read, and the uploads pay it, never the listings.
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

    // The attribute read races a placement or another sweep; a gone file is gone either way.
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
     * A localfs item has no content hash, so the proof is the byte comparison itself (sizes, then bytes). It tells the
     * file a killed upload already put at the target (same bytes: done) from somebody else's (other bytes: conflict).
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

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        // A filesystem copy has no optimistic-concurrency token; a replace (existingRemoteId set) ignores it.
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem =
        withContext(Dispatchers.IO) {
            val dest = toLocal(remotePath)
            refuseStagingName(dest, "upload to")
            refuseVanishedRoot()
            dest.parent?.let { Files.createDirectories(it) }
            sweepStaleStagingBeside(dest)
            // A create (no id, no token) never replaces: a file that appeared since the plan is somebody's data.
            val create = existingRemoteId == null && ifMatchETag == null
            withLocalIoRetry { copyDurably(localPath, dest, create) }
            val size = Files.size(dest)
            onProgress?.invoke(size, size)
            toItem(dest)
        }

    // A source without a real file (X-tra's re-derived ciphertext) is streamed into the same staging sibling, stamped
    // with the source's own mtime, and placed the same way.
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

    // Copies through a staging sibling moved over [to] only when complete: a copy that fails (source held open,
    // unreadable, disk full) leaves an existing [to] as it was, where Files.copy(REPLACE_EXISTING) deletes it first.
    private fun copyDurably(
        from: Path,
        to: Path,
        create: Boolean = false,
    ) =
        writeDurably(to, create, Files.getLastModifiedTime(from)) { staging ->
            // A stream copy, not Files.copy(Path, Path) and no COPY_ATTRIBUTES: on Windows CopyFileEx stamps the source's
            // (possibly years old) last-write time onto the staging file whatever the options, and a concurrent sweep
            // then deletes it as stale.
            Files.newInputStream(from).use { Files.copy(it, staging, StandardCopyOption.REPLACE_EXISTING) }
        }

    // fill writes the staging file; finalMtime is the mtime the placed file carries. The copy is made writable before
    // the flush: a read-only copy can be neither flushed nor replaced by the next copy.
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
            // After the placement, so the staging file only ever carries write-refreshed mtimes and the sweep cannot
            // mistake a live one for an orphan.
            Files.setLastModifiedTime(to, finalMtime)
        } catch (e: Exception) {
            val held = runCatching { Files.size(staging) > 0L }.getOrDefault(false)
            try {
                Files.deleteIfExists(staging)
            } finally {
                if (held) StagingDrops.dropped(to) // a streamed read may hold bytes of this attempt
            }
            throw e
        }
    }

    // Puts [staging] at [to] only if nothing is there. A hard link fails atomically when the name is taken (a plain
    // rename replaces silently on POSIX); without hard links the fallback is a move without REPLACE_EXISTING. That
    // move must not carry ATOMIC_MOVE, which replaces an existing destination and cannot be combined with refusing it.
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
                    // No hard links here, or the name was taken meanwhile: the move decides.
                    moveNoReplace(staging, to)
                    true
                }
        if (!linked) throw nameTaken(to)
    }

    // internal for the no-replace regression test.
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

    // localfs has no trash; delete already deletes for good.
    override suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> = CapabilityResult.Success(delete(remotePath, null))

    private fun deleteRecursivelyNoFollow(path: Path) {
        // Never follows links, so a symlink inside a deleted directory cannot redirect the delete outside the root;
        // a junction reads as a directory too, and is deleted as the entry itself.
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

    // localfs has no change feed: every delta is a full walk. A directory that cannot be read (an NTFS per-SID
    // `$RECYCLE.BIN` folder, `System Volume Information`) is skipped and the page comes back `complete = false`, so
    // the engine infers no deletions for a part of the tree it never saw. The Windows system folders are skipped by
    // policy without flipping the page incomplete. The cursor is a wall-clock stamp and is ignored.
    override val deltaIsFullListing: Boolean get() = true

    // A directory holds one entry per name.
    override val allowsDuplicateNames: Boolean get() = false

    // A file copy carries no write token, so neither a replace nor a delete checks the one it is handed.
    override val conditionalWrite: ConditionalWrite get() = ConditionalWrite.NONE

    // Asked once of the file system holding the root (or its nearest existing ancestor); the host's usual behaviour
    // when it cannot tell.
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
            // A gone root is not an empty drive: an empty, complete listing would read as "everything was deleted".
            if (!Files.exists(rootNorm)) skips.unreadable(rootNorm, java.nio.file.NoSuchFileException(rootNorm.toString()))
            if (Files.exists(rootNorm)) {
                // Resolved once per walk, not once per entry: on Windows each toRealPath opens a handle.
                val realRoot = realPathOf(rootNorm)
                // walkFileTree, not Files.walk: a stream aborts the whole listing on the first unreadable directory.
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
                            // A symlink escaping the root is a policy skip; an unreadable directory is an incomplete one.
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

    private val systemFolderNames = setOf("\$RECYCLE.BIN", "System Volume Information")

    private val skipNamesKept = 20

    // Skips of one walk. A policy skip (system folder, symlink escape) is deliberate; an unreadable entry means part
    // of the tree is unknown, so the page must not read as complete. Paths are recorded once and capped, so a hostile
    // tree cannot grow the list; only the unreadable ones are named on the page.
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
                // The local path is the cloud path: count at WARN, name at DEBUG.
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

// Shared by the factory and LocalFsProvider.authenticate.
internal fun vanishedRootMessage(root: Path): String =
    "localfs root_not_creatable: $root does not exist; it is not re-created for a profile that has " +
        "used it before (mount or restore it, or create the folder by hand)"
