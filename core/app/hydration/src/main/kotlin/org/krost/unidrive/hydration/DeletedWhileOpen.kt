package org.krost.unidrive.hydration

import kotlinx.coroutines.launch
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.engine.OpenCopy
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.ensureDirectory
import org.krost.unidrive.sync.HashVerifier
import org.krost.unidrive.sync.model.EntryStatus
import org.krost.unidrive.sync.model.SyncEntry
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.Properties
import java.util.UUID

/**
 * #1767: the files that went from the cloud while a handle here was open on them. The row follows the delete at once; the copy is
 * moved out of the way of whatever takes the name next, with a note beside it that outlives the daemon, and the handles follow it.
 * An edit handed over through such a handle, or found in the copy once nothing has it open, comes back as a new file under the old
 * name, or as a conflict copy when that is taken ([ConflictCopies]). A copy that still holds the bytes it was served with is deleted.
 */
internal class DeletedWhileOpen(private val impl: HydrationImpl) {
    private val db = impl.stateDb
    private val guards = impl.mount.wiring.enumeration.reapGuards
    private val kept = HashMap<String, GoneFile>() // by the path of the copy now

    init {
        guards.openPaths = impl.handles::openPaths
        guards.setOpenCopyAside = ::setAside
    }

    @Synchronized
    private fun setAside(row: SyncEntry): OpenCopy {
        if (row.path !in impl.handles.openPaths() || impl.isUploading(row.path) || !isGone(row)) return OpenCopy.NOT_OPEN
        val copy = fileOf(row.path)
        if (!Files.isRegularFile(copy)) return OpenCopy.NOT_OPEN
        val aside = "$FOLDER/${UUID.randomUUID()}"
        val gone = GoneFile.of(row, plain = guards.cacheIsPlainCopy(row))
        return try {
            ensureDirectory(noteOf(aside).parent)
            gone.write(noteOf(aside))
            guards.aroundCopyMove(row.path, aside) {
                Files.move(copy, fileOf(aside))
                if (!runCatching { letGo(row) }.getOrDefault(false)) {
                    Files.move(fileOf(aside), copy)
                    throw IOException("its row changed meanwhile")
                }
                true
            }
            gone.changedAt = changeTimeOf(fileOf(aside))
            kept[aside] = gone
            OpenCopy.SET_ASIDE
        } catch (e: IOException) {
            runCatching { Files.deleteIfExists(noteOf(aside)) }
            stays(row.path, e)
            OpenCopy.HELD
        }
    }

    // A row that moved is a rename, unless it moved into the trash, where nothing can be written.
    private fun isGone(row: SyncEntry): Boolean {
        val id = row.remoteId ?: return false
        val now = db.getEntryByRemoteId(id)?.path ?: row.path
        return !impl.mount.isReadOnlyPath(row.path) && (now == row.path || impl.mount.isReadOnlyPath(now))
    }

    private fun letGo(row: SyncEntry): Boolean =
        db.batch {
            val own = row.remoteId?.let(db::getEntryByRemoteId)
            if (own?.path == row.path) {
                if (own.editBase != row.editBase) return@batch false
                db.upsertEntry(own.copy(status = EntryStatus.DELETED, editBase = null, lastSynced = Instant.now()))
            } else {
                own?.let { db.upsertEntry(it.copy(isHydrated = false, editBase = null), keepMarks = true) }
                // The item that took the name was merged into this row: it has the row's baseline, but not its bytes.
                db.getEntry(row.path)?.takeIf { it.localMtime == row.localMtime && it.localSize == row.localSize }?.let { db.markUnhydrated(it.path) }
            }
            true
        }

    /** Runs the [commit] of an `open_write` on the file the handle has open, wherever a rename or a delete elsewhere has put its copy. */
    suspend fun writing(
        connection: String,
        handle: String,
        path: String,
        cachePath: Path,
        baseEtag: String?,
        commit: suspend (at: String, copy: Path, baseEtag: String?) -> OpenResult,
    ): OpenResult {
        val unknown = OpenResult.Failed(HydrationError.UnknownPath)
        while (true) {
            var at = impl.handles.resolve(connection, handle, path) ?: return unknown
            if (synchronized(this) { at in kept }) at = broughtBack(at) ?: impl.handles.resolve(connection, handle, path) ?: return unknown
            val neverInCloud = db.getEntry(at)?.remoteId == null
            val result = commit(at, if (at == path) cachePath else fileOf(at), baseEtag.takeUnless { neverInCloud })
            // The delete may have come after the look above: the handle then leads somewhere else now.
            if (result != unknown || impl.handles.resolve(connection, handle, path).let { it == null || it == at }) return result
        }
    }

    /** A handle on [path] has closed. */
    fun closed(path: String) {
        if (synchronized(this) { path in kept }) impl.recoveryUploadScope.launch { settle(path) }
    }

    private suspend fun settle(aside: String) {
        val gone = synchronized(this) { kept[aside] } ?: return
        if (impl.handles.isOpen(aside)) return
        try {
            if (gone.isStillIn(fileOf(aside), algorithm())) return discard(aside)
        } catch (e: IOException) {
            return stays(gone.path, e)
        }
        val path = broughtBack(aside) ?: return
        val handle = "deleted-open-${UUID.randomUUID()}"
        impl.openForWrite(CONNECTION, handle, path, fileOf(path))
        impl.closeHandle(CONNECTION, handle)
    }

    /** At the start: what an earlier daemon left. An edit becomes a waiting upload, which the replay then sends. */
    @Synchronized
    fun recover() {
        val folder = fileOf(FOLDER)
        if (!Files.isDirectory(folder)) return
        val left = Files.list(folder).use { all -> all.map { "$FOLDER/${it.fileName}" }.filter { it.endsWith(NOTE) }.toList() }
        for (aside in left.map { it.removeSuffix(NOTE) }) {
            if (aside in kept) continue
            try {
                val gone = GoneFile.read(noteOf(aside))
                if (!Files.exists(fileOf(aside)) || gone.isStillIn(fileOf(aside), algorithm())) {
                    discard(aside)
                } else {
                    kept[aside] = gone
                    bringBack(aside)
                }
            } catch (e: IOException) {
                stays(aside, e)
            }
        }
    }

    private suspend fun broughtBack(aside: String): String? {
        val gone = synchronized(this) { kept[aside] } ?: return null
        val path = impl.createLocks.withLock(gone.path) { bringBack(aside) } ?: return null
        impl.stampingEvents.emit(HydrationEvent.ViewInvalidated(paths = listOf(path)))
        return path
    }

    // The row comes before the move: stopped in between, the next start still finds the copy and its note.
    @Synchronized
    private fun bringBack(aside: String): String? {
        val gone = kept[aside] ?: return null
        val path = gone.path.takeIf { db.getEntry(it) == null && !Files.exists(fileOf(it)) } ?: impl.conflictCopies.freePathFor(gone.path)
        db.upsertEntry(neverUploaded(path))
        try {
            guards.aroundCopyMove(aside, path) {
                ensureDirectory(fileOf(path).parent)
                Files.move(fileOf(aside), fileOf(path))
                true
            }
        } catch (e: IOException) {
            db.deleteEntry(path)
            stays(gone.path, e)
            return null
        }
        discard(aside)
        log.warn("{} was deleted in the cloud while it was open here and changed; the edit is kept as the new file {}", LogPath.of(gone.path), LogPath.of(path))
        log.debug("{} was deleted in the cloud while it was open here and changed; the edit is kept as the new file {}", gone.path, path)
        return path
    }

    @Synchronized
    private fun discard(aside: String) {
        kept.remove(aside)
        runCatching {
            if (Files.deleteIfExists(fileOf(aside))) guards.onCacheCopyDropped(aside)
            Files.deleteIfExists(noteOf(aside))
        }.onFailure { log.debug("the set-aside copy {} was not removed: {}", aside, it.message) }
    }

    private fun stays(
        path: String,
        e: IOException,
    ) {
        log.warn("{} is gone from the cloud while open here; its copy stays where it is: {}", LogPath.of(path), e.javaClass.simpleName)
        log.debug("{} is gone from the cloud while open here; its copy stays where it is: {}", path, e.message)
    }

    private val log get() = impl.log

    private fun algorithm(): HashAlgorithm? = impl.mount.wiring.provider.hashAlgorithm()

    private fun fileOf(path: String): Path = impl.mount.resolveCachePath(path)

    private fun noteOf(aside: String): Path = fileOf(aside + NOTE)

    private companion object {
        const val FOLDER = "/.ud-deleted-open"
        const val NOTE = ".note"
        const val CONNECTION = "engine-deleted-open"
    }
}

private fun neverUploaded(path: String): SyncEntry {
    val now = Instant.now()
    return SyncEntry(
        path = path,
        remoteId = null,
        remoteHash = null,
        remoteSize = 0L,
        remoteModified = null,
        localMtime = now.toEpochMilli(),
        localSize = 0L,
        isFolder = false,
        isPinned = false,
        isHydrated = true,
        lastSynced = now,
    )
}

/** The file at [path] as its row last knew it: what a copy must still be to follow the delete. */
private class GoneFile(
    val path: String,
    private val size: Long,
    private val edited: Boolean,
    private val sha256: String?,
    private val cloudHash: String?,
    private val mtime: Long?,
) {
    var changedAt: Any? = null

    /** The size and a recorded hash decide. Where no hash can, the times do: the file system's own change time too, while this daemon runs. */
    fun isStillIn(
        copy: Path,
        algorithm: HashAlgorithm?,
    ): Boolean {
        if (edited || Files.size(copy) != size) return false
        val same = sha256?.equals(HashVerifier.computeSha256Hex(copy), ignoreCase = true) ?: HashVerifier.compare(copy, cloudHash, algorithm)
        return same ?: (Files.getLastModifiedTime(copy).toMillis() == mtime && (changedAt == null || changeTimeOf(copy) == changedAt))
    }

    fun write(note: Path) {
        val fields = Properties()
        fields["path"] = path
        fields["size"] = "$size"
        fields["edited"] = "$edited"
        sha256?.let { fields["sha256"] = it }
        cloudHash?.let { fields["cloudHash"] = it }
        mtime?.let { fields["mtime"] = "$it" }
        Files.newBufferedWriter(note).use { fields.store(it, null) }
    }

    companion object {
        fun of(
            row: SyncEntry,
            plain: Boolean,
        ) = GoneFile(
            path = row.path,
            size = row.localSize ?: row.remoteSize,
            edited = row.editBase != null,
            sha256 = row.localHash,
            cloudHash = row.remoteHash.takeIf { row.isHydrated && row.localSize == row.remoteSize },
            mtime = row.localMtime.takeIf { plain },
        )

        fun read(note: Path): GoneFile {
            val fields = Properties().apply { Files.newBufferedReader(note).use(::load) }
            fun field(name: String): String = fields.getProperty(name) ?: throw IOException("the note has no $name")
            return GoneFile(
                path = field("path"),
                size = field("size").toLongOrNull() ?: throw IOException("the note has no size"),
                edited = field("edited").toBoolean(),
                sha256 = fields.getProperty("sha256"),
                cloudHash = fields.getProperty("cloudHash"),
                mtime = fields.getProperty("mtime")?.toLongOrNull(),
            )
        }
    }
}

private fun changeTimeOf(file: Path): Any? = runCatching { Files.getAttribute(file, "unix:ctime") }.getOrNull()
