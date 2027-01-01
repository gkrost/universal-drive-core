package org.krost.unidrive.hydration

import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.util.UUID
import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.ensureDirectory
import org.krost.unidrive.sync.WriteAttempt
import org.krost.unidrive.sync.WriteAttemptReason
import org.krost.unidrive.sync.WriteAttemptState
import org.krost.unidrive.sync.deleteWriteAttempt
import org.krost.unidrive.sync.forgetPublishedWriteAttempts
import org.krost.unidrive.sync.insertWriteAttempt
import org.krost.unidrive.sync.acceptWriteAttempt
import org.krost.unidrive.sync.landWriteAttempt
import org.krost.unidrive.sync.legacyEditedPaths
import org.krost.unidrive.sync.legacyEditsMoved
import org.krost.unidrive.sync.markLegacyEditsMoved
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.publishedWriteAttempts
import org.krost.unidrive.sync.repathWriteAttempts
import org.krost.unidrive.sync.saveWriteAttempt
import org.krost.unidrive.sync.writeAttempt
import org.krost.unidrive.sync.writeAttemptAtStage
import org.krost.unidrive.sync.writeAttempts

/**
 * The writes `open_write_begin` stages for an existing file (ipc-write-protocol.md 3.3): nothing but an accepted
 * `open_write` puts bytes at the cache path, so a begin that was never handed over is never uploaded, read or lost.
 */
internal class StagedWrites(private val impl: HydrationImpl) {
    private val db get() = impl.stateDb
    private val mount get() = impl.mount
    private val log get() = impl.log

    /** What an `open_write` hands over: [Staged] is published by the caller, [Live] writes on a published copy. */
    sealed class Handover {
        class Staged(val attempt: WriteAttempt) : Handover()

        /** [sameBytes]: nothing was written since the publication; [sameFile]: the copy is still the published file. */
        class Live(
            val path: Path,
            val sameBytes: Boolean,
            val sameFile: Boolean,
        ) : Handover()

        object Direct : Handover()

        class Refused(val error: HydrationError) : Handover()
    }

    sealed class Landing {
        class Done(val path: Path) : Landing()

        class Refused(val error: HydrationError) : Landing()

        object Failed : Landing()
    }

    private fun root(): Path = mount.writeStagingRoot()

    private fun stageFile(id: String): Path = root().resolve(id)

    private fun newId(): String = "wa-" + UUID.randomUUID()

    private fun now() = System.currentTimeMillis()

    private fun insideStaging(cachePath: Path): Boolean = runCatching { CachePaths.isInside(root(), cachePath) }.getOrDefault(false)

    fun isStaged(cachePath: Path): Boolean = insideStaging(cachePath)

    private fun spelling(cachePath: Path): String = cachePath.toAbsolutePath().normalize().toString()

    /** An empty staged file for [entry]; the readable copy and the row stay as they are. */
    fun begin(
        path: String,
        entry: SyncEntry,
    ): Path {
        ensureDirectory(root())
        val stage = stageFile(newId())
        Files.createFile(stage)
        val at = now()
        db.insertWriteAttempt(WriteAttempt(stage.fileName.toString(), path, entry.remoteId, entry.writeToken.orEmpty().takeIf { entry.remoteId != null }, spelling(stage), WriteAttemptState.OPEN, at, at))
        return stage
    }

    /** What [cachePath] is for the write of [row]: a staged file of that row, a published one, or a cache path. */
    fun handover(
        path: String,
        row: SyncEntry?,
        cachePath: Path,
        returned: Boolean = false,
    ): Handover {
        if (!insideStaging(cachePath)) return Handover.Direct
        val attempt = db.writeAttemptAtStage(spelling(cachePath))
        if (attempt == null) {
            LogPath.warn(log, "open_write of '{}' names a staged file that no begin made: refused, nothing is uploaded", LogPath.hashed(path))
            return Handover.Refused(HydrationError.InvalidPath)
        }
        // A file deleted in the cloud while its write was open comes back as a new one, so the row has no remote id then;
        // one renamed under its write follows its row, whatever id a move gave it.
        val follows = attempt.state == WriteAttemptState.OPEN && attempt.fileKey == RENAMED
        val sameFile =
            follows || row != null && !row.isFolder &&
                (row.remoteId == attempt.remoteId && (attempt.remoteId != null || row.path == attempt.path) || returned && row.remoteId == null)
        return when {
            attempt.state == WriteAttemptState.DETACHED ->
                Handover.Refused(if (attempt.reason == WriteAttemptReason.CONFLICT) HydrationError.Conflict else HydrationError.UnknownPath)
            attempt.state == WriteAttemptState.ACCEPTED -> Handover.Refused(HydrationError.Busy)
            attempt.state == WriteAttemptState.PUBLISHED -> {
                val live = mount.resolveCachePath(path)
                // The staged file became the copy at its publication: a hand-over of its path again finds the client's bytes there.
                val stamp = stampOf(live)
                Handover.Live(live, sameBytes = stamp == attempt.fileKey, sameFile = stamp.keyPart() == attempt.fileKey.keyPart())
            }
            !sameFile -> {
                detach(attempt, WriteAttemptReason.TARGET_GONE)
                Handover.Refused(HydrationError.UnknownPath)
            }
            else -> Handover.Staged(attempt.copy(path = path, remoteId = row?.remoteId.takeIf { follows } ?: attempt.remoteId, fileKey = null))
        }
    }

    /**
     * Installs a handed-over [attempt] at its row's cache path: its bytes are made durable, its acceptance is recorded
     * with the row's check, the file is moved in atomically, and the row takes the base. The caller holds the path's
     * swap lock.
     */
    fun publish(
        attempt: WriteAttempt,
        base: String?,
        mtimeMillis: Long?,
    ): Landing {
        val stage = Path.of(attempt.stage)
        return try {
            mtimeMillis?.let { carryClientSetTime(attempt.path, stage, it, log) }
            FileChannel.open(stage, StandardOpenOption.READ, StandardOpenOption.WRITE).use { it.force(true) }
            forceFolder(stage.parent)
            val accepted = db.acceptWriteAttempt(attempt.copy(fileKey = fileKeyOf(stage)?.toString()), base)
            if (accepted == null) {
                detach(attempt, WriteAttemptReason.CONFLICT)
                Landing.Refused(HydrationError.Conflict)
            } else {
                val target = mount.resolveCachePath(attempt.path)
                install(stage, target)
                val published = db.landWriteAttempt(accepted)
                if (published != null) {
                    markInstalled(published, target)
                    mount.notePublication(attempt.path)
                    Landing.Done(target)
                } else {
                    install(target, stage)
                    detach(accepted, WriteAttemptReason.TARGET_GONE)
                    Landing.Refused(HydrationError.UnknownPath)
                }
            }
        } catch (e: IOException) {
            LogPath.warn(log, "the staged write of {} could not be installed: {}", LogPath.hashed(attempt.path), LogPath.atDebug(e.message))
            Landing.Failed
        }
    }

    // A refused in-place write: its bytes leave the live cache, kept beside the staged ones, and the row owes nothing.
    fun detachRefused(
        path: String,
        entry: SyncEntry,
        base: String?,
    ) {
        val cache = runCatching { mount.resolveCachePath(path) }.getOrNull() ?: return
        if (entry.editBase == null && !mount.editedBehindTheRow(entry, cache)) return
        if (!Files.isRegularFile(cache)) return
        val id = newId()
        val aside = stageFile(id)
        try {
            ensureDirectory(root())
            install(cache, aside)
        } catch (e: IOException) {
            log.debug("the refused write of {} stays in the cache: {}", LogPath.of(path), e.message)
            return
        }
        val at = now()
        db.insertWriteAttempt(WriteAttempt(id, path, entry.remoteId, base, spelling(aside), WriteAttemptState.DETACHED, at, at, reason = WriteAttemptReason.CONFLICT))
        db.getEntry(path)?.takeIf { it.editBase != null }?.let { db.upsertEntry(it.copy(editBase = null), keepMarks = true) }
        impl.forgetCacheFile(path)
        LogPath.warn(log, "a write of {} refused as a conflict was moved out of the cache; uploads.attempts lists it", LogPath.hashed(path))
    }

    /** At a start, before anything reads or replays: the notes of an earlier version, accepted publications, leftovers. */
    fun atStart() {
        moveLegacyEdits()
        for (attempt in db.writeAttempts(WriteAttemptState.ACCEPTED)) resolveAccepted(attempt)
        val stale = now() - PUBLISHED_KEEP_MS
        for (attempt in db.writeAttempts(WriteAttemptState.PUBLISHED)) {
            if (attempt.changedMs < stale) db.deleteWriteAttempt(attempt.id)
        }
        sweepOrphans()
    }

    // The daemon may have stopped between an acceptance and the row write: finish it, or keep the bytes aside.
    private fun resolveAccepted(attempt: WriteAttempt) {
        val stage = Path.of(attempt.stage)
        val target = runCatching { mount.resolveCachePath(attempt.path) }.getOrNull() ?: return detach(attempt, WriteAttemptReason.TARGET_GONE)
        val row = db.getEntry(attempt.path)
        val sameFile = row != null && !row.isFolder && row.remoteId == attempt.remoteId
        when {
            Files.isRegularFile(stage) ->
                if (!sameFile) {
                    detach(attempt, WriteAttemptReason.TARGET_GONE)
                } else {
                    try {
                        install(stage, target)
                        val published = db.landWriteAttempt(attempt)
                        if (published != null) markInstalled(published, target) else putBack(target, stage, attempt)
                    } catch (e: IOException) {
                        log.debug("the accepted write of {} stays staged: {}", LogPath.of(attempt.path), e.message)
                    }
                }
            Files.isRegularFile(target) && fileKeyOf(target)?.toString() == attempt.fileKey ->
                if (!sameFile) {
                    moveAside(target, attempt, WriteAttemptReason.TARGET_GONE)
                } else {
                    val published = db.landWriteAttempt(attempt)
                    if (published != null) markInstalled(published, target) else moveAside(target, attempt, WriteAttemptReason.UNCERTAIN)
                }
            else -> detach(attempt, WriteAttemptReason.UNCERTAIN)
        }
    }

    private fun putBack(
        target: Path,
        stage: Path,
        attempt: WriteAttempt,
    ) {
        runCatching { install(target, stage) }
        detach(attempt, WriteAttemptReason.TARGET_GONE)
    }

    // Notes written before staged writes existed cannot say whether their copy is a whole save or an abandoned begin.
    private fun moveLegacyEdits() {
        if (db.legacyEditsMoved()) return
        var moved = 0
        for (path in db.legacyEditedPaths()) {
            val row = db.getEntry(path) ?: continue
            val cache = runCatching { mount.resolveCachePath(path) }.getOrNull()
            if (cache != null && Files.isRegularFile(cache)) {
                val id = "legacy-" + UUID.randomUUID()
                try {
                    ensureDirectory(root())
                    val aside = stageFile(id)
                    install(cache, aside)
                    val at = now()
                    db.insertWriteAttempt(WriteAttempt(id, path, row.remoteId, row.editBase, spelling(aside), WriteAttemptState.DETACHED, at, at, reason = WriteAttemptReason.LEGACY))
                    moved++
                } catch (e: IOException) {
                    log.debug("the copy of {} noted by an earlier version stays where it is: {}", LogPath.of(path), e.message)
                    continue
                }
            }
            db.upsertEntry(row.copy(editBase = null), keepMarks = true)
        }
        db.markLegacyEditsMoved()
        if (moved > 0) {
            log.warn(
                "{} file(s) whose unsynced edit was noted before this version were moved out of the cache; nothing uploads them, and uploads.attempts lists them for recovery",
                moved,
            )
        }
    }

    private fun sweepOrphans() {
        val known = WriteAttemptState.entries.flatMap { db.writeAttempts(it) }.map { it.stage }.toSet()
        val folder = root()
        if (!Files.isDirectory(folder)) return
        Files.list(folder).use { all ->
            for (file in all) {
                if (spelling(file) !in known) runCatching { Files.deleteIfExists(file) }
            }
        }
    }

    /** The published attempts of [path] go once no handle holds it. */
    fun forgetPublished(path: String) {
        db.forgetPublishedWriteAttempts(path)
    }

    /** A rename carries the begun writes of [from] to [to], as it carries the row. */
    fun repath(
        from: String,
        to: String,
    ) {
        db.repathWriteAttempts(from, to)
    }

    /** What `uploads.attempts` lists: the accepted writes, and those kept for recovery with nobody writing them. */
    fun report(): WriteAttemptReport {
        val accepted = db.publishedWriteAttempts()
        val kept = db.writeAttempts(WriteAttemptState.DETACHED) + db.writeAttempts(WriteAttemptState.OPEN).filterNot { impl.handles.isOpen(it.path) }
        return WriteAttemptReport(
            accepted = accepted.take(LIST_CAP).map { it.item() },
            acceptedMore = (accepted.size - LIST_CAP).coerceAtLeast(0),
            recoverable = kept.take(LIST_CAP).map { it.item(withFile = true) },
            recoverableMore = (kept.size - LIST_CAP).coerceAtLeast(0),
        )
    }

    /** `uploads.attempts.drop`: the kept bytes go, and a published copy only while it is still that edit. */
    suspend fun drop(
        id: String,
        rev: Int?,
    ): DropAttemptResult {
        val attempt = db.writeAttempt(id) ?: return DropAttemptResult.Unknown
        if (rev != null && rev != attempt.rev) return DropAttemptResult.Stale
        val inFlight =
            attempt.state == WriteAttemptState.ACCEPTED ||
                attempt.state == WriteAttemptState.PUBLISHED && impl.hasUploadSlot(attempt.path) ||
                attempt.state == WriteAttemptState.OPEN && impl.handles.isOpen(attempt.path)
        if (inFlight) return DropAttemptResult.Busy
        if (attempt.state == WriteAttemptState.PUBLISHED) {
            mount.withCacheSwapLock(attempt.path) {
                val live = runCatching { mount.resolveCachePath(attempt.path) }.getOrNull()
                if (live != null && stampOf(live) == attempt.fileKey) {
                    runCatching { Files.deleteIfExists(live) }
                    db.getEntry(attempt.path)?.takeIf { it.editBase != null }?.let { db.upsertEntry(it.copy(editBase = null), keepMarks = true) }
                    impl.forgetCacheFile(attempt.path)
                }
            }
        } else {
            runCatching { Files.deleteIfExists(Path.of(attempt.stage)) }
        }
        return if (db.deleteWriteAttempt(id, ifRev = rev)) DropAttemptResult.Dropped else DropAttemptResult.Stale
    }

    private fun WriteAttempt.item(withFile: Boolean = false) =
        WriteAttemptReport.Attempt(
            id = id,
            rev = rev,
            path = path,
            state = state.name.lowercase(),
            reason = reason ?: if (state == WriteAttemptState.OPEN) UNSUBMITTED else null,
            base = base,
            startedAtMs = createdMs,
            bytes = runCatching { Files.size(Path.of(stage)) }.getOrDefault(0L),
            file = stage.takeIf { withFile },
        )

    fun stagedBytes(): Long {
        val folder = root()
        if (!Files.isDirectory(folder)) return 0L
        Files.list(folder).use { all -> return all.filter { Files.isRegularFile(it) }.mapToLong { runCatching { Files.size(it) }.getOrDefault(0L) }.sum() }
    }

    private fun markInstalled(
        attempt: WriteAttempt,
        target: Path,
    ) {
        db.saveWriteAttempt(attempt.copy(fileKey = stampOf(target), changedMs = now()))
    }

    private fun moveAside(
        file: Path,
        attempt: WriteAttempt,
        reason: String,
    ) {
        val aside = stageFile(attempt.id)
        try {
            ensureDirectory(root())
            install(file, aside)
            db.saveWriteAttempt(attempt.copy(stage = spelling(aside), state = WriteAttemptState.DETACHED, reason = reason, rev = attempt.rev + 1, changedMs = now()))
        } catch (e: IOException) {
            log.debug("the copy of {} could not be moved aside: {}", LogPath.of(attempt.path), e.message)
        }
    }

    private fun detach(
        attempt: WriteAttempt,
        reason: String,
    ) {
        db.saveWriteAttempt(attempt.copy(state = WriteAttemptState.DETACHED, reason = reason, rev = attempt.rev + 1, changedMs = now()))
        LogPath.warn(log, "the staged write of {} was not committed ({}) and is kept for recovery", LogPath.hashed(attempt.path), reason)
    }

    // The installed file as published: identity, size and time, so a repeated hand-over of the same bytes is recognised.
    private fun stampOf(file: Path): String? =
        runCatching {
            val attrs = Files.readAttributes(file, java.nio.file.attribute.BasicFileAttributes::class.java)
            "${fileKeyOf(file)}|${attrs.size()}|${attrs.lastModifiedTime().toMillis()}"
        }.getOrNull()

    private fun String?.keyPart(): String? = this?.substringBefore('|')

    private fun install(
        from: Path,
        to: Path,
    ) {
        ensureDirectory(to.parent)
        try {
            Files.move(from, to, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
        } catch (_: AtomicMoveNotSupportedException) {
            Files.move(from, to, StandardCopyOption.REPLACE_EXISTING)
        }
        forceFolder(to.parent)
    }

    private fun forceFolder(folder: Path) {
        try {
            FileChannel.open(folder, StandardOpenOption.READ).use { it.force(true) }
        } catch (_: IOException) {
            // Windows refuses a folder; the file's own flush stands.
        }
    }

    private companion object {
        // A published attempt outlives a daemon stop by this long: a client may still hand over its path again.
        const val PUBLISHED_KEEP_MS = 24 * 60 * 60 * 1000L

        const val LIST_CAP = 50

        const val UNSUBMITTED = "unsubmitted"

        const val RENAMED = org.krost.unidrive.sync.WRITE_ATTEMPT_RENAMED
    }
}
