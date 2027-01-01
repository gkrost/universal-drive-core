package org.krost.unidrive.hydration

import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.ensureDirectory
import org.krost.unidrive.sync.WriteAttempt
import org.krost.unidrive.sync.WriteAttemptReason
import org.krost.unidrive.sync.WriteAttemptState
import org.krost.unidrive.sync.deleteWriteAttempt
import org.krost.unidrive.sync.insertWriteAttempt
import org.krost.unidrive.sync.landWriteAttempt
import org.krost.unidrive.sync.legacyEditedPaths
import org.krost.unidrive.sync.legacyEditsMoved
import org.krost.unidrive.sync.markLegacyEditsMoved
import org.krost.unidrive.sync.publishedWriteAttempts
import org.krost.unidrive.sync.saveWriteAttempt
import org.krost.unidrive.sync.writeAttempt
import org.krost.unidrive.sync.writeAttempts

internal class StagedWriteRecovery(
    private val impl: HydrationImpl,
    private val staging: Staging,
) {
    private val db get() = impl.stateDb
    private val mount get() = impl.mount
    private val log get() = impl.log

    fun atStart() {
        moveLegacyEdits()
        for (attempt in db.writeAttempts(WriteAttemptState.ACCEPTED)) resolveAccepted(attempt)
        val stale = staging.now() - PUBLISHED_KEEP_MS
        for (attempt in db.writeAttempts(WriteAttemptState.PUBLISHED)) {
            if (attempt.changedMs < stale) db.deleteWriteAttempt(attempt.id)
        }
        sweepOrphans()
    }

    // The daemon may have stopped between an acceptance and the row write: finish it, or keep the bytes aside.
    private fun resolveAccepted(attempt: WriteAttempt) {
        val stage = Path.of(attempt.stage)
        val target = runCatching { mount.resolveCachePath(attempt.path) }.getOrNull() ?: return staging.detach(attempt, WriteAttemptReason.TARGET_GONE)
        val row = db.getEntry(attempt.path)
        val sameFile = row != null && !row.isFolder && row.remoteId == attempt.remoteId
        if (Files.isRegularFile(stage)) return landStaged(stage, target, attempt, sameFile)
        if (!Files.isRegularFile(target) || fileKeyOf(target)?.toString() != attempt.fileKey) return staging.detach(attempt, WriteAttemptReason.UNCERTAIN)
        if (!sameFile) return moveAside(target, attempt, WriteAttemptReason.TARGET_GONE)
        val published = db.landWriteAttempt(attempt)
        if (published != null) staging.markInstalled(published, target) else moveAside(target, attempt, WriteAttemptReason.UNCERTAIN)
    }

    private fun landStaged(
        stage: Path,
        target: Path,
        attempt: WriteAttempt,
        sameFile: Boolean,
    ) {
        if (!sameFile) return staging.detach(attempt, WriteAttemptReason.TARGET_GONE)
        try {
            install(stage, target)
            val published = db.landWriteAttempt(attempt)
            if (published != null) staging.markInstalled(published, target) else putBack(target, stage, attempt)
        } catch (e: IOException) {
            log.debug("the accepted write of {} stays staged: {}", LogPath.of(attempt.path), e.message)
        }
    }

    private fun putBack(
        target: Path,
        stage: Path,
        attempt: WriteAttempt,
    ) {
        runCatching { install(target, stage) }
        staging.detach(attempt, WriteAttemptReason.TARGET_GONE)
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
                    ensureDirectory(staging.root())
                    val aside = staging.stageFile(id)
                    install(cache, aside)
                    val at = staging.now()
                    db.insertWriteAttempt(WriteAttempt(id, path, row.remoteId, row.editBase, staging.spelling(aside), WriteAttemptState.DETACHED, at, at, reason = WriteAttemptReason.LEGACY))
                    moved++
                } catch (e: IOException) {
                    LogPath.warn(log, "the copy of {} noted by an earlier version could not be moved out of the cache ({}): it stays and is sent as before", LogPath.hashed(path), e.javaClass.simpleName)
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
        val folder = staging.root()
        if (!Files.isDirectory(folder)) return
        Files.list(folder).use { all ->
            for (file in all) {
                if (staging.spelling(file) !in known) runCatching { Files.deleteIfExists(file) }
            }
        }
    }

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
        val folder = staging.root()
        if (!Files.isDirectory(folder)) return 0L
        Files.list(folder).use { all -> return all.filter { Files.isRegularFile(it) }.mapToLong { runCatching { Files.size(it) }.getOrDefault(0L) }.sum() }
    }

    private fun moveAside(
        file: Path,
        attempt: WriteAttempt,
        reason: String,
    ) {
        val aside = staging.stageFile(attempt.id)
        try {
            ensureDirectory(staging.root())
            install(file, aside)
            db.saveWriteAttempt(attempt.copy(stage = staging.spelling(aside), state = WriteAttemptState.DETACHED, reason = reason, rev = attempt.rev + 1, changedMs = staging.now()))
        } catch (e: IOException) {
            log.debug("the copy of {} could not be moved aside: {}", LogPath.of(attempt.path), e.message)
        }
    }

    private companion object {
        const val PUBLISHED_KEEP_MS = 24 * 60 * 60 * 1000L

        const val LIST_CAP = 50

        const val UNSUBMITTED = "unsubmitted"
    }
}
