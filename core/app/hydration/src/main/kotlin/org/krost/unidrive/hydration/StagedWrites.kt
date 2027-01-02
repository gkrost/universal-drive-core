package org.krost.unidrive.hydration

import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.ensureDirectory
import org.krost.unidrive.sync.WriteAttempt
import org.krost.unidrive.sync.WriteAttemptReason
import org.krost.unidrive.sync.WriteAttemptState
import org.krost.unidrive.sync.forgetPublishedWriteAttempts
import org.krost.unidrive.sync.insertWriteAttempt
import org.krost.unidrive.sync.acceptWriteAttempt
import org.krost.unidrive.sync.landWriteAttempt
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.repathWriteAttempts
import org.krost.unidrive.sync.writeAttemptAtStage

/** The writes `open_write_begin` stages; the protocol is ipc-write-protocol.md 3.3. */
internal class StagedWrites(private val impl: HydrationImpl) {
    private val db get() = impl.stateDb
    private val mount get() = impl.mount
    private val log get() = impl.log
    private val staging = Staging(impl)
    private val recovery = StagedWriteRecovery(impl, staging)

    sealed class Handover {
        class Staged(val attempt: WriteAttempt) : Handover()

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

    fun begin(
        path: String,
        entry: SyncEntry,
    ): Path {
        ensureDirectory(staging.root())
        val stage = staging.stageFile(staging.newId())
        Files.createFile(stage)
        val at = staging.now()
        db.insertWriteAttempt(WriteAttempt(stage.fileName.toString(), path, entry.remoteId, entry.writeToken.orEmpty().takeIf { entry.remoteId != null }, staging.spelling(stage), WriteAttemptState.OPEN, at, at))
        return stage
    }

    fun handover(
        path: String,
        row: SyncEntry?,
        cachePath: Path,
        returned: Boolean = false,
    ): Handover {
        if (!staging.insideStaging(cachePath)) return Handover.Direct
        val attempt = db.writeAttemptAtStage(staging.spelling(cachePath))
        if (attempt == null) {
            LogPath.warn(log, "open_write of '{}' names a staged file that no begin made: refused, nothing is uploaded", LogPath.hashed(path))
            return Handover.Refused(HydrationError.InvalidPath)
        }
        // A file deleted in the cloud while open comes back with no remote id; one renamed follows its row's new id.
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
                val stamp = stampOf(live)
                Handover.Live(live, sameBytes = stamp == attempt.fileKey, sameFile = stamp.keyPart() == attempt.fileKey.keyPart())
            }
            !sameFile -> {
                staging.detach(attempt, WriteAttemptReason.TARGET_GONE)
                Handover.Refused(HydrationError.UnknownPath)
            }
            else -> Handover.Staged(attempt.copy(path = path, remoteId = row?.remoteId.takeIf { follows } ?: attempt.remoteId, fileKey = null))
        }
    }

    // The caller holds the path's swap lock.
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
                staging.detach(attempt, WriteAttemptReason.CONFLICT)
                Landing.Refused(HydrationError.Conflict)
            } else {
                val target = mount.resolveCachePath(attempt.path)
                install(stage, target)
                val published = db.landWriteAttempt(accepted)
                if (published != null) {
                    staging.markInstalled(published, target)
                    mount.notePublication(attempt.path)
                    Landing.Done(target)
                } else {
                    install(target, stage)
                    staging.detach(accepted, WriteAttemptReason.TARGET_GONE)
                    Landing.Refused(HydrationError.UnknownPath)
                }
            }
        } catch (e: IOException) {
            LogPath.warn(log, "the staged write of {} could not be installed: {}", LogPath.hashed(attempt.path), LogPath.atDebug(e.message))
            Landing.Failed
        }
    }

    fun detachRefused(
        path: String,
        entry: SyncEntry,
        base: String?,
    ) {
        val cache = runCatching { mount.resolveCachePath(path) }.getOrNull() ?: return
        if (entry.editBase == null && !mount.editedBehindTheRow(entry, cache)) return
        if (!Files.isRegularFile(cache)) return
        val id = staging.newId()
        val aside = staging.stageFile(id)
        try {
            ensureDirectory(staging.root())
            install(cache, aside)
        } catch (e: IOException) {
            log.debug("the refused write of {} stays in the cache: {}", LogPath.of(path), e.message)
            return
        }
        val at = staging.now()
        db.insertWriteAttempt(WriteAttempt(id, path, entry.remoteId, base, staging.spelling(aside), WriteAttemptState.DETACHED, at, at, reason = WriteAttemptReason.CONFLICT))
        db.getEntry(path)?.takeIf { it.editBase != null }?.let { db.upsertEntry(it.copy(editBase = null), keepMarks = true) }
        impl.forgetCacheFile(path)
        LogPath.warn(log, "a write of {} refused as a conflict was moved out of the cache; uploads.attempts lists it", LogPath.hashed(path))
    }

    fun isStaged(cachePath: Path): Boolean = staging.isStaged(cachePath)

    fun forgetPublished(path: String) {
        db.forgetPublishedWriteAttempts(path)
    }

    fun repath(
        from: String,
        to: String,
    ) {
        db.repathWriteAttempts(from, to)
    }

    fun atStart() = recovery.atStart()

    fun report(): WriteAttemptReport = recovery.report()

    suspend fun drop(
        id: String,
        rev: Int?,
    ): DropAttemptResult = recovery.drop(id, rev)

    fun stagedBytes(): Long = recovery.stagedBytes()

    private companion object {
        const val RENAMED = org.krost.unidrive.sync.WRITE_ATTEMPT_RENAMED
    }
}
