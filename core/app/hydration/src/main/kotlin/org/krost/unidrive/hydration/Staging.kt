package org.krost.unidrive.hydration

import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.ensureDirectory
import org.krost.unidrive.sync.WriteAttempt
import org.krost.unidrive.sync.WriteAttemptState
import org.krost.unidrive.sync.saveWriteAttempt

// The staging folder of a mount, and what a begun write and the start's recovery share on it.
internal class Staging(private val impl: HydrationImpl) {
    private val db get() = impl.stateDb
    private val mount get() = impl.mount
    private val log get() = impl.log

    fun root(): Path = mount.writeStagingRoot()

    fun stageFile(id: String): Path = root().resolve(id)

    fun newId(): String = "wa-" + UUID.randomUUID()

    fun now() = System.currentTimeMillis()

    fun insideStaging(cachePath: Path): Boolean = runCatching { CachePaths.isInside(root(), cachePath) }.getOrDefault(false)

    fun isStaged(cachePath: Path): Boolean = insideStaging(cachePath)

    fun spelling(cachePath: Path): String = cachePath.toAbsolutePath().normalize().toString()

    fun detach(
        attempt: WriteAttempt,
        reason: String,
    ) {
        db.saveWriteAttempt(attempt.copy(state = WriteAttemptState.DETACHED, reason = reason, rev = attempt.rev + 1, changedMs = now()))
        LogPath.warn(log, "the staged write of {} was not committed ({}) and is kept for recovery", LogPath.hashed(attempt.path), reason)
    }

    fun markInstalled(
        attempt: WriteAttempt,
        target: Path,
    ) {
        db.saveWriteAttempt(attempt.copy(fileKey = stampOf(target), changedMs = now()))
    }
}
