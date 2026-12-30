package org.krost.unidrive.cli

import org.krost.unidrive.sync.PlaceholderManager
import org.krost.unidrive.sync.StateDatabase
import picocli.CommandLine.Command
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.Callable

@Command(name = "free", description = ["Free disk space (dehydrate file)"], mixinStandardHelpOptions = true)
class FreeCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: Main

    @Parameters(index = "0", description = ["Remote path to dehydrate"])
    lateinit var path: String

    override fun call(): Int {
        parent.mountRouteOrMirror("free") { mountFree(it, path) }?.let { return it }
        val lock = parent.acquireProfileLock()
        try {
            val config = parent.loadSyncConfig()
            val dbPath = parent.providerConfigDir().resolve("state.db")
            val db = StateDatabase(dbPath)
            db.initialize()

            val normalizedPath = if (path.startsWith("/")) path else "/$path"
            val entry = db.getEntry(normalizedPath)

            if (refusesForOpenMove("free", db, normalizedPath)) {
                db.close()
                return 1
            }

            if (entry == null) {
                System.err.println("Not tracked: $normalizedPath")
                db.close()
                return 1
            }

            if (!entry.isHydrated) {
                println("Already dehydrated: $normalizedPath")
                db.close()
                return 0
            }

            // A row without a cloud id is a file that was never uploaded: the local bytes are the only copy, and
            // dehydrating truncates them (archive#1047).
            if (entry.isPendingUpload) {
                System.err.println("Not uploaded yet: $normalizedPath. Freeing it would delete the only copy; wait for the upload.")
                db.close()
                return 1
            }

            val placeholder = PlaceholderManager(config.syncRoot)
            val localPath = placeholder.resolveLocal(normalizedPath)

            // #1450: the copy was deleted or moved since the last sync. Nothing to free; the row stays as it is, so the
            // next sync still sees the deletion.
            if (!Files.exists(localPath, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                System.err.println("No local copy: $normalizedPath. It was deleted or moved since the last sync; nothing was freed.")
                db.close()
                return 1
            }

            // #1450: a link or a directory is no file to free; dehydrating would truncate the link's target.
            if (!Files.isRegularFile(localPath, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                System.err.println("free: $normalizedPath is not a regular file in the sync root (a link or a directory); nothing was freed.")
                db.close()
                return 1
            }

            // Check for local modifications
            val currentMtime = Files.getLastModifiedTime(localPath).toMillis()
            if (entry.localMtime != null && currentMtime != entry.localMtime) {
                System.err.println("File modified since last sync. Sync first, then free.")
                db.close()
                return 1
            }

            val freed = entry.localSize ?: 0
            placeholder.dehydrate(normalizedPath, entry.remoteSize, entry.remoteModified)
            val (stubTime, stubSize) = placeholder.localMtime(normalizedPath) to placeholder.localSize(normalizedPath)
            db.upsertEntry(entry.copy(isHydrated = false, localMtime = stubTime, localSize = stubSize, lastSynced = Instant.now()))
            println("Freed ${CliProgressReporter.formatSize(freed)} for $normalizedPath")

            db.close()
            return 0
        } finally {
            lock.unlock()
        }
    }
}
