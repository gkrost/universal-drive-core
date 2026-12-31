package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.NameRefusedException
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.PathNormalizer
import org.slf4j.Logger

/**
 * Creates a `sync_path` scope root that only the local side has. Which roots qualify is
 * `RemoteGather.creatableScopeRoots`; a root that synced before and is gone from the cloud is never created.
 *
 * Runs after a successful enumeration, topmost missing folder first, each level looked up in its parent's listing: a
 * folder of that exact name is adopted; a case-variant or a file stops it ([Outcome.NameTaken]); a name the drive
 * refuses is recorded as a blocked folder ([Outcome.Refused]). These are settled for the daemon run. Other failures
 * retry after the next enumeration ([Outcome.Failed]), up to [MAX_CONSECUTIVE_FAILURES] in a row (quota, read-only or
 * permission refusals look like outages here).
 */
internal class ScopeRootCreator(
    private val ops: Ops,
    private val log: Logger,
) {
    /** Implemented by [MountEngine]. */
    interface Ops {
        /** Scope roots the gather would let the provider find missing. */
        fun creatableRoots(): Set<String>

        /** A row with a remote id. */
        fun hasRemoteRow(path: String): Boolean

        /** Refused by name before; retried at the next start. */
        fun isNameBlocked(path: String): Boolean

        /** Live children of the remote folder. */
        suspend fun listChildren(path: String): List<CloudItem>

        /** Creates and writes the row. */
        suspend fun createFolder(path: String): CloudItem

        /** See [MountEngine.existingFolderAt]. */
        suspend fun adoptExisting(path: String): ExistingFolder

        /** A folder the drive refuses by name. */
        fun recordRefused(
            path: String,
            reason: String,
            sibling: String?,
        )

        /** Tells clients [parent] has a new child. */
        fun folderChanged(parent: String)
    }

    /** What became of a scope root. */
    sealed interface Outcome {
        /** Folders created, topmost first (empty: all were there). */
        data class Created(val folders: List<String>) : Outcome

        /** Taken by a folder spelled otherwise or a file. */
        data class NameTaken(val at: String, val remoteName: String) : Outcome

        /** Refused by name. */
        data class Refused(val at: String, val reason: String) : Outcome

        /** Tried again after the next enumeration. */
        data class Failed(val message: String) : Outcome
    }

    private val outcomes = java.util.concurrent.ConcurrentHashMap<String, Outcome>()

    // Consecutive failures per root.
    private val failures = java.util.concurrent.ConcurrentHashMap<String, Int>()

    /** Every root this run looked at. */
    fun outcomes(): Map<String, Outcome> = outcomes.toMap()

    /** Creates the missing roots; returns those looked at in this call. */
    suspend fun createMissing(): Map<String, Outcome> {
        val asked = LinkedHashMap<String, Outcome>()
        val roots =
            ops.creatableRoots()
                .filter { root -> isOpen(root) && !ops.isNameBlocked(root) }
                .sortedBy { it.count { c -> c == '/' } }
        for (root in roots) {
            val outcome = create(root)
            outcomes[root] = outcome
            asked[root] = outcome
            if (outcome is Outcome.Failed) {
                val count = failures.merge(root, 1, Int::plus) ?: 1
                if (count >= MAX_CONSECUTIVE_FAILURES) {
                    log.warn("#22: the scope root {} failed {} enumerations in a row; not tried again until the next start", LogPath.of(root), count)
                    log.debug("#22: the scope root {} failed {} enumerations in a row; not tried again until the next start", root, count)
                }
            } else {
                failures.remove(root)
            }
        }
        return asked
    }

    // Unsettled and with failures left.
    private fun isOpen(root: String): Boolean {
        val outcome = outcomes[root]
        return outcome == null || (outcome is Outcome.Failed && (failures[root] ?: 0) < MAX_CONSECUTIVE_FAILURES)
    }

    @Suppress("TooGenericExceptionCaught") // any failure but the settled ones is left for the next enumeration
    private suspend fun create(root: String): Outcome {
        val created = ArrayList<String>()
        return try {
            for (level in levelsOf(root)) {
                if (ops.hasRemoteRow(level)) continue
                when (val step = createLevel(level, parentWasCreated = created.lastOrNull() == parentOf(level))) {
                    null -> created += level
                    is LevelResult.Present -> Unit
                    is LevelResult.Stop -> return step.outcome
                }
            }
            if (created.isNotEmpty()) {
                LogPath.info(log, "#22: the scope root {} was missing in the cloud and was created (folders: {})", LogPath.hashed(root), LogPath.hashedList(created))
            }
            Outcome.Created(created)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            val message = e.message ?: e.javaClass.simpleName
            log.warn("#22: the scope root {} could not be created; tried again after the next enumeration: {}", LogPath.of(root), e.javaClass.simpleName)
            log.debug("#22: the scope root {} could not be created; tried again after the next enumeration: {}", root, message)
            Outcome.Failed(message)
        }
    }

    private sealed interface LevelResult {
        data object Present : LevelResult

        data class Stop(val outcome: Outcome) : LevelResult
    }

    // Null when created.
    @Suppress("TooGenericExceptionCaught") // a failed create is probed for a racing creator, then rethrown
    private suspend fun createLevel(
        level: String,
        parentWasCreated: Boolean,
    ): LevelResult? {
        val name = PathNormalizer.nfc(level.substringAfterLast('/'))
        // A parent just created has no children. The exact spelling wins over a case twin (a case-sensitive provider can
        // hold both).
        val sameName =
            if (parentWasCreated) {
                null
            } else {
                val live = ops.listChildren(parentOf(level)).filter { !it.deleted }
                live.firstOrNull { PathNormalizer.nfc(it.name) == name }
                    ?: live.firstOrNull { PathNormalizer.nfc(it.name).equals(name, ignoreCase = true) }
            }
        if (sameName != null) {
            if (!sameName.isFolder || PathNormalizer.nfc(sameName.name) != name) return nameTaken(level, sameName.name)
            return adopt(level)
        }
        return try {
            ops.createFolder(level)
            ops.folderChanged(parentOf(level))
            null
        } catch (e: NameRefusedException) {
            ops.recordRefused(level, e.reason, e.sibling)
            log.warn("#22: the drive refuses the scope root folder {} by its name ({}); nothing is created", LogPath.of(level), e.reason)
            log.debug("#22: the drive refuses the scope root folder {} by its name ({}); nothing is created", level, e.reason)
            LevelResult.Stop(Outcome.Refused(level, e.reason))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            // Another creator may have been first (409): take the folder that is there.
            if (ops.adoptExisting(level) is ExistingFolder.Adopted) LevelResult.Present else throw e
        }
    }

    private suspend fun adopt(level: String): LevelResult =
        when (ops.adoptExisting(level)) {
            is ExistingFolder.Adopted -> LevelResult.Present
            ExistingFolder.HeldByFile -> nameTaken(level, level.substringAfterLast('/'))
            ExistingFolder.Unknown -> error("the folder $level is listed but cannot be read")
        }

    private fun nameTaken(
        level: String,
        remoteName: String,
    ): LevelResult {
        log.warn("#22: the scope root folder {} is not created: its parent in the cloud holds '{}' under that name", LogPath.of(level), LogPath.of(remoteName))
        log.debug("#22: the scope root folder {} is not created: its parent in the cloud holds '{}' under that name", level, remoteName)
        return LevelResult.Stop(Outcome.NameTaken(level, remoteName))
    }

    private fun parentOf(path: String): String = path.substringBeforeLast('/').ifEmpty { "/" }

    // "/a/b" -> ["/a", "/a/b"]
    private fun levelsOf(root: String): List<String> {
        val segments = root.split('/').filter { it.isNotEmpty() }
        return segments.indices.map { "/" + segments.take(it + 1).joinToString("/") }
    }

    private companion object {
        /** After this many in a row the root is left until the next start. */
        const val MAX_CONSECUTIVE_FAILURES = 3
    }
}
