package org.krost.unidrive.internxt

import kotlinx.coroutines.delay
import org.krost.unidrive.ProviderException
import org.krost.unidrive.internxt.InternxtProvider.Companion.isLive
import org.krost.unidrive.internxt.model.InternxtFolder
import org.krost.unidrive.io.LogPath

/**
 * Internxt keeps listing a trashed folder as live for a while (40 to 160 s measured). Folders trashed or deleted through
 * this provider are remembered for [ttlMs], at most [capacity], so a create's 409 recovery or a path walk does not
 * settle on one.
 */
internal class RecentlyTrashedFolders(
    private val ttlMs: Long = DEFAULT_TTL_MS,
    private val capacity: Int = DEFAULT_CAPACITY,
    private val clock: () -> Long = System::currentTimeMillis,
) {
    private val trashedAt = LinkedHashMap<String, Long>()

    /** How long a create held by such a folder waits before each repeat; the last repeat fails typed. */
    @Volatile var createRetryDelaysMs: List<Long> = DEFAULT_CREATE_RETRY_DELAYS_MS

    fun remember(uuid: String) =
        synchronized(trashedAt) {
            trashedAt.remove(uuid)
            trashedAt[uuid] = clock()
            while (trashedAt.size > capacity) trashedAt.remove(trashedAt.keys.first())
        }

        /** A folder restored from the trash is live again. */
    fun forget(uuid: String) {
        synchronized(trashedAt) { trashedAt.remove(uuid) }
    }

    fun contains(uuid: String): Boolean =
        synchronized(trashedAt) {
            val at = trashedAt[uuid] ?: return false
            if (clock() - at <= ttlMs) return true
            trashedAt.remove(uuid)
            false
        }

    companion object {
        const val DEFAULT_TTL_MS: Long = 5 * 60_000L
        const val DEFAULT_CAPACITY: Int = 1_000

                // About two minutes in all, the upper end of the measured lag.
        val DEFAULT_CREATE_RETRY_DELAYS_MS: List<Long> = listOf(5_000L, 10_000L, 20_000L, 40_000L, 45_000L)
    }
}

/**
 * A folder create refused (409) by a folder of the name that this provider trashed and Internxt still lists, past all
 * repeats. Retryable, never a parent-gone refusal: the same create goes once the trash has landed.
 */
class FolderNameHeldByTrashException(
    message: String,
    cause: Throwable? = null,
) : ProviderException(message, cause, httpStatus = 409)

/**
 * The create with its 409 recovery: the one live folder of the name is adopted, two are ambiguous. A folder this
 * provider trashed itself does not count: when it is the only one, the create waits and repeats, then fails with
 * [FolderNameHeldByTrashException]. A 409 with no live folder of the name is rethrown.
 */
@Suppress("ThrowsCount") // the refusals of the ladder are throws
internal suspend fun createFolderPastTrashLag(
    api: InternxtApiService,
    parentUuid: String,
    name: String,
    log: org.slf4j.Logger,
    ambiguous: (Int) -> Nothing,
): InternxtFolder {
    var attempt = 0
    while (true) {
        try {
            return api.createFolder(parentUuid, name)
        } catch (e: InternxtApiException) {
            if (e.statusCode != 409) throw e
            // The child name is sanitised before matching; a trashed twin is never adopted.
            val named =
                api.getFolderContents(parentUuid).children.filter {
                    it.isLive() && InternxtProvider.sanitizeName(it.plainName ?: it.name ?: "") == name
                }
            val live = named.filterNot { api.trashedFolders.contains(it.uuid) }
            when {
                live.size == 1 -> return live.single()
                live.size > 1 -> ambiguous(live.size)
                named.isEmpty() -> throw e // 409 but no live folder of that name: the original error
            }
            val delays = api.trashedFolders.createRetryDelaysMs
            if (attempt >= delays.size) {
                throw FolderNameHeldByTrashException(
                    "folder '$name' cannot be created yet: the name is held by a folder this client trashed that Internxt " +
                        "still lists (trash lag); it will be retried",
                    e,
                )
            }
            LogPath.info(log, "folder create of '{}' refused by a folder this client trashed (trash lag); repeating in {} ms", LogPath.hashed(name), delays[attempt])
            delay(delays[attempt++])
        }
    }
}
