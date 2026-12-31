package org.krost.unidrive.hydration

import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.RemoteContentRefusedForVersionException
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.sync.model.SyncEntry
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * Cloud objects found incomplete (size differs from the drive's, `remote_incomplete`) or failing their integrity check
 * (`content_refused`), so repeats do not ask the provider again (the latter reads the whole object to the same end).
 *
 * By remote id, in memory. An entry holds only while the row describes the same cloud version (size, hash, time,
 * version token, content id) and for [ttlMs]; then one real attempt revalidates it. The engine's own hash mismatch and
 * [RemoteContentRefusedForVersionException] have no TTL: only a new version asks again.
 */
internal class RemoteIncompleteMemory(
    @Volatile var ttlMs: Long = DEFAULT_TTL_MS,
    private val clock: () -> Long = System::currentTimeMillis,
) {
    private data class Version(
        val size: Long,
        val hash: String?,
        val modified: Instant?,
        val versionToken: String?,
        val contentId: String?,
    )

    private data class Seen(
        val refusal: Refusal,
        val observedAtMs: Long,
        val version: Version,
        // No time revalidates it; only another version.
        val untilVersionChanges: Boolean = false,
    )

    private sealed interface Refusal {
        data class Incomplete(
            val storedBytes: Long,
            val declaredBytes: Long,
        ) : Refusal

        data class ContentRefused(
            val reason: String,
        ) : Refusal
    }

    private val seen = ConcurrentHashMap<String, Seen>()

    // Never cleared: one WARN per object and run.
    private val warned = ConcurrentHashMap.newKeySet<String>()

    /** Truncated objects: `daemon.status.remote_incomplete.count`. */
    val count: Int get() = seen.values.count { it.refusal is Refusal.Incomplete }

    /**
     * The refusal to answer a read with, or null to ask the provider: nothing remembered, another version (entry
     * dropped), or older than [ttlMs] (kept until the attempt ends).
     */
    fun recall(entry: SyncEntry): PermanentDownloadFailureException? {
        val id = idOf(entry) ?: return null
        val s = seen[id] ?: return null
        if (s.version != versionOf(entry)) {
            seen.remove(id, s)
            return null
        }
        if (!s.untilVersionChanges && clock() - s.observedAtMs >= ttlMs) return null
        return when (val r = s.refusal) {
            is Refusal.Incomplete -> {
                val comparison = if (r.storedBytes < r.declaredBytes) "shorter" else "longer"
                RemoteIncompleteDownloadException(
                    "Stored object is $comparison than the size the drive reports: ${r.storedBytes} of ${r.declaredBytes} bytes " +
                        "(remembered, the provider was not asked again)",
                    storedBytes = r.storedBytes,
                    declaredBytes = r.declaredBytes,
                )
            }
            is Refusal.ContentRefused ->
                RemoteContentRefusedDownloadException(
                    "Content refused: ${r.reason} (remembered, the provider was not asked again)",
                    reason = r.reason,
                )
        }
    }

    /** True the first time in this run for the object (WARN due). */
    fun remember(
        entry: SyncEntry,
        refusal: PermanentDownloadFailureException,
        untilVersionChanges: Boolean = false,
    ): Boolean {
        val id = idOf(entry) ?: return false
        val remembered =
            when (refusal) {
                is RemoteIncompleteDownloadException -> Refusal.Incomplete(refusal.storedBytes, refusal.declaredBytes)
                is RemoteContentRefusedDownloadException -> Refusal.ContentRefused(refusal.reason)
                else -> return false
            }
        // A version-bound refusal outlives [ttlMs] only on a row naming its revision: size and time can stay the same
        // over a repaired object.
        val bound = untilVersionChanges || (refusal is RemoteContentRefusedForVersionException && namesRevision(entry))
        seen[id] = Seen(remembered, clock(), versionOf(entry), bound)
        return warned.add(id)
    }

    /** The object downloaded whole. */
    fun forget(entry: SyncEntry) {
        idOf(entry)?.let { seen.remove(it) }
    }

    private fun idOf(entry: SyncEntry): String? = entry.remoteId?.takeIf { it.isNotEmpty() }

    private fun namesRevision(entry: SyncEntry) = listOf(entry.remoteHash, entry.remoteVersion, entry.remoteContentId).any { !it.isNullOrEmpty() }

    private fun versionOf(entry: SyncEntry) =
        Version(entry.remoteSize, entry.remoteHash, entry.remoteModified, entry.remoteVersion, entry.remoteContentId)

    companion object {
        /** After it the next read revalidates. */
        const val DEFAULT_TTL_MS: Long = 60L * 60 * 1000

        /** Reason of a download that does not hash to the row's recorded hash. */
        const val HASH_MISMATCH_REASON = "hash_mismatch"
    }
}

/**
 * Downgrades a version-bound refusal to a TTL one: for a read of another id than the row's, which would otherwise be
 * kept under the row's id until the row changes.
 */
internal inline fun <T> refusedForTtlOnly(download: () -> T): T =
    try {
        download()
    } catch (e: RemoteContentRefusedForVersionException) {
        throw RemoteContentRefusedDownloadException(e.message.orEmpty(), e.reason, e)
    }
