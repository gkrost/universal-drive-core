package org.krost.unidrive.xtra

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.CloudItem

/**
 * The provider's memory of algorithm-mismatch refusals, one instance per provider stack (one daemon run: `xtra_algorithm`
 * is read only at start, so a switch crosses a restart and a fresh instance starts empty). The first refusal of an
 * object downloads it (no partial read in the provider SPI); a later download of the same version fails fast with the
 * same [XtraAlgorithmMismatchException] and transfers nothing, instead of pulling the whole ciphertext each pass.
 *
 * The key is the remote id, or the path. The version is not taken from the call (a mount read names none, and a
 * listing's mtime can be the uploading client's, unchanged by a replacement): each refusal records a [versionToken] from
 * one metadata read and is replayed only while a fresh read answers the same token. A replacement answers a new token
 * and downloads again; a failing metadata read replays nothing. Bounded to [capacity] objects, least recently asked
 * forgotten first; an upload through this provider clears what it replaces.
 */
internal class XtraAlgorithmMismatchMemory(
    private val configuredAlgorithmId: Byte,
    private val capacity: Int = DEFAULT_CAPACITY,
) {
    private val refused =
        object : LinkedHashMap<String, Refusal>(INITIAL_CAPACITY, LOAD_FACTOR, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Refusal>?) = size > capacity
        }

    /**
     * Runs [download] unless this object version was already refused in this run: a remembered refusal whose [metadata]
     * still answers the recorded token fails fast, before any download or key demand; any other answer forgets it. A
     * refusal [download] raises is remembered with the token [metadata] answers then (none if that read fails).
     */
    suspend fun <R> rememberingRefusal(
        remoteId: String?,
        remotePath: String,
        metadata: suspend () -> CloudItem,
        download: suspend () -> R,
    ): R {
        val key = remoteId?.let { "id:$it" } ?: "path:$remotePath"
        synchronized(refused) { refused[key] }?.let { known ->
            if (tokenOrNull(metadata) == known.versionToken) {
                throw mismatchRefusal(known.storedAlgorithmId, configuredAlgorithmId, remotePath)
            }
            synchronized(refused) { refused.remove(key) }
        }
        return try {
            download()
        } catch (e: XtraAlgorithmMismatchException) {
            tokenOrNull(metadata)?.let { token ->
                synchronized(refused) { refused[key] = Refusal(e.storedAlgorithmId, token) }
            }
            throw e
        }
    }

    fun forget(
        remoteId: String?,
        remotePath: String,
    ) {
        synchronized(refused) {
            refused.remove("path:$remotePath")
            remoteId?.let { refused.remove("id:$it") }
        }
    }

    internal fun size(): Int = synchronized(refused) { refused.size }

    // A failed read (not found, an outage) is no proof the object is unchanged: no token, nothing replayed.
    private suspend fun tokenOrNull(metadata: suspend () -> CloudItem): String? =
        runCatching { versionToken(metadata()) }
            .onFailure { if (it is CancellationException) throw it }
            .getOrNull()

    private data class Refusal(
        val storedAlgorithmId: Byte,
        val versionToken: String,
    )

    internal companion object {
        const val DEFAULT_CAPACITY = 10_000
        private const val INITIAL_CAPACITY = 64
        private const val LOAD_FACTOR = 0.75f

        // The provider's content hash names the bytes; without one, the id with size and modified time stands in
        // (a replacement that keeps id, size and time is the one case that still replays until the restart).
        fun versionToken(item: CloudItem): String =
            item.hash?.let { "hash:$it" } ?: "meta:${item.id}|${item.size}|${item.modified?.toEpochMilli()}"
    }
}
