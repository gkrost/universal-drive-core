package org.krost.unidrive.hydration

import org.krost.unidrive.FrozenNames
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

/**
 * The staging file of a hydration download and its byte count. The mount hands the provider a staging path, but the
 * providers stream into a file of their own beside it and move it over only at the end. That file is the mount's name
 * plus `.<random>.unidrive-tmp` (localfs) or `.unidrive-tmp` (Internxt), so it is found by prefix.
 */
internal object HydrationStaging {
    const val PROVIDER_STAGING_SUFFIX = FrozenNames.STAGING_SUFFIX

    // `.` + a UUID + the suffix (writeStagedDownload).
    private const val PROVIDER_RESERVE_BYTES = 1 + 36 + PROVIDER_STAGING_SUFFIX.length
    private const val NAME_MAX_BYTES = 255

    /**
     * `<cacheName>.hydrating-<uuid>`, or `.ud-<8 hex>.hydrating-<uuid>` when a provider would have no room for its suffix
     * within one path component: it would fall back to a name without the mount's, and the bytes could not be measured.
     */
    fun stagingName(cacheName: String): String {
        val suffix = ".hydrating-" + UUID.randomUUID()
        val bytes = cacheName.toByteArray(Charsets.UTF_8).size + suffix.length + PROVIDER_RESERVE_BYTES
        return if (bytes <= NAME_MAX_BYTES) cacheName + suffix else ".ud-" + UUID.randomUUID().toString().take(8) + suffix
    }

}

/**
 * One download's staging, measured: the current attempt's bytes for the stall watchdog and progress, and all attempts'
 * bytes for the meter. The folder is listed only while no provider file is known. An abandoned attempt's bytes crossed
 * the line, so they stay in [bytesMoved]. A streamed read takes one shared [snapshot] per poll and counts the drops
 * ([generation]).
 */
internal class StagedDownload(
    val path: Path,
) {
    @Volatile private var providerFile: Path? = null
    private var attemptMax = 0L
    private var carried = 0L
    private val listings = java.util.concurrent.atomic.AtomicInteger()
    private val drops = java.util.concurrent.atomic.AtomicLong()
    private val onDropped: () -> Unit = { drops.incrementAndGet() }
    private val sharing = Any()
    @Volatile private var shared: Snapshot? = null

    /**
     * How often bytes a streamed read may have read were dropped (file emptied or replaced, attempt abandoned): a read
     * that ends at another count than it started may hold another attempt's bytes.
     */
    val generation: Long get() = drops.get()

    /** Runs [block] with the writers' drops counted ([org.krost.unidrive.http.StagingDrops]). */
    suspend fun <T> countingDrops(block: suspend () -> T): T {
        org.krost.unidrive.http.StagingDrops.watch(path, onDropped)
        try {
            return block()
        } finally {
            org.krost.unidrive.http.StagingDrops.unwatch(path, onDropped)
        }
    }

    /**
     * One look for a streamed read: the [file] being written (null while unknown), its [bytes], and the [generation] read
     * before them, so a later drop is counted against the read.
     */
    class Snapshot internal constructor(
        val file: Path?,
        val bytes: Long,
        val generation: Long,
        internal val owner: StagedDownload,
        internal val seq: Long,
    )

    /**
     * A newer look than [after] is shared, so the readers of one download list its folder about once per poll between
     * them.
     */
    fun snapshot(after: Snapshot?): Snapshot =
        synchronized(sharing) {
            val latest = shared
            val seen = after?.takeIf { it.owner === this }?.seq
            if (latest != null && seen != null && latest.seq > seen) return latest
            val generation = drops.get()
            val (file, bytes) = sample()
            synchronized(this) { if (bytes > attemptMax) attemptMax = bytes }
            Snapshot(file, bytes, generation, this, (latest?.seq ?: 0L) + 1).also { shared = it }
        }

    /** Folder listings (tests). */
    internal val folderListings: Int get() = listings.get()

    /** The larger of the mount's file and the provider's. */
    fun bytes(): Long {
        val now = measure()
        synchronized(this) { if (now > attemptMax) attemptMax = now }
        return now
    }

    /** Abandoned attempts plus the current one's most. */
    fun bytesMoved(): Long {
        bytes()
        return synchronized(this) { carried + attemptMax }
    }

    /** The next attempt starts from no bytes. */
    fun attemptAbandoned() {
        val held =
            synchronized(this) {
                carried += attemptMax
                attemptMax.also { attemptMax = 0L }
            }
        providerFile = null
        if (held > 0L) drops.incrementAndGet()
    }

    private fun measure(): Long = sample().second

    // Null and 0 when no file is known.
    private fun sample(): Pair<Path?, Long> {
        val own = sizeOrNull(path) ?: 0L
        if (own > 0L) return path to own
        providerFile?.let { known -> sizeOrNull(known)?.let { return known to it } }
        val found = findProviderFile() ?: return null to 0L
        providerFile = found
        return sizeOrNull(found)?.let { found to it } ?: (null to 0L)
    }

    // Largest file with the mount's staging name as prefix and the providers' suffix.
    private fun findProviderFile(): Path? {
        listings.incrementAndGet()
        val name = path.fileName.toString()
        return runCatching {
            Files.newDirectoryStream(path.parent) { p ->
                val n = p.fileName.toString()
                n.length > name.length && n.startsWith(name) && n.endsWith(HydrationStaging.PROVIDER_STAGING_SUFFIX) &&
                    !n.endsWith(".resume${FrozenNames.STAGING_SUFFIX}") && !n.endsWith(".resume-new${FrozenNames.STAGING_SUFFIX}")
            }.use { stream -> stream.maxByOrNull { sizeOrNull(it) ?: -1L } }
        }.getOrNull()
    }

    // java.io.File answers 0 for a missing file; Files.size would throw on every poll.
    private fun sizeOrNull(p: Path): Long? {
        val f = p.toFile()
        val length = f.length()
        return if (length == 0L && !f.exists()) null else length
    }
}
