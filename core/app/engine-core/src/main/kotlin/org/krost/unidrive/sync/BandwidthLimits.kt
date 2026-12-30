package org.krost.unidrive.sync

/** Which way an action moves bytes. [BOTH]: a mirror conflict, which can download the cloud's version and upload the local one. */
enum class PacedDirection { DOWNLOAD, UPLOAD, BOTH }

/**
 * The byte-rate caps of one engine in KiB/s (#1445), as set. A direction's own value replaces the shared budget for that
 * direction; null = not set, 0 or below = no cap.
 */
data class BandwidthLimits(
    private val sharedKib: Int? = null,
    private val downloadKib: Int? = null,
    private val uploadKib: Int? = null,
) {
    /** The cap of the shared budget; null when it caps nothing, also because each direction has its own value. */
    val shared: Int? get() = capOf(sharedKib).takeIf { downloadKib == null || uploadKib == null }

    /** The cap the downloads run at, their own or the shared one; null = none. */
    val download: Int? get() = capOf(downloadKib ?: sharedKib)

    /** [download] for the uploads. */
    val upload: Int? get() = capOf(uploadKib ?: sharedKib)

    fun pacers(): BandwidthPacers {
        val common = pacerOf(shared)
        return BandwidthPacers(
            download = if (downloadKib == null) common else pacerOf(download),
            upload = if (uploadKib == null) common else pacerOf(upload),
        )
    }

    private fun capOf(kib: Int?): Int? = kib?.takeIf { it > 0 }

    private fun pacerOf(kib: Int?): BandwidthPacer? = kib?.let { BandwidthPacer(it.toLong() * 1024) }
}

/** The bucket each direction draws from, the same instance when they share one budget; null = uncapped. */
class BandwidthPacers(
    val download: BandwidthPacer?,
    val upload: BandwidthPacer?,
) {
    /** For [PacedDirection.BOTH] the slower bucket: a transfer has one meter, and neither cap may be passed. */
    fun of(direction: PacedDirection): BandwidthPacer? =
        when (direction) {
            PacedDirection.DOWNLOAD -> download
            PacedDirection.UPLOAD -> upload
            PacedDirection.BOTH -> listOfNotNull(download, upload).minByOrNull { it.maxBytesPerSecond }
        }
}
