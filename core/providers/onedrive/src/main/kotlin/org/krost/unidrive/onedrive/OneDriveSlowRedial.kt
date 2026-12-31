package org.krost.unidrive.onedrive

import org.krost.unidrive.http.SlowStreamException
import org.krost.unidrive.http.SlowStreams
import org.krost.unidrive.http.StreamGauge
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.onedrive.model.DriveItem
import org.slf4j.LoggerFactory
import java.nio.file.Path
import java.util.Locale

private val log = LoggerFactory.getLogger("org.krost.unidrive.onedrive.OneDriveSlowRedial")

/**
 * The slow-stream re-dials of one OneDrive download into [destination]. [gauge] measures each body; a body under the floor
 * ends with [SlowStreamException] after its bytes are in the partial and recorded, and the download loop calls [redialled]
 * and asks again, its `Range` starting at that recorded length.
 */
internal class OneDriveSlowRedial(
    private val streams: SlowStreams,
    private val destination: Path,
    private val itemId: String,
    private val onGauge: ((Path, StreamGauge) -> Unit)? = null,
) {
    private var redials = 0

    fun gauge(
        item: DriveItem,
        remaining: Long,
        resumable: Boolean,
    ): StreamGauge = streams.gauge(item.size, remaining, redials, resumable).also { onGauge?.invoke(destination, it) }

    fun redialled(
        e: SlowStreamException,
        item: DriveItem,
    ) {
        redials++
        log.info(
            "Download of {} stayed under the slow-stream floor: {} MiB/s over the last {} s with {} download streams open, " +
                "against a median of {} MiB/s per line; " +
                "re-dialling from byte {} (re-dial {}/{})",
            LogPath.of(destination),
            twoDecimals(e.bytesPerSecond / BYTES_PER_MIB),
            oneDecimal(streams.policy.windowMs / MILLIS_PER_SECOND),
            oneDecimal(e.streams),
            twoDecimals(e.medianBytesPerSecond / BYTES_PER_MIB),
            oneDriveResumeOffset(item, itemId, destination),
            redials,
            streams.policy.maxRedials,
        )
    }

    private fun oneDecimal(value: Double): String = String.format(Locale.ROOT, "%.1f", value)

    private fun twoDecimals(value: Double): String = String.format(Locale.ROOT, "%.2f", value)

    private companion object {
        const val BYTES_PER_MIB = 1024.0 * 1024.0
        const val MILLIS_PER_SECOND = 1000.0
    }
}
