package org.krost.unidrive.onedrive

import java.time.Instant
import java.time.temporal.ChronoUnit

// The server's clock from the last Graph answer, carried on by the monotonic time here; never ahead of the server's. In whole
// seconds, since an item's creation time may be cut to them. Null before the first answer.
internal class GraphServerClock(
    private val nanos: () -> Long = System::nanoTime,
) {
    private class Seen(val serverTime: Instant, val atNanos: Long)

    @Volatile
    private var seen: Seen? = null

    fun saw(dateHeader: String?) {
        seen = Seen(serverTimeOf(dateHeader) ?: return, nanos())
    }

    fun now(): Instant? = seen?.let { it.serverTime.plusNanos(nanos() - it.atNanos).truncatedTo(ChronoUnit.SECONDS) }
}
