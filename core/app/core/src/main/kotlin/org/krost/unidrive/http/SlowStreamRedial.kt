package org.krost.unidrive.http

import java.io.IOException

/**
 * A download stream far below this profile's usual rate is closed and asked again from the bytes on disk
 * (`Range: bytes=N-`): a stream's rate is steady but differs widely between streams, and the stall watchdog acts only
 * when no byte arrives.
 * The floor is [floorPercent] % of the median line rate of recent completed streams ([DownloadRates], [SlowStreams]).
 * A stream under it over the last [windowMs] is re-dialled, at most [maxRedials] times per download, so a slow line
 * finishes. No floor below [minHistory] streams of [minSampleBytes], for an object smaller than [minObjectBytes], or
 * when the rest would arrive within one window. Off unless the profile sets [KEY].
 */
data class SlowStreamPolicy(
    val enabled: Boolean = false,
    val floorPercent: Int = DEFAULT_FLOOR_PERCENT,
    val windowMs: Long = DEFAULT_WINDOW_MS,
    val maxRedials: Int = DEFAULT_MAX_REDIALS,
    val minObjectBytes: Long = DEFAULT_MIN_OBJECT_BYTES,
    val minHistory: Int = DEFAULT_MIN_HISTORY,
    val minSampleBytes: Long = DEFAULT_MIN_SAMPLE_BYTES,
) {
    init {
        require(floorPercent in 1..MAX_FLOOR_PERCENT) { "floorPercent must be 1..$MAX_FLOOR_PERCENT, got $floorPercent" }
        require(windowMs > 0L) { "windowMs must be positive, got $windowMs" }
        require(maxRedials >= 0) { "maxRedials must not be negative, got $maxRedials" }
        require(minHistory >= 1) { "minHistory must be at least 1, got $minHistory" }
    }

    companion object {
        const val KEY = "download_slow_redial"

        const val DEFAULT_FLOOR_PERCENT = 25
        const val DEFAULT_WINDOW_MS = 20_000L
        const val DEFAULT_MAX_REDIALS = 3
        const val DEFAULT_MIN_OBJECT_BYTES = 32L * 1024 * 1024
        const val DEFAULT_MIN_HISTORY = 3

        // A smaller download measures round trips and TCP ramp-up more than the line.
        const val DEFAULT_MIN_SAMPLE_BYTES = 16L * 1024 * 1024
        private const val MAX_FLOOR_PERCENT = 99

        /** `true` turns it on with the defaults; absent, blank or `false` is off; anything else is refused. */
        fun resolve(raw: String?): SlowStreamPolicy {
            val text = raw?.trim().orEmpty()
            return when (text.lowercase()) {
                "", "false" -> SlowStreamPolicy()
                "true" -> SlowStreamPolicy(enabled = true)
                else -> throw IllegalArgumentException("$KEY must be true or false, got '$text'")
            }
        }
    }
}

/**
 * Line rates (bytes/s) of the newest [capacity] completed streams. Only completed ones enter, so on a line that became
 * slow the median lags; accepted at a capacity of 16.
 */
class DownloadRates(
    private val capacity: Int = DEFAULT_CAPACITY,
) {
    private val rates = ArrayDeque<Double>()

    @Synchronized
    fun record(bytesPerSecond: Double) {
        if (!bytesPerSecond.isFinite() || bytesPerSecond <= 0.0) return
        rates.addLast(bytesPerSecond)
        while (rates.size > capacity) rates.removeFirst()
    }

    /** Null while fewer than [minSamples] are recorded. */
    @Synchronized
    fun median(minSamples: Int): Double? {
        if (rates.isEmpty() || rates.size < minSamples) return null
        val sorted = rates.sorted()
        val mid = sorted.size / 2
        return if (sorted.size % 2 == 1) sorted[mid] else (sorted[mid - 1] + sorted[mid]) / 2
    }

    val size: Int
        @Synchronized get() = rates.size

    companion object {
        const val DEFAULT_CAPACITY = 16
    }
}

/**
 * One profile's re-dial state. Streams running together share the line, so a rate is recorded and compared per line: a
 * stream's rate times the time-averaged number of download streams open beside it (itself included). Four streams at a
 * quarter of the solo rate each are healthy; one of four far below its share is not.
 */
class SlowStreams(
    val policy: SlowStreamPolicy,
    val rates: DownloadRates = DownloadRates(),
    private val clock: () -> Long = System::nanoTime,
) {
    private var open = 0
    private var openNanos = 0.0 // the integral of [open] over time, in stream-nanoseconds, up to [changedAt]
    private var changedAt = clock()

    val openStreams: Int
        @Synchronized get() = open

    /**
     * Integral of the open-stream count up to [now]; two readings over their span give the average. A [now] read before the
     * last open or close counts no span after it, never a negative one.
     */
    @Synchronized
    internal fun streamTime(now: Long): Double = openNanos + open.toDouble() * maxOf(0L, now - changedAt)

    /** Time is read under the lock, so opens and closes stay in clock order. */
    @Synchronized
    internal fun opened(): Pair<Long, Double> {
        val now = clock()
        openNanos = streamTime(now)
        changedAt = maxOf(changedAt, now)
        open++
        return now to openNanos
    }

    @Synchronized
    internal fun closed() {
        val now = clock()
        openNanos = streamTime(now)
        changedAt = maxOf(changedAt, now)
        open = maxOf(0, open - 1)
    }

    /**
     * Gauge of one connection with [remaining] of [objectSize] bytes left after [redials] re-dials; it counts as open until
     * closed. Armed (may throw [SlowStreamException]) only when the policy is on, a re-dial is left, the object is large
     * enough, the history suffices and the caller can [resume]; otherwise it only measures.
     */
    fun gauge(
        objectSize: Long,
        remaining: Long,
        redials: Int,
        resume: Boolean,
    ): StreamGauge {
        val eligible = policy.enabled && redials < policy.maxRedials && objectSize >= policy.minObjectBytes
        val median = if (eligible && resume) rates.median(policy.minHistory) else null
        return StreamGauge(this, median, policy, remaining, clock) { lineBytesPerSecond, bytes ->
            if (bytes >= policy.minSampleBytes) rates.record(lineBytesPerSecond)
        }
    }
}

/**
 * [onBytes] throws [SlowStreamException] when armed and under the floor. [completed] records the line rate and closes;
 * [close] ends the open count once.
 */
class StreamGauge internal constructor(
    private val streams: SlowStreams,
    private val medianBytesPerSecond: Double?,
    policy: SlowStreamPolicy,
    private val remaining: Long,
    private val clock: () -> Long,
    private val onCompleted: (lineBytesPerSecond: Double, bytes: Long) -> Unit,
) : AutoCloseable {
    private val floor = medianBytesPerSecond?.let { it * policy.floorPercent / PERCENT }
    private val windowNanos = policy.windowMs * NANOS_PER_MILLI
    private val sampleNanos = maxOf(1L, windowNanos / SAMPLES_PER_WINDOW)
    private val start: Long
    private val startStreamTime: Double

    init {
        val (now, streamTime) = streams.opened()
        start = now
        startStreamTime = streamTime
    }

    private var closed = false

    // (time, bytes, stream time), oldest first; measured from the newest sample at least a window old.
    private val sampleTimes = ArrayDeque<Long>().apply { addLast(start) }
    private val sampleBytes = ArrayDeque<Long>().apply { addLast(0L) }
    private val sampleStreamTimes = ArrayDeque<Double>().apply { addLast(startStreamTime) }

    var bytes = 0L
        private set

    val armed: Boolean get() = floor != null

    fun onBytes(count: Int) {
        bytes += count
        val limit = floor ?: return
        val now = clock()
        if (now - sampleTimes.last() >= sampleNanos) {
            sampleTimes.addLast(now)
            sampleBytes.addLast(bytes)
            sampleStreamTimes.addLast(streams.streamTime(now))
        }
        if (now - start < windowNanos) return
        while (sampleTimes.size > 1 && now - sampleTimes[1] >= windowNanos) {
            sampleTimes.removeFirst()
            sampleBytes.removeFirst()
            sampleStreamTimes.removeFirst()
        }
        val span = now - sampleTimes.first()
        if (span <= 0L) return
        val rate = (bytes - sampleBytes.first()) * NANOS_PER_SECOND / span
        if (rate >= limit) return // at the floor on its own: no need to ask how many share the line
        val sharing = averageStreams(sampleStreamTimes.first(), streams.streamTime(now), span)
        if (rate * sharing >= limit) return
        // The rest arrives within one window: a new connection would not pay.
        if (rate > 0.0 && (remaining - bytes) / rate * NANOS_PER_SECOND < windowNanos) return
        throw SlowStreamException(rate, medianBytesPerSecond ?: 0.0, sharing)
    }

    /** Records the line rate (if the stream was large enough) and closes. */
    fun completed(total: Long = bytes) {
        val now = clock()
        val span = now - start
        if (!closed && span > 0L) {
            val sharing = averageStreams(startStreamTime, streams.streamTime(now), span)
            if (sharing <= SOLO_SHARING) onCompleted(total * NANOS_PER_SECOND / span, total)
        }
        close()
    }

    override fun close() {
        if (closed) return
        closed = true
        streams.closed()
    }

    // At least 1, this stream itself.
    private fun averageStreams(
        from: Double,
        to: Double,
        span: Long,
    ): Double = maxOf(1.0, (to - from) / span)

    private companion object {
        const val PERCENT = 100.0
        const val NANOS_PER_MILLI = 1_000_000L
        const val NANOS_PER_SECOND = 1e9
        const val SAMPLES_PER_WINDOW = 10L
        private const val SOLO_SHARING = 1.1 // above this life-average count of streams a completed one leaves no rate
    }
}

/** [bytesPerSecond] is the stream's own rate; [streams] the average count of streams open beside it. */
class SlowStreamException(
    val bytesPerSecond: Double,
    val medianBytesPerSecond: Double,
    val streams: Double = 1.0,
) : IOException(
        "the download stream stayed under the slow-stream floor (${bytesPerSecond.toLong()} B/s, " +
            "${String.format(java.util.Locale.ROOT, "%.1f", streams)} streams open, " +
            "against a median of ${medianBytesPerSecond.toLong()} B/s)",
    )
