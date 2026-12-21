package org.krost.unidrive.hydration

import java.time.Instant

// The co-daemon's cache_scanner replays a copy whose mtime is at or past the watermark: a landing stamps past its own.
internal fun landingWatermark(
    now: Instant,
    mtime: Long,
): Instant = Instant.ofEpochMilli(maxOf(now.toEpochMilli(), mtime + 1))
