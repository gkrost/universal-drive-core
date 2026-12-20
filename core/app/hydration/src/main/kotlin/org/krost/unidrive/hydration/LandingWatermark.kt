package org.krost.unidrive.hydration

import java.time.Instant

// The co-daemon's cache_scanner replays a copy whose mtime is at or past the watermark: a landing stamps past its own.
internal fun landingWatermark(
    now: Instant,
    mtime: Long,
): Instant = Instant.ofEpochMilli(maxOf(now.toEpochMilli(), mtime + 1))

// One past the baseline once settled later: an mtime-only rewrite (`cp -p`) still replays, the untouched copy not.
internal fun watermarkPastTheCopy(
    mtime: Long,
    settled: Instant,
): Long = if (settled.toEpochMilli() > mtime) mtime + 1 else mtime
