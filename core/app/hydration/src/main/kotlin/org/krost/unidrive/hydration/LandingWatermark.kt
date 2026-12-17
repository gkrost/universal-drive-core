package org.krost.unidrive.hydration

import java.time.Instant

/**
 * gkrost/universal-drive-core#1549: the instant a hydration landing (`MountEngine.ensureHydratedLocked`) settles the
 * row with. The watermark `HydrationImpl.lastSynced` answers — `localMtime`, or the settle stamp when it is later —
 * is what the co-daemon's cache_scanner compares a cache copy's mtime against (`cache_mtime >= watermark` replays; a
 * tie replays, which is what keeps a created-then-crashed file's replay alive). The landing just wrote the copy
 * itself, so its stamp must sit strictly PAST the copy's mtime ([mtime], epoch milliseconds): a write and a stamp that
 * share a millisecond — small files, where write, swap and stamp are microseconds apart — would tie and be replayed at
 * every start, the #1549 cost. One millisecond past the copy is the closest stamp that cannot tie, and only fires on
 * that tie; otherwise the landing stamps the clock, as before. A copy written after the landing (an edit) carries a
 * later mtime and stays above the watermark.
 */
internal fun landingWatermark(
    now: Instant,
    mtime: Long,
): Instant = Instant.ofEpochMilli(maxOf(now.toEpochMilli(), mtime + 1))
