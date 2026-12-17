package org.krost.unidrive.hydration

import org.krost.unidrive.sync.model.SyncEntry
import java.time.Instant

/**
 * gkrost/universal-drive-core#1549: the instant a hydration landing (`MountEngine.ensureHydratedLocked`) settles the
 * row with. The landing just wrote the copy itself, so its stamp must sit strictly PAST the copy's mtime ([mtime],
 * epoch milliseconds): a write and a stamp that share a millisecond — small files, where write, swap and stamp are
 * microseconds apart — would leave `lastSynced` equal to the baseline, and the watermark
 * [watermarkPastTheCopy] answers would tie the copy, which the co-daemon's cache_scanner replays at every start
 * (`cache_mtime >= watermark` replays, mount/src/cache_scanner.rs). One millisecond past the copy is the closest
 * stamp that cannot tie, and only fires on that tie; otherwise the landing stamps the clock, as before.
 */

/** The instant a landing settles its row with: never at or before the copy it just wrote (see above). */
internal fun landingWatermark(
    now: Instant,
    mtime: Long,
): Instant = Instant.ofEpochMilli(maxOf(now.toEpochMilli(), mtime + 1))

/**
 * The watermark `HydrationImpl.lastSynced` answers for a hydrated row: one millisecond past the row's baseline
 * ([mtime], the cache copy's mtime the row was settled with) when the row carries a later settle stamp
 * ([settled], the landing's [landingWatermark]), and the baseline itself otherwise (a created row, whose stamps
 * are one instant). The scanner then skips exactly the copy as it was written, and replays every other cache mtime
 * at or past baseline+1 — a later edit, and one that only carries a newer mtime (a `cp -p`/`rsync -t` rewrite of a
 * copy whose cloud time is years older), even when that mtime is older than the settle stamp. What this gives up
 * against replaying on any non-strict tie: a rewrite that keeps the copy's mtime to the millisecond reads clean.
 */
internal fun watermarkPastTheCopy(
    mtime: Long,
    settled: Instant,
): Long = if (settled.toEpochMilli() > mtime) mtime + 1 else mtime
