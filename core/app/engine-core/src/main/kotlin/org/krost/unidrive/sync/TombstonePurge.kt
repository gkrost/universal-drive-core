package org.krost.unidrive.sync

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import org.krost.unidrive.engine.RemoteGather
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.time.temporal.ChronoUnit

private val log = LoggerFactory.getLogger("org.krost.unidrive.sync.TombstonePurge")

/** Default `tombstone_retention_days`; covers lagging provider ghost listings. */
const val DEFAULT_TOMBSTONE_RETENTION_DAYS: Int = 30

internal const val PURGE_CHUNK_ROWS = 5_000

// Keep tombstones referenced by intents, upload handles, pending uploads, edit_base, pending_local, or recent mount deletes.
internal const val LAST_SYNCED_IS_DATED = "last_synced GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*'"

internal const val PURGEABLE_TOMBSTONES =
    "SELECT rowid FROM sync_entries WHERE status = 'DELETED' " +
        "AND $LAST_SYNCED_IS_DATED AND substr(last_synced, 1, 19) < ? " +
        "AND (mount_deleted_at IS NULL OR substr(mount_deleted_at, 1, 19) < ?) " +
        "AND pending_local IS NULL AND edit_base IS NULL " +
        "AND NOT (pending_upload=1 AND is_folder = 0 AND is_hydrated <> 0) " +
        "AND NOT EXISTS (SELECT 1 FROM rename_intents r WHERE r.remote_id = sync_entries.remote_id " +
        "OR r.old_path = sync_entries.path OR r.new_path = sync_entries.path) " +
        "AND NOT EXISTS (SELECT 1 FROM replace_intents p WHERE p.source_remote_id = sync_entries.remote_id " +
        "OR p.dest_remote_id = sync_entries.remote_id OR p.parking_path = sync_entries.path " +
        "OR p.source_path = sync_entries.path OR p.dest_path = sync_entries.path) " +
        "AND NOT EXISTS (SELECT 1 FROM upload_handles u WHERE u.path = sync_entries.path) " +
        "LIMIT ?"

// Expression must match [PURGEABLE_TOMBSTONES] verbatim so SQLite uses the partial index.
internal const val DELETED_ROWS_INDEX =
    "CREATE INDEX IF NOT EXISTS idx_sync_entries_deleted_at ON sync_entries(substr(last_synced, 1, 19)) WHERE status = 'DELETED'"

// Truncate ISO timestamps to seconds for consistent comparison with or without fractional seconds.
internal fun secondsOf(at: Instant): String = at.truncatedTo(ChronoUnit.SECONDS).toString().take(ISO_SECONDS_LENGTH)

private const val ISO_SECONDS_LENGTH = 19

/**
 * Deletes `DELETED` rows last synced before [olderThan] that no pending operation references, in chunked commits.
 * Clears [StateDatabase.COMPACTED_KEY] when rows are removed so the next startup compaction can reclaim pages.
 */
fun StateDatabase.purgeTombstones(
    olderThan: Instant,
    keepMountDeletesSince: Instant = Instant.now().minus(RemoteGather.LAGGING_LISTING_WINDOW),
    chunkRows: Int = PURGE_CHUNK_ROWS,
): Int {
    require(chunkRows > 0) { "chunkRows must be positive" }
    if (!isWritable || isDisposable) return 0
    uploadHandleBook.flush()
    val started = System.nanoTime()
    var total = 0
    while (true) {
        val removed =
            withWriter("purgeTombstones") { c ->
                c.prepareStatement("DELETE FROM sync_entries WHERE rowid IN ($PURGEABLE_TOMBSTONES)").use { stmt ->
                    stmt.setString(1, secondsOf(olderThan))
                    stmt.setString(2, secondsOf(keepMountDeletesSince))
                    stmt.setInt(3, chunkRows)
                    stmt.executeUpdate().also { deadRows.add(-it) }
                }
            }
        total += removed
        if (removed < chunkRows) break
    }
    if (total > 0) {
        withWriter("purgeTombstones") { c ->
            c.prepareStatement("DELETE FROM sync_state WHERE key = ?").use { stmt ->
                stmt.setString(1, StateDatabase.COMPACTED_KEY)
                stmt.executeUpdate()
            }
        }
        val statsGone = pruneOrphanHydrationStats()
        if (statsGone > 0) log.debug("Pruned {} hydration_stats row(s) with the purged tombstones", statsGone)
        log.info(
            "Purged {} tombstone row(s) last synced before {} from {} in {} ms ({} left, kept for a pending operation or a newer date)",
            total,
            olderThan,
            file,
            (System.nanoTime() - started) / 1_000_000,
            tombstoneCount(),
        )
    }
    return total
}

/** Runs [purgeTombstones] for [retentionDays] before [now]; 0 or less keeps all tombstones. */
fun StateDatabase.purgeExpiredTombstones(
    retentionDays: Int,
    now: Instant = Instant.now(),
): Int = if (retentionDays <= 0) 0 else purgeTombstones(now.minus(Duration.ofDays(retentionDays.toLong())), now.minus(RemoteGather.LAGGING_LISTING_WINDOW))

val TOMBSTONE_PURGE_INTERVAL: Duration = Duration.ofHours(24)

/** Periodically runs [purgeExpiredTombstones] every [interval] without rewriting the database file. */
@Suppress("TooGenericExceptionCaught")
suspend fun StateDatabase.purgeTombstonesEvery(
    retentionDays: Int,
    interval: Duration = TOMBSTONE_PURGE_INTERVAL,
    now: () -> Instant = Instant::now,
) {
    if (retentionDays <= 0) return
    while (true) {
        delay(interval.toMillis())
        try {
            purgeExpiredTombstones(retentionDays, now())
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("purging expired tombstones failed; trying again in {}", interval, e)
        }
    }
}

fun StateDatabase.tombstoneCount(): Int =
    readForReport("tombstoneCount") { c ->
        c.createStatement().use { stmt -> stmt.executeQuery("SELECT COUNT(*) FROM sync_entries WHERE status = 'DELETED'").use { it.next(); it.getInt(1) } }
    }

data class StartMaintenance(
    val purgedTombstones: Int,
    val compacted: Boolean,
)

/** Runs expired tombstone purge followed by once-per-file compaction before serving. */
fun StateDatabase.maintainAtStart(retentionDays: Int): StartMaintenance {
    val purged = purgeExpiredTombstones(retentionDays)
    return StartMaintenance(purged, compactOnce())
}

/** Summary of rows removed and main+WAL bytes before/after a reset. */
data class ResetReport(
    val keptRows: Int,
    val removedRows: Int,
    val removedTombstones: Int,
    val stateBytesBefore: Long,
    val stateBytesAfter: Long,
    val stagingBytesBefore: Long,
    val stagingBytesAfter: Long,
) {
    fun summary(): String =
        "removed $removedRows row(s) ($removedTombstones tombstone(s)), kept $keptRows; state.db ${mb(stateBytesBefore)} -> ${mb(stateBytesAfter)}, " +
            "scan-staging.db ${mb(stagingBytesBefore)} -> ${mb(stagingBytesAfter)}"

    private fun mb(bytes: Long): String = "${bytes / BYTES_PER_MB} MB"

    private companion object {
        const val BYTES_PER_MB = 1_048_576L
    }
}

/** Calls [StateDatabase.resetKeepingPending]; pass `rewrite = false` on a live daemon to avoid long lock holds. */
fun StateDatabase.resetKeepingPendingReporting(
    rewrite: Boolean = true,
    alsoKeep: (org.krost.unidrive.sync.model.SyncEntry) -> Boolean = { false },
): ResetReport = reportingReset(rewrite) { resetKeepingPending(alsoKeep) }

fun StateDatabase.resetAllReporting(): ResetReport =
    reportingReset(rewrite = true) {
        resetAll()
        0
    }

private fun StateDatabase.reportingReset(
    rewrite: Boolean,
    reset: () -> Int,
): ResetReport {
    val rowsBefore = allRowCount()
    val tombstonesBefore = tombstoneCount()
    val stateBefore = stateBytes(file)
    val stagingBefore = stagingBytes(file)
    val kept = reset()
    if (rewrite) rewriteIfFragmented(whenText = "after the reset")
    val stagingAfter = stagingBytes(file)
    return ResetReport(
        keptRows = kept,
        removedRows = rowsBefore - allRowCount(),
        removedTombstones = tombstonesBefore - tombstoneCount(),
        stateBytesBefore = stateBefore,
        stateBytesAfter = stateBytes(file),
        stagingBytesBefore = stagingBefore,
        stagingBytesAfter = stagingAfter,
    )
}

private fun StateDatabase.allRowCount(): Int =
    readForReport("allRowCount") { c ->
        c.createStatement().use { stmt -> stmt.executeQuery("SELECT COUNT(*) FROM sync_entries").use { it.next(); it.getInt(1) } }
    }

private fun stateBytes(stateDb: Path): Long =
    (listOf(stateDb.fileName.toString()) + StateDatabase.sidecarNames(stateDb.fileName.toString()))
        .filter { !it.endsWith("-shm") }
        .sumOf { sizeOf(stateDb.resolveSibling(it)) }

private fun stagingBytes(stateDb: Path): Long = StateDatabase.stagingFileNames().filter { !it.endsWith("-shm") }.sumOf { sizeOf(stateDb.resolveSibling(it)) }

private fun sizeOf(file: Path): Long = if (Files.exists(file)) Files.size(file) else 0L
