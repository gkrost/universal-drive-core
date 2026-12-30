package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry

/** #841 (#749 finding 8): the reads of the read-only reports (`status --audit`, `doctor`), as queries that return only what
 * the report shows instead of every alive row as an object ([StateDatabase.getAllEntries]). */

/** The alive file rows (not folders): how many, the sum of their remote sizes, and how many are not hydrated. */
data class FileTotals(
    val files: Int,
    val remoteBytes: Long,
    val notHydrated: Int,
)

fun StateDatabase.fileTotals(): FileTotals =
    readForReport("fileTotals") { c ->
        c.createStatement().use { stmt ->
            stmt
                .executeQuery(
                    "SELECT COUNT(*), COALESCE(SUM(remote_size), 0), COALESCE(SUM(CASE WHEN is_hydrated=0 THEN 1 END), 0) " +
                        "FROM alive_entries WHERE is_folder=0",
                ).use { rs ->
                    rs.next()
                    FileTotals(rs.getInt(1), rs.getLong(2), rs.getInt(3))
                }
        }
    }

/** The remote id of one alive file row that has reached the cloud, or null when there is none (an object key on S3). */
fun StateDatabase.anyAliveFileRemoteId(): String? =
    readForReport("anyAliveFileRemoteId") { c ->
        c.createStatement().use { stmt ->
            stmt
                .executeQuery("SELECT remote_id FROM alive_entries WHERE is_folder=0 AND remote_id IS NOT NULL AND pending_upload=0 LIMIT 1")
                .use { rs -> if (rs.next()) rs.getString(1) else null }
        }
    }

/** The first [limit] hydrated alive file rows in table order (every one when [limit] is null); at most [limit] objects. */
fun StateDatabase.hydratedFiles(limit: Int?): List<SyncEntry> =
    readForReport("hydratedFiles") { c ->
        c.prepareStatement("SELECT * FROM alive_entries WHERE is_folder=0 AND is_hydrated=1 LIMIT ?").use { stmt ->
            stmt.setInt(1, limit ?: -1)
            stmt.executeQuery().use { rs ->
                val row = AliveRow(rs)
                val found = mutableListOf<SyncEntry>()
                while (rs.next()) found += row.entry()
                found
            }
        }
    }

/**
 * The [limit] alive rows synced last, newest first (rows synced at the same instant in table order): what
 * `getAllEntries().sortedByDescending { it.lastSynced }.take(limit)` gives, from one pass of [StateDatabase.scanAliveRows]
 * that keeps at most [limit] rows. The order is the [java.time.Instant]'s, not the stored text's.
 */
fun StateDatabase.mostRecentlySynced(limit: Int): List<SyncEntry> {
    require(limit > 0)
    // Worst first: the oldest, and among equally old the one seen last.
    val worstFirst = compareBy<IndexedValue<SyncEntry>> { it.value.lastSynced }.thenByDescending { it.index }
    val kept = java.util.PriorityQueue(limit + 1, worstFirst)
    // A row replaced while the scan runs is visited twice (see [StateDatabase.scanAliveRows]): one path is kept once, newest copy.
    val keptByPath = HashMap<String, IndexedValue<SyncEntry>>()
    var seen = 0
    scanAliveRows { row ->
        val next = IndexedValue(seen++, row.entry())
        val prior = keptByPath[next.value.path]
        if (prior != null) {
            if (!next.value.lastSynced.isAfter(prior.value.lastSynced)) return@scanAliveRows
            kept.remove(prior)
        }
        kept += next
        keptByPath[next.value.path] = next
        if (kept.size > limit) keptByPath.remove(kept.poll().value.path)
    }
    return kept.sortedWith(worstFirst.reversed()).map { it.value }
}

/**
 * [StateDatabase.scanAliveRows] with each path visited once: a row replaced while the scan runs moves to the end of the table
 * and would be visited again, which a report that counts rows must not do. The first copy seen is the one visited.
 */
fun StateDatabase.scanAliveRowsOncePerPath(visit: (StateDatabase.AliveRow) -> Unit) {
    val visited = HashSet<String>()
    scanAliveRows { row -> if (visited.add(row.path)) visit(row) }
}

/**
 * One row written locally but not uploaded, as [writeUploadFailedPaths] reports it: the marks that say why the upload
 * did not happen ([nameBlock] from [StateDatabase.markNameBlocked], [uploadRefused] from
 * [StateDatabase.markUploadRefused], neither when the attempt only failed), plus the local baseline
 * [UploadRefusals.reason] matches a refusal's watermark against (gkrost/unidrive-cli#852).
 */
data class WriteUploadFailedRow(
    val path: String,
    val nameBlock: String?,
    val uploadRefused: String?,
    val localMtime: Long?,
    val localSize: Long?,
)

/**
 * Alive rows written locally but not uploaded ([StateDatabase.countWriteUploadFailed] counts them), capped at [limit]
 * for the doctor detail block, with the cause marks per row.
 */
fun StateDatabase.writeUploadFailedPaths(limit: Int): List<WriteUploadFailedRow> =
    readForReport("writeUploadFailedPaths") { c ->
        c
            .prepareStatement(
                "SELECT path, name_block, upload_refused, local_mtime, local_size " +
                    "FROM sync_entries WHERE status='EXISTS' " +
                    "AND pending_upload=1 AND last_error_at IS NOT NULL " +
                    "ORDER BY path LIMIT ?",
            ).use { stmt ->
                stmt.setInt(1, limit)
                val rs = stmt.executeQuery()
                val out = mutableListOf<WriteUploadFailedRow>()
                while (rs.next()) {
                    out +=
                        WriteUploadFailedRow(
                            path = rs.getString(1),
                            nameBlock = rs.getString(2),
                            uploadRefused = rs.getString(3),
                            localMtime = rs.getObject(4)?.let { (it as Number).toLong() },
                            localSize = rs.getObject(5)?.let { (it as Number).toLong() },
                        )
                }
                out
            }
    }

/**
 * gkrost/unidrive-cli#40: the alive rows whose download by their remote id answered "gone" and that no read or delivery has
 * healed since ([StateDatabase.setDownloadQuarantine]): the state view lists them, the cloud does not resolve them. Path
 * and the time of the failure, in path order, capped at [limit]. For `doctor`.
 */
fun StateDatabase.downloadQuarantinedPaths(limit: Int): List<Pair<String, String?>> =
    readForReport("downloadQuarantinedPaths") { c ->
        c
            .prepareStatement(
                "SELECT path, last_error_at FROM sync_entries WHERE status='EXISTS' AND download_quarantined=1 " +
                    "ORDER BY path LIMIT ?",
            ).use { stmt ->
                stmt.setInt(1, limit)
                val rs = stmt.executeQuery()
                val out = mutableListOf<Pair<String, String?>>()
                while (rs.next()) out += rs.getString(1) to rs.getString(2)
                out
            }
    }
