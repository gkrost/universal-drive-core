package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry
import java.time.Instant

private const val SCAN_COLUMNS =
    "path, remote_id, pending_upload, remote_hash, remote_size, remote_modified, local_mtime, local_size, is_folder, is_hydrated, local_hash"

/** #1715: every alive row by path, with only the columns a local scan judges by: to compare, never to write back. One statement, so one state of the table. */
fun StateDatabase.rowsForScan(): Map<String, SyncEntry> =
    readForReport("rowsForScan") { c ->
        c.createStatement().use { stmt ->
            stmt.executeQuery("SELECT $SCAN_COLUMNS FROM alive_entries").use { rs ->
                val rows = LinkedHashMap<String, SyncEntry>()
                while (rs.next()) {
                    val path = rs.getString(1)
                    rows[path] =
                        SyncEntry(
                            path = path,
                            remoteId = rs.getString(2).takeUnless { rs.getInt(3) == 1 },
                            remoteHash = rs.getString(4),
                            remoteSize = rs.getLong(5),
                            remoteModified = rs.getString(6)?.let { IsoInstants.parse(it) },
                            localMtime = rs.getLong(7).takeUnless { rs.wasNull() },
                            localSize = rs.getLong(8).takeUnless { rs.wasNull() },
                            isFolder = rs.getInt(9) == 1,
                            isPinned = false,
                            isHydrated = rs.getInt(10) == 1,
                            lastSynced = Instant.EPOCH,
                            localHash = rs.getString(11),
                        )
                }
                rows
            }
        }
    }

/** #1715: whether a row may need an action though neither side changed: yes also for some rows the reconciler skips, never no for one it acts on. */
fun StateDatabase.mayAwaitRecovery(): Boolean =
    readForReport("mayAwaitRecovery") { c ->
        c.createStatement().use { stmt ->
            stmt
                .executeQuery(
                    "SELECT EXISTS(SELECT 1 FROM alive_entries WHERE pending_local IS NOT NULL " +
                        "OR (is_folder=0 AND (is_hydrated=0 OR pending_upload=1 OR remote_id IS NULL)))",
                ).use { rs -> rs.next() && rs.getInt(1) == 1 }
        }
    }
