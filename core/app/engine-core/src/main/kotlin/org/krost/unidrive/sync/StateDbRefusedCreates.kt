package org.krost.unidrive.sync

import java.sql.Statement

/** #1870: the never-uploaded rows whose create met another item. Keyed by the row's own id, which a rename keeps. */
internal fun createRefusedCreatesTable(stmt: Statement) {
    stmt.executeUpdate("CREATE TABLE IF NOT EXISTS refused_creates (row_id TEXT PRIMARY KEY)")
}

/** The stored id of the never-uploaded file row at [path]; null for any other row. */
fun StateDatabase.pendingRowId(path: String): String? =
    readTable("pendingRowId") {
        it.query(
            "SELECT remote_id FROM sync_entries WHERE path=? AND status='EXISTS' AND pending_upload=1 AND is_folder=0",
            { s -> s.setString(1, PathNormalizer.nfc(path)) },
        ) { if (next()) getString(1) else null }
    }

/** Records that the create of the row [rowId] was refused for an item not proved to be its own. Drops stale records. */
fun StateDatabase.markCreateRefused(rowId: String): Unit =
    withWriter("markCreateRefused") { c ->
        c.createStatement().use {
            it.executeUpdate(
                "DELETE FROM refused_creates WHERE NOT EXISTS " +
                    "(SELECT 1 FROM sync_entries e WHERE e.remote_id = refused_creates.row_id AND e.status='EXISTS' AND e.pending_upload=1)",
            )
        }
        c.prepareStatement(
            "INSERT OR IGNORE INTO refused_creates (row_id) SELECT remote_id FROM sync_entries WHERE remote_id=? AND status='EXISTS' AND pending_upload=1",
        ).use {
            it.setString(1, rowId)
            it.executeUpdate()
        }
    }

/** Whether the never-uploaded file row at [path] carries the record of [markCreateRefused]. */
fun StateDatabase.createRefused(path: String): Boolean =
    readTable("createRefused") {
        it.query(
            "SELECT 1 FROM sync_entries e JOIN refused_creates r ON r.row_id = e.remote_id WHERE e.path=? AND e.status='EXISTS' AND e.pending_upload=1",
            { s -> s.setString(1, PathNormalizer.nfc(path)) },
        ) { next() }
    }
