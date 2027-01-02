package org.krost.unidrive.sync

import java.sql.ResultSet
import java.sql.Statement

/** #1870: the never-uploaded rows whose create met another item. Keyed by the row's own id, which a rename keeps. */
internal fun createRefusedCreatesTable(stmt: Statement) {
    stmt.executeUpdate("CREATE TABLE IF NOT EXISTS refused_creates (row_id TEXT PRIMARY KEY, path TEXT NOT NULL, stamp TEXT)")
}

fun StateDatabase.pendingRowId(path: String): String? =
    readTable("pendingRowId") {
        it.query(
            "SELECT remote_id FROM sync_entries WHERE path=? AND status='EXISTS' AND pending_upload=1 AND is_folder=0",
            { s -> s.setString(1, PathNormalizer.nfc(path)) },
        ) { if (next()) getString(1) else null }
    }

/** Records that the create of the row [rowId] at [path], of the bytes [stamp] (`<mtime ms>|<size>`), was refused for an item not proved to be its own. */
fun StateDatabase.markCreateRefused(
    rowId: String,
    path: String,
    stamp: String?,
): Unit =
    withWriter("markCreateRefused") { c ->
        c.createStatement().use {
            it.executeUpdate(
                "DELETE FROM refused_creates WHERE NOT EXISTS " +
                    "(SELECT 1 FROM sync_entries e WHERE e.remote_id = refused_creates.row_id AND e.status='EXISTS' AND e.pending_upload=1)",
            )
        }
        c.prepareStatement(
            "INSERT OR REPLACE INTO refused_creates (row_id, path, stamp) " +
                "SELECT remote_id, ?, ? FROM sync_entries WHERE remote_id=? AND status='EXISTS' AND pending_upload=1",
        ).use {
            it.setString(1, PathNormalizer.nfc(path))
            it.setString(2, stamp)
            it.setString(3, rowId)
            it.executeUpdate()
        }
    }

/** Whether the never-uploaded file row at [path] carries the record of [markCreateRefused]. */
fun StateDatabase.createRefused(path: String): Boolean = refusedCreate("createRefused", path) { true } ?: false

/** The bytes whose create was refused under this very [path]; null once the row was renamed or its client asked again. */
fun StateDatabase.createRefusedStamp(path: String): String? =
    refusedCreate("createRefusedStamp", path) { getString("stamp").takeIf { getString("path") == PathNormalizer.nfc(path) } }

/** The client sends the row again, so the replay may too. That the create was refused stays on record. */
fun StateDatabase.forgetCreateRefusedStamp(path: String) {
    if (createRefusedStamp(path) == null) return
    withWriter("forgetCreateRefusedStamp") { c ->
        c.prepareStatement("UPDATE refused_creates SET stamp=NULL WHERE row_id IN (SELECT remote_id FROM sync_entries WHERE path=? AND status='EXISTS')").use {
            it.setString(1, PathNormalizer.nfc(path))
            it.executeUpdate()
        }
    }
}

private fun <T> StateDatabase.refusedCreate(
    method: String,
    path: String,
    of: ResultSet.() -> T?,
): T? =
    readTable(method) {
        it.query(
            "SELECT r.path, r.stamp FROM sync_entries e JOIN refused_creates r ON r.row_id = e.remote_id WHERE e.path=? AND e.status='EXISTS' AND e.pending_upload=1",
            { s -> s.setString(1, PathNormalizer.nfc(path)) },
        ) { if (next()) of() else null }
    }
