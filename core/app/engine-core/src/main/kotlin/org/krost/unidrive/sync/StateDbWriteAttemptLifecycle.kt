package org.krost.unidrive.sync

import java.sql.Connection
import java.sql.PreparedStatement
import org.krost.unidrive.sync.model.SyncEntry

private const val COLUMNS_A =
    "a.attempt_id, a.path, a.remote_id, a.base, a.stage, a.state, a.created_ms, a.changed_ms, a.rev, a.reason, a.file_key"

private const val LEGACY_EDITS_MOVED = "write_attempts_legacy_edits_moved"

private const val OWED =
    "EXISTS (SELECT 1 FROM sync_entries s WHERE s.path = a.path AND (s.edit_base IS NOT NULL OR s.pending_upload = 1))"


internal fun Connection.noteEdit(a: WriteAttempt): Boolean =
    a.remoteId == null ||
        prepareStatement("UPDATE sync_entries SET edit_base=? WHERE path=? AND status='EXISTS' AND is_folder=0 AND remote_id=?").use { stmt ->
            stmt.setString(1, a.base)
            stmt.setString(2, a.path)
            stmt.setString(3, a.remoteId)
            stmt.executeUpdate() == 1
        }


fun StateDatabase.forgetPublishedWriteAttempts(path: String): Int =
    withWriter("forgetPublishedWriteAttempts") {
        it.prepareStatement("DELETE FROM write_attempts AS a WHERE a.path=? AND a.state=? AND NOT $OWED").use { stmt ->
            stmt.setString(1, path)
            stmt.setString(2, WriteAttemptState.PUBLISHED.name)
            stmt.executeUpdate()
        }
    }

fun StateDatabase.publishedWriteAttempts(): List<WriteAttempt> =
    readTable("publishedWriteAttempts") {
        it.query("SELECT $COLUMNS_A FROM write_attempts a WHERE a.state=? AND $OWED ORDER BY a.created_ms, a.attempt_id", { s -> s.setString(1, WriteAttemptState.PUBLISHED.name) }) { all() }
    }

fun StateDatabase.repathWriteAttempts(
    from: String,
    to: String,
): Unit =
    withWriter("repathWriteAttempts") {
        it.prepareStatement("UPDATE write_attempts SET path=?, rev=rev+1, changed_ms=?, file_key=CASE WHEN state=? AND file_key IS NULL THEN ? ELSE file_key END WHERE path=? AND state<>?").use { stmt ->
            stmt.setString(1, to)
            stmt.setLong(2, System.currentTimeMillis())
            stmt.setString(3, WriteAttemptState.OPEN.name)
            stmt.setString(4, WRITE_ATTEMPT_RENAMED)
            stmt.setString(5, from)
            stmt.setString(6, WriteAttemptState.DETACHED.name)
            stmt.executeUpdate()
        }
    }

/** Marks an open attempt that followed a rename: its row's id may have changed with it. */
const val WRITE_ATTEMPT_RENAMED = "renamed"

fun StateDatabase.legacyEditedPaths(): List<String> =
    readTable("legacyEditedPaths") { it.query("SELECT path FROM sync_entries WHERE edit_base IS NOT NULL AND status='EXISTS' AND is_folder=0", {}) { rows { getString("path") } } }

fun StateDatabase.legacyEditsMoved(): Boolean = getSyncState(LEGACY_EDITS_MOVED) != null

fun StateDatabase.markLegacyEditsMoved() = setSyncState(LEGACY_EDITS_MOVED, "1")

fun StateDatabase.acceptWriteAttempt(
    a: WriteAttempt,
    base: String?,
): WriteAttempt? =
    withWriter("acceptWriteAttempt") { c ->
        val row = getEntry(a.path)?.takeIf { !it.isFolder && it.remoteId == a.remoteId }
        if (row == null || staleVersion(row, base)) {
            null
        } else {
            a.copy(state = WriteAttemptState.ACCEPTED, base = base, changedMs = System.currentTimeMillis(), rev = a.rev + 1).also { c.saveAttemptRow(it) }
        }
    }

private fun staleVersion(
    row: SyncEntry,
    base: String?,
): Boolean {
    if (base.isNullOrEmpty() || row.remoteId == null || row.writeToken == null) return false
    return !row.isBasedOn(base)
}


fun StateDatabase.landWriteAttempt(a: WriteAttempt): WriteAttempt? =
    withWriter("landWriteAttempt") { c ->
        val row = getEntry(a.path) ?: return@withWriter null
        if (row.isFolder || row.remoteId != a.remoteId || !c.noteEdit(a)) return@withWriter null
        a.copy(state = WriteAttemptState.PUBLISHED, changedMs = System.currentTimeMillis(), rev = a.rev + 1).also { c.saveAttemptRow(it) }
    }
