package org.krost.unidrive.sync

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Statement
import java.sql.Types

enum class WriteAttemptState { OPEN, ACCEPTED, PUBLISHED, DETACHED }

/** One begun write of an existing row: its staged file and how far it got (ipc-write-protocol.md 3.3). */
data class WriteAttempt(
    val id: String,
    val path: String,
    val remoteId: String?,
    val base: String?,
    val stage: String,
    val state: WriteAttemptState,
    val createdMs: Long,
    val changedMs: Long,
    val rev: Int = 1,
    val reason: String? = null,
    val fileKey: String? = null,
)

/** Why a detached attempt was never sent. */
object WriteAttemptReason {
    const val CONFLICT = "conflict"
    const val TARGET_GONE = "target_gone"
    const val UNCERTAIN = "uncertain"
    const val LEGACY = "legacy"
}

internal fun createWriteAttemptsTable(stmt: Statement) {
    stmt.executeUpdate(
        """
        CREATE TABLE IF NOT EXISTS write_attempts (
            attempt_id TEXT PRIMARY KEY,
            path       TEXT NOT NULL,
            remote_id  TEXT,
            base       TEXT,
            stage      TEXT NOT NULL,
            state      TEXT NOT NULL,
            created_ms INTEGER NOT NULL,
            changed_ms INTEGER NOT NULL,
            rev        INTEGER NOT NULL DEFAULT 1,
            reason     TEXT,
            file_key   TEXT
        )
    """,
    )
    stmt.executeUpdate("CREATE INDEX IF NOT EXISTS idx_write_attempts_stage ON write_attempts(stage)")
    stmt.executeUpdate("CREATE INDEX IF NOT EXISTS idx_write_attempts_state ON write_attempts(state)")
}

private const val COLUMNS = "attempt_id, path, remote_id, base, stage, state, created_ms, changed_ms, rev, reason, file_key"

private val COLUMNS_A = COLUMNS.split(", ").joinToString(", ") { "a.$it" }

// A published attempt is owed while its row still waits for that upload: its note stands, or the file was never uploaded.
private const val OWED = "EXISTS (SELECT 1 FROM sync_entries s WHERE s.path = a.path AND (s.edit_base IS NOT NULL OR s.pending_upload = 1))"

private fun ResultSet.row(): WriteAttempt =
    WriteAttempt(
        id = getString("attempt_id"),
        path = getString("path"),
        remoteId = getString("remote_id"),
        base = getString("base"),
        stage = getString("stage"),
        state = WriteAttemptState.valueOf(getString("state")),
        createdMs = getLong("created_ms"),
        changedMs = getLong("changed_ms"),
        rev = getInt("rev"),
        reason = getString("reason"),
        fileKey = getString("file_key"),
    )

private fun ResultSet.one(): WriteAttempt? = if (next()) row() else null

private fun ResultSet.all(): List<WriteAttempt> = rows { row() }

private fun <T> ResultSet.rows(of: ResultSet.() -> T): List<T> = generateSequence { if (next()) of() else null }.toList()

private inline fun <T> Connection.query(
    sql: String,
    bind: (PreparedStatement) -> Unit,
    body: ResultSet.() -> T,
): T =
    prepareStatement(sql).use { stmt ->
        bind(stmt)
        stmt.executeQuery().use(body)
    }

private fun Connection.insert(a: WriteAttempt) {
    prepareStatement("INSERT INTO write_attempts ($COLUMNS) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").use { stmt ->
        stmt.setString(1, a.id)
        stmt.setString(2, a.path)
        stmt.setString(3, a.remoteId)
        stmt.setString(4, a.base)
        stmt.setString(5, a.stage)
        stmt.setString(6, a.state.name)
        stmt.setLong(7, a.createdMs)
        stmt.setLong(8, a.changedMs)
        stmt.setInt(9, a.rev)
        stmt.setString(10, a.reason)
        stmt.setString(11, a.fileKey)
        stmt.executeUpdate()
    }
}

private fun Connection.save(a: WriteAttempt) {
    prepareStatement("UPDATE write_attempts SET path=?, remote_id=?, base=?, state=?, changed_ms=?, rev=?, reason=?, file_key=? WHERE attempt_id=?").use { stmt ->
        stmt.setString(1, a.path)
        stmt.setString(2, a.remoteId)
        stmt.setString(3, a.base)
        stmt.setString(4, a.state.name)
        stmt.setLong(5, a.changedMs)
        stmt.setInt(6, a.rev)
        stmt.setString(7, a.reason)
        stmt.setString(8, a.fileKey)
        stmt.setString(9, a.id)
        stmt.executeUpdate()
    }
}

private fun Connection.delete(
    id: String,
    ifRev: Int?,
): Boolean =
    prepareStatement("DELETE FROM write_attempts WHERE attempt_id=? AND (? IS NULL OR rev=?)").use { stmt ->
        stmt.setString(1, id)
        if (ifRev == null) stmt.setNull(2, Types.INTEGER) else stmt.setInt(2, ifRev)
        if (ifRev == null) stmt.setNull(3, Types.INTEGER) else stmt.setInt(3, ifRev)
        stmt.executeUpdate() == 1
    }

// A cloud file takes the base its accepted edit started from, only while the row is still that item.
private fun Connection.noteEdit(a: WriteAttempt): Boolean =
    a.remoteId == null ||
        prepareStatement("UPDATE sync_entries SET edit_base=? WHERE path=? AND status='EXISTS' AND is_folder=0 AND remote_id=?").use { stmt ->
            stmt.setString(1, a.base)
            stmt.setString(2, a.path)
            stmt.setString(3, a.remoteId)
            stmt.executeUpdate() == 1
        }

private const val LEGACY_EDITS_MOVED = "write_attempts_legacy_edits_moved"

fun StateDatabase.insertWriteAttempt(a: WriteAttempt): Unit = withWriter("insertWriteAttempt") { it.insert(a) }

fun StateDatabase.writeAttempt(id: String): WriteAttempt? =
    readTable("writeAttempt") { it.query("SELECT $COLUMNS FROM write_attempts WHERE attempt_id=?", { s -> s.setString(1, id) }) { one() } }

fun StateDatabase.writeAttemptAtStage(stage: String): WriteAttempt? =
    readTable("writeAttemptAtStage") { it.query("SELECT $COLUMNS FROM write_attempts WHERE stage=?", { s -> s.setString(1, stage) }) { one() } }

fun StateDatabase.writeAttempts(vararg states: WriteAttemptState): List<WriteAttempt> {
    if (states.isEmpty()) return emptyList()
    val marks = states.joinToString(",") { "?" }
    return readTable("writeAttempts") {
        it.query("SELECT $COLUMNS FROM write_attempts WHERE state IN ($marks) ORDER BY created_ms, attempt_id", { s -> states.forEachIndexed { i, st -> s.setString(i + 1, st.name) } }) { all() }
    }
}

fun StateDatabase.saveWriteAttempt(a: WriteAttempt): Unit = withWriter("saveWriteAttempt") { it.save(a) }

fun StateDatabase.deleteWriteAttempt(
    id: String,
    ifRev: Int? = null,
): Boolean = withWriter("deleteWriteAttempt") { it.delete(id, ifRev) }

/** The published attempts of [path] nobody holds any more, once their upload is through. */
fun StateDatabase.forgetPublishedWriteAttempts(path: String): Int =
    withWriter("forgetPublishedWriteAttempts") {
        it.prepareStatement("DELETE FROM write_attempts AS a WHERE a.path=? AND a.state=? AND NOT $OWED").use { stmt ->
            stmt.setString(1, path)
            stmt.setString(2, WriteAttemptState.PUBLISHED.name)
            stmt.executeUpdate()
        }
    }

/** The published attempts whose row still waits for their upload: what `uploads.attempts` lists as accepted. */
fun StateDatabase.publishedWriteAttempts(): List<WriteAttempt> =
    readTable("publishedWriteAttempts") {
        it.query("SELECT $COLUMNS_A FROM write_attempts a WHERE a.state=? AND $OWED ORDER BY a.created_ms, a.attempt_id", { s -> s.setString(1, WriteAttemptState.PUBLISHED.name) }) { all() }
    }

/** A begun write follows its row to [to], whatever remote id a move gives it; a detached one stays with its old name. */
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

/** The alive rows whose cache copy carried an edit noted before staged writes existed. */
fun StateDatabase.legacyEditedPaths(): List<String> =
    readTable("legacyEditedPaths") { it.query("SELECT path FROM sync_entries WHERE edit_base IS NOT NULL AND status='EXISTS' AND is_folder=0", {}) { rows { getString("path") } } }

fun StateDatabase.legacyEditsMoved(): Boolean = getSyncState(LEGACY_EDITS_MOVED) != null

fun StateDatabase.markLegacyEditsMoved() = setSyncState(LEGACY_EDITS_MOVED, "1")

/**
 * Records the acceptance of [a] in one transaction with the check that its row is the one it began on (the same remote
 * id) and still names the version [base] writes from. Null when the row refused it.
 */
fun StateDatabase.acceptWriteAttempt(
    a: WriteAttempt,
    base: String?,
): WriteAttempt? =
    withWriter("acceptWriteAttempt") { c ->
        val row = getEntry(a.path)
        val stale = row != null && row.remoteId != null && !base.isNullOrEmpty() && row.writeToken != null && !row.isBasedOn(base)
        if (row == null || row.isFolder || row.remoteId != a.remoteId || stale) {
            null
        } else {
            a.copy(state = WriteAttemptState.ACCEPTED, base = base, changedMs = System.currentTimeMillis(), rev = a.rev + 1).also { c.save(it) }
        }
    }

/** Ends the publication of accepted [a]: its row takes the base, while the row is still that item. The published attempt, or null when it is not. */
fun StateDatabase.landWriteAttempt(a: WriteAttempt): WriteAttempt? =
    withWriter("landWriteAttempt") { c ->
        val row = getEntry(a.path)
        if (row == null || row.isFolder || row.remoteId != a.remoteId || !c.noteEdit(a)) {
            null
        } else {
            a.copy(state = WriteAttemptState.PUBLISHED, changedMs = System.currentTimeMillis(), rev = a.rev + 1).also { c.save(it) }
        }
    }
