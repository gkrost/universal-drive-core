package org.krost.unidrive.sync

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Statement
import java.sql.Types

enum class WriteAttemptState { OPEN, ACCEPTED, PUBLISHED, DETACHED }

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

internal fun ResultSet.all(): List<WriteAttempt> = rows { row() }

internal fun <T> ResultSet.rows(of: ResultSet.() -> T): List<T> = generateSequence { if (next()) of() else null }.toList()

internal inline fun <T> Connection.query(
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

internal fun Connection.saveAttemptRow(a: WriteAttempt) {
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

fun StateDatabase.saveWriteAttempt(a: WriteAttempt): Unit = withWriter("saveWriteAttempt") { it.saveAttemptRow(a) }

fun StateDatabase.deleteWriteAttempt(
    id: String,
    ifRev: Int? = null,
): Boolean = withWriter("deleteWriteAttempt") { it.delete(id, ifRev) }
