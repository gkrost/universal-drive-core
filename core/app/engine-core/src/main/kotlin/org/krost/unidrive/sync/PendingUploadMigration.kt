package org.krost.unidrive.sync

import org.krost.unidrive.io.LogPath
import java.sql.Connection

/**
 * Schema 5 migration adding `sync_entries.pending_upload` so pending rows are tracked
 * by column instead of the `local:<uuid>` primary-key prefix. Runs atomically in one transaction.
 */
internal object PendingUploadMigration {
    private const val COLUMN = "pending_upload"

    fun needed(conn: Connection): Boolean =
        conn.prepareStatement("SELECT 1 FROM pragma_table_info('sync_entries') WHERE name=?").use { stmt ->
            stmt.setString(1, COLUMN)
            !stmt.executeQuery().use { it.next() }
        }

    fun run(
        conn: Connection,
        stamp: () -> Unit,
    ) {
        conn.openTransaction()
        var committed = false
        try {
            conn.createStatement().use { stmt ->
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN $COLUMN INTEGER NOT NULL DEFAULT 0")
                stmt.executeUpdate("UPDATE sync_entries SET $COLUMN=1 WHERE remote_id GLOB '${PendingUploadKeys.GLOB}'")
                stmt.executeUpdate(
                    "CREATE INDEX IF NOT EXISTS idx_sync_entries_pending_upload ON sync_entries(path) " +
                        "WHERE status='EXISTS' AND $COLUMN=1",
                )
            }
            stamp()
            conn.commitTransaction()
            committed = true
        } finally {
            if (!committed) runCatching { conn.rollbackTransaction() }
        }
    }
}

/** Legacy `local:<uuid>` key shape for pre-schema-5 files only; schema 5+ uses `pending_upload`. */
object PendingUploadKeys {
    private const val HEX = "[0-9a-f]"
    const val PREFIX = "local:"
    val GLOB: String = PREFIX + listOf(8, 4, 4, 4, 12).joinToString("-") { n -> HEX.repeat(n) }
    private val SHAPE = Regex("local:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

    fun isMinted(key: String): Boolean = SHAPE.matches(key)

    val SCHEMA4_FALLBACK_SQL: String = "CASE WHEN remote_id GLOB '$GLOB' THEN 1 ELSE 0 END"
}

// Logs a warning (hashed path) and debug line (clear path) when an upsert evicts a tracked cloud row.
internal fun org.slf4j.Logger.warnRekeyed(
    path: String,
    incomingId: String?,
    evicted: Map<String, Boolean>,
) {
    for ((id, wasPending) in evicted) {
        if (!wasPending) {
            warn(rekeyWarning(path, incomingId, id))
            debug(rekeyWarning(path, incomingId, id, shownPath = path))
        }
    }
}

internal fun rekeyWarning(
    path: String,
    incomingId: String?,
    evictedId: String,
    shownPath: String = LogPath.of(path),
): String =
    if (incomingId == null) {
        "#401: a pending upload at path $shownPath evicted alive cloud row remote_id=$evictedId (the file that was tracked there is replaced by unsent bytes)"
    } else {
        "#401: upsert of path $shownPath evicted alive row remote_id=$evictedId (incoming remote_id=$incomingId) — " +
            "a tracked cloud item was re-keyed to a different remote id at the same path"
    }

internal fun org.slf4j.Logger.warnStalePendingCopy(path: String) {
    warn("#1000: refused the upsert of a pending row at path ${LogPath.of(path)}: a cloud row with the same local bytes is already there (a copy read before its upload completed)")
    debug("#1000: refused the upsert of a pending row at path $path: a cloud row with the same local bytes is already there (a copy read before its upload completed)")
}

internal fun org.slf4j.Logger.errorKeyCollision(
    path: String,
    key: String,
) {
    error("#845: refused the upsert of path ${LogPath.of(path)}: its cloud id equals the key of a pending upload ($key); the pending row is kept")
    debug("#845: refused the upsert of path $path: its cloud id equals the key of a pending upload ($key); the pending row is kept")
}
