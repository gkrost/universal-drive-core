package org.krost.unidrive.sync

import java.sql.Connection
import java.sql.Statement

internal const val CREATE_XTRA_DIR_IDS_TABLE =
    """
    CREATE TABLE IF NOT EXISTS xtra_dir_ids (
        path   TEXT PRIMARY KEY,
        dir_id TEXT NOT NULL
    ) WITHOUT ROWID
    """

internal fun createXtraDirIdCacheTable(stmt: Statement) {
    stmt.executeUpdate(CREATE_XTRA_DIR_IDS_TABLE)
}

object XtraDirIdCacheStore {
    fun get(
        conn: Connection,
        path: String,
    ): String? =
        conn.prepareStatement("SELECT dir_id FROM xtra_dir_ids WHERE path = ?").use { stmt ->
            stmt.setString(1, normalizePath(path))
            stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
        }

    fun put(
        conn: Connection,
        path: String,
        dirId: String,
    ) {
        conn
            .prepareStatement("INSERT INTO xtra_dir_ids (path, dir_id) VALUES (?, ?) ON CONFLICT(path) DO UPDATE SET dir_id = excluded.dir_id")
            .use { stmt ->
                stmt.setString(1, normalizePath(path))
                stmt.setString(2, dirId)
                stmt.executeUpdate()
            }
    }

    fun loadAll(conn: Connection): Map<String, String> =
        conn.prepareStatement("SELECT path, dir_id FROM xtra_dir_ids").use { stmt ->
            stmt.executeQuery().use { rs ->
                buildMap {
                    while (rs.next()) put(rs.getString(1), rs.getString(2))
                }
            }
        }

    fun invalidateSubtree(
        conn: Connection,
        path: String,
    ): Int {
        val target = normalizePath(path)
        if (target == "/") {
            return conn.createStatement().use { it.executeUpdate("DELETE FROM xtra_dir_ids") }
        }
        return conn
            .prepareStatement("DELETE FROM xtra_dir_ids WHERE path = ? OR (path >= ? || '/' AND path < ? || '0')")
            .use { stmt ->
                stmt.setString(1, target)
                stmt.setString(2, target)
                stmt.setString(3, target)
                stmt.executeUpdate()
            }
    }

    fun renameSubtree(
        conn: Connection,
        oldPath: String,
        newPath: String,
    ): Int {
        val src = normalizePath(oldPath)
        val dst = normalizePath(newPath)
        if (src == dst) return 0
        val rows =
            conn
                .prepareStatement("SELECT path, dir_id FROM xtra_dir_ids WHERE path = ? OR (path >= ? || '/' AND path < ? || '0')")
                .use { stmt ->
                    stmt.setString(1, src)
                    stmt.setString(2, src)
                    stmt.setString(3, src)
                    stmt.executeQuery().use { rs ->
                        buildList {
                            while (rs.next()) add(rs.getString(1) to rs.getString(2))
                        }
                    }
                }
        if (rows.isEmpty()) return 0
        invalidateSubtree(conn, src)
        conn
            .prepareStatement("INSERT INTO xtra_dir_ids (path, dir_id) VALUES (?, ?) ON CONFLICT(path) DO UPDATE SET dir_id = excluded.dir_id")
            .use { stmt ->
                for ((p, id) in rows) {
                    val moved = if (p == src) dst else dst + p.removePrefix(src)
                    stmt.setString(1, moved)
                    stmt.setString(2, id)
                    stmt.addBatch()
                }
                stmt.executeBatch()
            }
        return rows.size
    }

    private fun normalizePath(raw: String): String {
        val trimmed = raw.trim().trimEnd('/')
        return if (trimmed.isEmpty()) "/" else if (trimmed.startsWith('/')) trimmed else "/$trimmed"
    }
}
