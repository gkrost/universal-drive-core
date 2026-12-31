package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.SQLException
import java.sql.Statement
import java.time.Instant

/**
 * The staged rows of a resumable scan and its checkpoint, in a file of their own next to `state.db`
 * ([StateDatabase.SCAN_STAGING_FILE_NAME]) with its own connection and lock: a whole drive's listing is then written and
 * read without holding the database's monitor, and leaves no free pages in the main file.
 *
 * The checkpoint (`scan_meta`) lives here too, so a page and its marker commit together. The delta cursor and
 * `last_full_scan` do not commit with them and can move while a checkpoint is left here, which
 * [StateDatabase.getActiveScan] checks for.
 *
 * The data can be thrown away (a scan without a checkpoint starts again), so the file runs in WAL with
 * `synchronous=NORMAL`. Opened at first use: most `state.db` handles never touch a scan. A read-only handle reads the
 * file if there is one. [file] null: in memory.
 */
@Suppress("TooManyFunctions") // the one connection of the staging file: every statement goes through its lock
internal class ScanStaging(
    private val file: Path?,
    private val connector: StateDatabaseConnector,
    private val readOnly: Boolean,
) {
    private var conn: Connection? = null

    // The prepared statements of the per-page calls. Guarded by this object's monitor, like the connection.
    private val statements = StatementCache(STATEMENT_CACHE_LIMIT)

    // Test seam: fired after each commit of this file.
    internal var commitHook: (() -> Unit)? = null

    /**
     * Opens the file now. The open can pause between its tries ([openWritableRetrying]), so a caller about to hold the
     * database's monitor for a [clearAll] calls this first.
     */
    fun warmUp() {
        connection()
    }

    // Null when there is nothing to read: a read-only handle and no file.
    @Synchronized
    private fun connection(): Connection? {
        conn?.let { if (!it.isClosed) return it }
        if (readOnly) {
            if (file == null || !Files.exists(file)) return null
            val c = connector.openReadOnly(file)
            c.autoCommit = true
            val compatible = c.createStatement().use(::hasVersionColumn)
            if (!compatible) {
                c.close()
                return null
            }
            conn = c
            return c
        }
        val c = openWritableRetrying()
        conn = c
        return c
    }

    // On Windows the first opens after a process died with the file open fail (SQLITE_IOERR_TRUNCATE until the dead
    // process's mapping of the -shm file is gone; seen: an open some 10 ms later failed too, one a second later did not).
    // After a few tries the file is given up: its content only spares a scan.
    private fun openWritableRetrying(): Connection {
        var last: java.sql.SQLException? = null
        for (pause in OPEN_RETRY_PAUSES_MS) {
            if (pause > 0) Thread.sleep(pause)
            try {
                return openWritable()
            } catch (e: java.sql.SQLException) {
                log.info("Opening {} failed ({})", file, e.message)
                last = e
            }
        }
        log.warn("Opening {} keeps failing ({}); discarding the staged scan, which starts again", file?.let { LogPath.of(it) }, last?.javaClass?.simpleName)
        log.debug("Opening {} keeps failing ({}); discarding the staged scan, which starts again", file, last?.message)
        file?.let { f -> for (name in StateDatabase.stagingFileNames()) runCatching { Files.deleteIfExists(f.resolveSibling(name)) } }
        return openWritable()
    }

    private fun openWritable(): Connection {
        val c = SqliteConnections.open(connector, file, SETTINGS, log)
        var ready = false
        try {
            c.createStatement().use { stmt -> createSchema(stmt) }
            restrictFiles()
            ready = true
        } finally {
            if (!ready) runCatching { c.close() }
        }
        return c
    }

    // The listing is the current user's only, like state.db. Here the file, the WAL and its index all exist (a checkpoint
    // only truncates the WAL, and the next open recreates them). Best effort through the connector (none on Android); the
    // profile folder is restricted at engine start.
    private fun restrictFiles() {
        val f = file ?: return
        SqliteConnections.restrictSidecars(connector, f, includeMainFile = true, log = log)
    }

    private fun createSchema(stmt: Statement) {
        stmt.executeUpdate(
            """
            CREATE TABLE IF NOT EXISTS scan_staging (
                scan_id     TEXT NOT NULL,
                remote_id   TEXT NOT NULL,
                parent_uuid TEXT,
                plain_name  TEXT NOT NULL,
                is_folder   INTEGER NOT NULL DEFAULT 0,
                size        INTEGER NOT NULL DEFAULT 0,
                modified    TEXT,
                remote_hash TEXT,
                remote_version TEXT,
                reconciled  INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (scan_id, remote_id)
            )
            """,
        )
        val hasVersion = hasVersionColumn(stmt)
        stmt.executeUpdate("CREATE TABLE IF NOT EXISTS scan_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        if (!hasVersion) {
            val c = stmt.connection
            openStagingTransaction(c)
            var committed = false
            try {
                stmt.executeUpdate("ALTER TABLE scan_staging ADD COLUMN remote_version TEXT")
                // Old pages cannot distinguish an opaque ETag from a content hash or restore the write token.
                // Discard the checkpoint together with its pages so the next scan starts from the beginning.
                stmt.executeUpdate("DELETE FROM scan_staging")
                stmt.executeUpdate("DELETE FROM scan_meta")
                c.commit()
                committed = true
            } finally {
                if (!committed) runCatching { c.rollback() }
                c.autoCommit = true
            }
        }
    }

    private fun hasVersionColumn(stmt: Statement): Boolean =
        stmt.executeQuery("PRAGMA table_info(scan_staging)").use { rs ->
            var found = false
            while (rs.next()) if (rs.getString("name") == "remote_version") found = true
            found
        }

    private fun writable(): Connection = connection() ?: error("the scan staging of a read-only state database cannot be written")

    // Runs [body] in one transaction of this file, with the monitor held; anything [body] throws rolls it back.
    @Synchronized
    private fun <T> transaction(body: (Connection) -> T): T {
        val c = writable()
        openStagingTransaction(c)
        var committed = false
        try {
            val result = body(c)
            c.commit()
            committed = true
            return result
        } finally {
            if (!committed) runCatching { c.rollback() }
            c.autoCommit = true
            if (committed) commitHook?.invoke()
        }
    }

    /**
     * The BEGIN of a staging transaction: a busy BEGIN is retried ([retryOnSqliteBusy]; a foreign handle on Windows can
     * answer busy), and a failed one puts autoCommit back. sqlite-jdbc flips the flag before it runs BEGIN, so a flag
     * left false would make every later transaction run statement by statement, with rollbacks undoing nothing.
     */
    private fun openStagingTransaction(c: Connection) {
        retryOnSqliteBusy {
            try {
                c.autoCommit = false
            } catch (e: SQLException) {
                runCatching { c.autoCommit = true }
                throw e
            }
        }
    }

    @Synchronized
    fun meta(key: String): String? {
        val c = connection() ?: return null
        return cached(c, GET_META_SQL) { stmt ->
            stmt.setString(1, key)
            stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
        }
    }

    /** The checkpoint as one read: every key of `scan_meta`. */
    @Synchronized
    fun checkpoint(): Map<String, String> {
        val c = connection() ?: return emptyMap()
        return c.createStatement().use { stmt ->
            stmt.executeQuery("SELECT key, value FROM scan_meta").use { rs ->
                buildMap { while (rs.next()) put(rs.getString(1), rs.getString(2)) }
            }
        }
    }

    @Synchronized
    fun setMeta(
        key: String,
        value: String,
    ) {
        setMeta(writable(), key, value)
    }

    private fun setMeta(
        c: Connection,
        key: String,
        value: String,
    ) {
        cached(c, SET_META_SQL) { stmt ->
            stmt.setString(1, key)
            stmt.setString(2, value)
            stmt.executeUpdate()
        }
    }

    private fun clearMeta(
        c: Connection,
        key: String,
    ) {
        c.prepareStatement("DELETE FROM scan_meta WHERE key=?").use { stmt ->
            stmt.setString(1, key)
            stmt.executeUpdate()
        }
    }

    /**
     * Starts the checkpoint of [scanId]. With no checkpoint, the staged rows are dead (a chunked clear that stopped
     * half-way, or a replaced checkpoint) and go; left in place they would also force every later clear onto the chunked
     * path. A current checkpoint's scan may still be running, so its rows stay until a begin that finds none.
     */
    fun begin(
        scanId: String,
        initialMarker: String?,
    ) {
        transaction { c ->
            if (meta(StateDatabase.SCAN_IN_PROGRESS_ID) == null) {
                c.createStatement().use { it.executeUpdate("DELETE FROM scan_staging") }
            }
            setMeta(c, StateDatabase.SCAN_IN_PROGRESS_ID, scanId)
            setMeta(c, StateDatabase.SCAN_IN_PROGRESS_STARTED_AT, Instant.now().toString())
            // Without this the replaced scan's older last-page stamp would judge the new scan stale.
            clearMeta(c, StateDatabase.SCAN_IN_PROGRESS_LAST_PROGRESS_AT)
            if (initialMarker != null) {
                setMeta(c, StateDatabase.SCAN_IN_PROGRESS_MARKER, initialMarker)
            } else {
                clearMeta(c, StateDatabase.SCAN_IN_PROGRESS_MARKER)
            }
        }
        // A dead scan's rows went just now: its space goes with them.
        reclaimSpace()
    }

    /**
     * The rows of one page and the marker after it, in one transaction, with the last-progress stamp that
     * [StateDatabase.getActiveScan] measures staleness from, so a scan that keeps paging is never judged stale.
     */
    fun persistPage(
        scanId: String,
        items: List<CloudItem>,
        marker: String,
    ) {
        transaction { c ->
            for (item in items) {
                cached(c, UPSERT_STAGED_ITEM_SQL) { stmt ->
                    stmt.setString(1, scanId)
                    stmt.setString(2, item.id)
                    stmt.setString(3, item.parentId)
                    stmt.setString(4, item.name)
                    stmt.setInt(5, if (item.isFolder) 1 else 0)
                    stmt.setLong(6, item.size)
                    stmt.setString(7, item.modified?.toString())
                    stmt.setString(8, item.hash)
                    stmt.setString(9, item.version)
                    stmt.executeUpdate()
                }
            }
            setMeta(c, StateDatabase.SCAN_IN_PROGRESS_MARKER, marker)
            setMeta(c, StateDatabase.SCAN_IN_PROGRESS_LAST_PROGRESS_AT, Instant.now().toString())
        }
    }

    /** The staged rows of [scanId] in id order; only those of the given [reconciled] state unless it is null. */
    @Synchronized
    fun load(
        scanId: String,
        reconciled: Boolean?,
    ): List<CloudItem> {
        val c = connection() ?: return emptyList()
        val sql =
            "SELECT * FROM scan_staging " +
                "WHERE scan_id = ?" + (if (reconciled == null) "" else " AND reconciled = ?") + " ORDER BY remote_id"
        return c.prepareStatement(sql).use { stmt ->
            stmt.setString(1, scanId)
            if (reconciled != null) stmt.setInt(2, if (reconciled) 1 else 0)
            stmt.executeQuery().use { rs -> rs.stagedItems() }
        }
    }

    /**
     * Up to [limit] staged rows of [scanId] (all reconciled states) whose id sorts after [afterId], in id order, so a
     * reader never holds the whole scan; a page shorter than [limit] is the last. With [upToRowid] only rows stored at or
     * before that [highWater] mark: a row staged later is left out, none that was there.
     */
    @Synchronized
    fun loadPage(
        scanId: String,
        afterId: String?,
        limit: Int,
        upToRowid: Long? = null,
    ): List<CloudItem> {
        val c = connection() ?: return emptyList()
        val sql =
            "SELECT * FROM scan_staging WHERE scan_id = ?" + (if (afterId == null) "" else " AND remote_id > ?") +
                (if (upToRowid == null) "" else " AND rowid <= ?") + " ORDER BY remote_id LIMIT ?"
        return c.prepareStatement(sql).use { stmt ->
            stmt.setString(1, scanId)
            var next = 2
            if (afterId != null) stmt.setString(next++, afterId)
            if (upToRowid != null) stmt.setLong(next++, upToRowid)
            stmt.setInt(next, limit)
            stmt.executeQuery().use { rs -> rs.stagedItems() }
        }
    }

    /**
     * The largest rowid stored so far, 0 for an empty staging. A row staged again keeps its rowid (see the upsert), a
     * new one gets a larger one.
     */
    @Synchronized
    fun highWater(): Long {
        val c = connection() ?: return 0L
        return c.createStatement().use { stmt ->
            stmt.executeQuery("SELECT COALESCE(MAX(rowid), 0) FROM scan_staging").use { rs ->
                rs.next()
                rs.getLong(1)
            }
        }
    }

    private fun java.sql.ResultSet.stagedItems(): List<CloudItem> {
        val items = mutableListOf<CloudItem>()
        val columns = metaData
        val hasVersion = (1..columns.columnCount).any { columns.getColumnName(it) == "remote_version" }
        while (next()) {
            val name = getString("plain_name")
            items.add(
                CloudItem(
                    id = getString("remote_id"),
                    name = name,
                    // Placeholder path: the provider rewrites it once it has the folder graph.
                    path = "/$name",
                    size = getLong("size"),
                    isFolder = getInt("is_folder") == 1,
                    modified = getString("modified")?.let { Instant.parse(it) },
                    created = null,
                    hash = getString("remote_hash"),
                    mimeType = null,
                    parentId = getString("parent_uuid"),
                    version = if (hasVersion) getString("remote_version") else null,
                ),
            )
        }
        return items
    }

    @Synchronized
    fun markReconciled(
        scanId: String,
        remoteIds: Collection<String>,
    ) {
        if (remoteIds.isEmpty()) return
        val placeholders = remoteIds.joinToString(",") { "?" }
        writable().prepareStatement("UPDATE scan_staging SET reconciled = 1 WHERE scan_id = ? AND remote_id IN ($placeholders)").use { stmt ->
            stmt.setString(1, scanId)
            remoteIds.forEachIndexed { idx, id -> stmt.setString(idx + 2, id) }
            stmt.executeUpdate()
        }
    }

    /**
     * Drops the staged rows of [scanId] and its checkpoint if that scan is still current. Not synchronized as a whole, so
     * the lock is free between the steps:
     * - When the table holds only this scan's rows (the normal case), one DELETE without WHERE empties it, together with
     *   the checkpoint in one transaction.
     * - Otherwise this scan's checkpoint goes first (a crash then leaves rows no checkpoint points to, which is
     *   harmless; the reverse order would resume from a marker without its rows), then the rows in chunks of
     *   [chunkRows], one transaction each, with [gap] between them.
     */
    fun clear(
        scanId: String,
        chunkRows: Int,
        gap: () -> Unit,
    ) {
        if (connection() == null) return
        val emptied =
            transaction { c ->
                val onlyThisScan = holdsOnly(c, scanId)
                if (onlyThisScan) c.createStatement().use { it.executeUpdate("DELETE FROM scan_staging") }
                // Another scan may have replaced this checkpoint meanwhile: its rows and marker must stay a pair.
                if (meta(StateDatabase.SCAN_IN_PROGRESS_ID) == scanId) {
                    for (key in StateDatabase.SCAN_CHECKPOINT_KEYS) clearMeta(c, key)
                }
                onlyThisScan
            }
        if (emptied) {
            reclaimSpace()
            return
        }
        while (true) {
            val removed =
                transaction { c ->
                    c
                        .prepareStatement(
                            "DELETE FROM scan_staging WHERE rowid IN (SELECT rowid FROM scan_staging WHERE scan_id=? LIMIT ?)",
                        ).use { stmt ->
                            stmt.setString(1, scanId)
                            stmt.setInt(2, chunkRows)
                            stmt.executeUpdate()
                        }
                }
            if (removed < chunkRows) {
                reclaimSpace()
                return
            }
            gap()
        }
    }

    /**
     * Every staged row and the checkpoint, in one transaction. [reclaim] false leaves the rewrite to a caller that holds
     * the main database's monitor: it calls [reclaimSpace] once it let go, so no disk sync runs under it.
     */
    fun clearAll(reclaim: Boolean = true) {
        if (connection() == null) return
        transaction { c ->
            c.createStatement().use { stmt ->
                stmt.executeUpdate("DELETE FROM scan_staging")
                stmt.executeUpdate("DELETE FROM scan_meta")
            }
        }
        if (reclaim) reclaimSpace()
    }

    /** What [reclaimSpace] asks for the disk space of a rewrite; a test seam. */
    @Volatile
    internal var rewriteRoom = RewriteRoom()

    /**
     * Rewrites the file (`VACUUM`) when at least [MIN_RECLAIM_BYTES] of it are free pages and more than a quarter of all
     * pages, or it would keep the size of the largest listing for ever. Called where rows go (a scan's end, [clearAll],
     * [begin] over a dead scan). Skipped when the disk has too little space for the rewrite ([RewriteRoom]) or that
     * cannot be told. Best effort: a failure leaves the file as it was. Returns whether it was rewritten.
     */
    @Synchronized
    internal fun reclaimSpace(): Boolean {
        val f = file ?: return false
        val c = conn?.takeIf { !it.isClosed && !readOnly } ?: return false
        return try {
            c.createStatement().use { stmt ->
                fun pragma(name: String) = stmt.executeQuery("PRAGMA $name").use { it.next(); it.getLong(1) }
                val pages = pragma("page_count")
                val free = pragma("freelist_count")
                val pageSize = pragma("page_size")
                if (pages == 0L || free * pageSize < MIN_RECLAIM_BYTES || free <= pages * RECLAIM_FREE_SHARE) return@use false
                val wal = f.resolveSibling("${f.fileName}-wal")
                val logical = pages * pageSize + sizeOrZero(wal)
                val room = rewriteRoom.check(f, logical, (pages - free) * pageSize)
                if (room != true) {
                    log.info("{} has {} of {} pages free, but {}", f, free, pages, if (room == null) "its disk space cannot be read" else "the disk has too little space to rewrite it")
                    return@use false
                }
                val started = System.nanoTime()
                statements.clear()
                stmt.execute("VACUUM")
                stmt.executeQuery("PRAGMA wal_checkpoint(TRUNCATE)").use { it.next() }
                log.info(
                    "Rewrote {} ({} of {} pages were free): {} MB now, in {} ms",
                    f,
                    free,
                    pages,
                    sizeOrZero(f) / 1_048_576,
                    (System.nanoTime() - started) / 1_000_000,
                )
                true
            }
        } catch (e: java.sql.SQLException) {
            log.warn("Rewriting {} failed ({}); it stays as it was", LogPath.of(f), e.javaClass.simpleName)
            log.debug("Rewriting {} failed ({}); it stays as it was", f, e.message)
            false
        }
    }

    // A file that is gone (a WAL the checkpoint removed) or cannot be read counts as empty.
    private fun sizeOrZero(f: Path): Long = runCatching { if (Files.exists(f)) Files.size(f) else 0L }.getOrDefault(0L)

    // Whether scan_staging holds no row of another scan: min and max of the key's leading column are two seeks.
    private fun holdsOnly(
        c: Connection,
        scanId: String,
    ): Boolean =
        c.createStatement().use { stmt ->
            stmt.executeQuery("SELECT min(scan_id), max(scan_id) FROM scan_staging").use { rs ->
                rs.next()
                val lowest = rs.getString(1)
                lowest == null || (lowest == scanId && rs.getString(2) == scanId)
            }
        }

    @Synchronized
    fun close() {
        statements.clear()
        conn?.takeIf { !it.isClosed }?.close()
        conn = null
    }

    // The cached statement for [sql] (see StateDatabase.cached); call it with the monitor held.
    private inline fun <R> cached(
        c: Connection,
        sql: String,
        body: (java.sql.PreparedStatement) -> R,
    ): R {
        val statement = statements.take(sql) ?: c.prepareStatement(sql)
        var done = false
        try {
            statement.clearParameters()
            val result = body(statement)
            done = true
            return result
        } finally {
            if (done) statements.give(sql, statement) else statements.discard(statement)
        }
    }

    companion object {
        private val log = LoggerFactory.getLogger(ScanStaging::class.java)

        // The data can be thrown away (a scan that finds no checkpoint starts again): synchronous=NORMAL.
        private val SETTINGS =
            SqliteConnections.Settings(
                synchronous = SqliteConnections.Synchronous.NORMAL,
                cacheKib = SqliteConnections.PAGE_CACHE_KIB,
            )

        private const val STATEMENT_CACHE_LIMIT = 8

        // [reclaimSpace]: free space worth a rewrite, and the share of the pages that must be free.
        private const val MIN_RECLAIM_BYTES = 1L shl 20
        private const val RECLAIM_FREE_SHARE = 0.25

        // The pause before each try to open the file (see [openWritableRetrying]): about 1.7 s in all before it is given up.
        private val OPEN_RETRY_PAUSES_MS = longArrayOf(0, 200, 500, 1_000)

        private const val GET_META_SQL = "SELECT value FROM scan_meta WHERE key = ?"
        private const val SET_META_SQL = "INSERT OR REPLACE INTO scan_meta (key, value) VALUES (?, ?)"
        // An update in place, not INSERT OR REPLACE: a row staged again keeps its rowid, which keeps it inside the
        // high-water mark of the resumed rows ([highWater]). A replaced row starts unreconciled.
        private const val UPSERT_STAGED_ITEM_SQL =
            "INSERT INTO scan_staging " +
                "(scan_id, remote_id, parent_uuid, plain_name, is_folder, size, modified, remote_hash, remote_version) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) " +
                "ON CONFLICT(scan_id, remote_id) DO UPDATE SET parent_uuid = excluded.parent_uuid, " +
                "plain_name = excluded.plain_name, is_folder = excluded.is_folder, size = excluded.size, " +
                "modified = excluded.modified, remote_hash = excluded.remote_hash, " +
                "remote_version = excluded.remote_version, reconciled = 0"
    }
}
