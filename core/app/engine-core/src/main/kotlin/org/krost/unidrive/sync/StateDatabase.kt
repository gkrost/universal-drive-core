package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.EntryStatus
import org.krost.unidrive.sync.model.RenameIntent
import org.krost.unidrive.sync.model.ReplaceIntent
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.util.UUID

/**
 * Persistence layer for sync state.
 *
 * Schema invariants ([createTables], [Recovery]):
 * - `remote_id` is the PK (provider ID, or `local:<uuid4>` for pending uploads).
 * - `path` is unique only among `status='EXISTS'` rows.
 * - `parent_uuid` is unindexed/no FK; NULL = drive root.
 * - All methods on [StateDatabase] query `alive_entries` (`EXISTS` only); tombstones
 *   (`TRASHED` / `DELETED`) are reachable only through [recovery].
 * - `TRASHED` vs `DELETED` records which side noticed, not whether provider trash can recover bytes.
 */
class StateDatabase(
    private val dbPath: Path,
    // In-memory shadow (`--reset --dry-run`); [dbPath] only names where the real DB lives.
    internal val inMemory: Boolean = false,
    // Throwaway on-disk copy from [snapshotOf]; close() deletes it.
    private val disposableFile: Path? = null,
    // Open SQLite mode=ro: no mkdir/migration/writes; missing or outdated schema fails.
    private val readOnly: Boolean = false,
    internal val connector: StateDatabaseConnector = JdbcStateDatabaseConnector,
    private val busyTimeoutMs: Int = SqliteConnections.BUSY_TIMEOUT_MS,
) {
    /** True for an in-memory shadow or snapshot copy that can be discarded. */
    val isDisposable: Boolean get() = inMemory || disposableFile != null
    internal val isWritable: Boolean get() = !readOnly

    val file: Path get() = dbPath

    private var _conn: Connection? = null
    private var openedSchemaCookie: Long? = null
    internal val conn: Connection
        get() = _conn ?: error("StateDatabase not initialized — call initialize() first")

    // Owner of the open manual batch ([beginBatch]). SQLite has one transaction per connection; guarded by monitor
    // (also read lock-free by [read] to test `=== currentThread()`).
    @Volatile internal var batchOwner: Thread? = null
        private set

    // True when a foreign write closed the open batch's transaction; its owner reopens one on its next write.
    private var batchSuspended: Boolean = false

    // Alive row count guarded by monitor; writes adjust via [countAlive] or reset to [ALIVE_COUNT_UNKNOWN].
    internal var aliveCount: Int = ALIVE_COUNT_UNKNOWN
    internal val deadRows = DeadRowCount()
    internal val committedRows = CommittedRows({ readers != null }) { openReader() }

    // SQLite `data_version` when [aliveCount] was last counted; changes only on another connection's commit.
    internal var aliveCountVersion: Long = 0

    private var aliveCountAtTransactionStart: Int = ALIVE_COUNT_UNKNOWN

    private var aliveCountVersionAtTransactionStart: Long = 0

    internal var tableCounts: Int = 0
        private set

    // Test seam (public for :app:sync): fired after a top-level [batch] commits.
    var batchCommitHook: (() -> Unit)? = null

    // Test seam (public for :app:sync): real commits ended by [commitBatch].
    @Volatile
    var manualBatchCommits: Long = 0
        private set

    // Gap between chunks lets queued readers acquire the unfair monitor.
    internal var scanClearChunkGap: () -> Unit = { Thread.yield() }

    internal val scanStaging =
        ScanStaging(if (inMemory) null else dbPath.resolveSibling(SCAN_STAGING_FILE_NAME), connector, readOnly)

    internal var renameChunkGap: () -> Unit = { Thread.yield() }

    internal var aliveScanChunkGap: () -> Unit = { Thread.yield() }

    val recovery: Recovery = Recovery()

    internal val holds = MonitorHolds()

    internal val uploadHandleBook = UploadHandleBook(this)

    private val statements = StatementCache(STATEMENT_CACHE_LIMIT)

    // Read-only WAL pool for threads without an open batch (see [read]); set/cleared under monitor.
    @Volatile private var readers: ReaderPool? = null

    private val borrowedReader = ThreadLocal<CachingConnection?>()

    internal var readerPoolSize: Int = READER_CONNECTIONS

    internal fun cachedStatementCount(): Int = synchronized(this) { statements.size }

    internal fun pragma(name: String): String =
        synchronized(this) {
            conn.createStatement().use { stmt -> stmt.executeQuery("PRAGMA $name").use { rs -> rs.next(); rs.getString(1) } }
        }

    private inline fun <T> locked(
        method: String,
        body: () -> T,
    ): T {
        val outermost = !Thread.holdsLock(this)
        val requested = if (outermost) System.nanoTime() else 0L
        var acquired = 0L
        var released = 0L
        try {
            synchronized(this) {
                if (outermost) acquired = System.nanoTime()
                try {
                    return body()
                } finally {
                    if (outermost) { publishCommittedRows(); released = System.nanoTime() } // after a write, out of a transaction
                }
            }
        } finally {
            if (outermost) holds.record(method, acquired - requested, released - acquired)
        }
    }

    // Call with monitor held; [body] must close result sets before returning (open cursors block commits).
    private inline fun <R> cached(
        sql: String,
        body: (PreparedStatement) -> R,
    ): R = writerConnection().cached(sql, body)

    private fun writerConnection() = CachingConnection(conn, statements)

    // Uses a pooled reader unless holding the monitor or owning a batch (so callers see their own writes);
    // nested reads reuse the thread's borrowed reader.
    private inline fun <T> read(
        method: String,
        body: (CachingConnection) -> T,
    ): T {
        val pool = readers?.takeUnless { Thread.holdsLock(this) || batchOwner === Thread.currentThread() }
        val nested = borrowedReader.get()
        val outermost = pool != null && nested == null
        val requested = if (outermost) System.nanoTime() else 0L
        // A pool closing concurrently lends nothing; fall back to the writer.
        val reader = if (pool == null) null else nested ?: pool.borrow()
        if (reader == null) return locked(method) { body(writerConnection()) }
        val acquired = if (outermost) System.nanoTime() else 0L
        if (outermost) borrowedReader.set(reader)
        try {
            return body(reader)
        } finally {
            if (outermost) {
                borrowedReader.remove()
                val released = System.nanoTime()
                pool.giveBack(reader)
                holds.record(method, acquired - requested, released - acquired, reader = true)
            }
        }
    }

    fun initialize() {
        try {
            openAndBootstrap()
        } catch (e: SQLException) {
            // A damaged file is its own failure: neither an older schema nor a locked file.
            if (!inMemory && StateDbCorruptException.isCorruption(e)) throw StateDbCorruptException(dbPath, e)
            throw e
        }
    }

    private fun openAndBootstrap() {
        // The writable open pauses between its tries (see [openWritable]), so it runs before the monitor is taken.
        var fresh: Connection? = null
        if (!readOnly) {
            if (!inMemory) Files.createDirectories(dbPath.parent)
            fresh = openWritable()
        }
        try {
            locked("initialize") {
                closeReaders()
                statements.clear()
                scanStaging.close()
                _conn?.takeIf { !it.isClosed }?.close()
                batchOwner = null
                batchSuspended = false
                forgetAliveCount()
                if (readOnly) {
                    initializeReadOnly()
                    return
                }
                _conn = fresh
                fresh = null // adopted: [_conn] closes it from here on
                openedSchemaCookie = StateDbSchemaCheck.schemaCookie(conn) // a DDL-only migration changes no row: close() sees the cookie move
                try {
                    bootstrapSchema()
                    if (!isDisposable) restrictSidecars()
                    // The one scan: from here on the writes keep the number (a read-only handle counts at its first ask).
                    recountAlive(dataVersion()); deadEntryCount() // and the tombstones, so a publish after a write counts nothing
                    readers = readerPoolFor()
                } catch (e: Throwable) {
                    // A refused open must not leak the connection it opened.
                    runCatching { _conn?.close() }
                    _conn = null
                    throw e
                }
            }
        } finally {
            // Opened but never adopted (a step before the adoption threw): do not leak it.
            fresh?.let { runCatching { it.close() } }
        }
    }

    // Windows: after a process dies with the WAL open, early statements fail with SQLITE_IOERR_TRUNCATE until its -shm
    // mapping clears (~200 ms), so retry before failing.
    private fun openWritable(): Connection {
        var failure: SQLException? = null
        for (pause in OPEN_RETRY_PAUSES_MS) {
            if (pause > 0) Thread.sleep(pause)
            val c = connector.open(if (inMemory) null else dbPath)
            try {
                SqliteConnections.setUp(c, if (inMemory) null else dbPath, connectionSettings(), log)
                return c
            } catch (e: SQLException) {
                runCatching { c.close() }
                log.info("Opening {} failed ({})", dbPath, e.message)
                failure = e
            }
        }
        throw checkNotNull(failure)
    }

    // WAL avoids SQLITE_BUSY from external readers; synchronous=FULL keeps pending-upload rows durable on power loss.
    private fun connectionSettings() =
        SqliteConnections.Settings(
            synchronous = if (isDisposable) null else SqliteConnections.Synchronous.FULL,
            wal = !isDisposable,
            cacheKib = SqliteConnections.PAGE_CACHE_KIB,
            journalSizeLimitBytes = SqliteConnections.JOURNAL_SIZE_LIMIT_BYTES,
            busyTimeoutMs = busyTimeoutMs,
        )

    private fun restrictSidecars() = SqliteConnections.restrictSidecars(connector, dbPath, includeMainFile = false, log = log)

    // WAL only: with a rollback journal, readers would block writer commits with SQLITE_BUSY.
    private fun readerPoolFor(): ReaderPool? {
        if (readOnly || isDisposable) return null
        if (!pragma("journal_mode").equals("wal", ignoreCase = true)) return null
        return ReaderPool(readerPoolSize) { openReader() }
    }

    private fun openReader(): CachingConnection {
        val c = connector.openReadOnly(dbPath)
        try {
            SqliteConnections.setUp(c, dbPath, SqliteConnections.Settings(synchronous = null, wal = false, cacheKib = READER_PAGE_CACHE_KIB), log)
            c.createStatement().use { it.execute("PRAGMA query_only=1") }
        } catch (e: Throwable) {
            runCatching { c.close() }
            throw e
        }
        return CachingConnection(c, StatementCache(READER_STATEMENT_CACHE_LIMIT))
    }

    // Called under monitor; never waits for lent readers (they may be waiting for the monitor).
    private fun closeReaders() {
        val pool = readers ?: return
        readers = null
        pool.close(); committedRows.close()
    }

    internal fun hasReaders(): Boolean = readers != null

    internal fun readerCount(): Int = readers?.openCount() ?: 0

    internal fun mostReaders(): Int = readers?.mostOpenedCount() ?: 0

    internal fun <T> onReader(body: (Connection) -> T): T? {
        val pool = readers ?: return null
        val reader = pool.borrow() ?: return null
        try {
            return body(reader.connection)
        } finally {
            pool.giveBack(reader)
        }
    }

    private fun initializeReadOnly() {
        check(!inMemory) { "an in-memory database cannot be read-only" }
        check(Files.exists(dbPath)) { "state.db does not exist: $dbPath" }
        val c = connector.openReadOnly(dbPath)
        try {
            val recorded = readSchemaVersionOf(c)
            check(recorded != null) {
                "state.db at $dbPath has no schema version (written by an older Universal Drive); run `unidrive sync` once to upgrade it."
            }
            check(recorded <= SCHEMA_VERSION) {
                "state.db was written by a newer Universal Drive (schema $recorded, this build supports $SCHEMA_VERSION)."
            }
            StateDbSchemaCheck.admit(dbPath, recorded, c, connector) // never migrated from here
        } catch (e: Throwable) {
            runCatching { c.close() }
            throw e
        }
        _conn = c
        conn.autoCommit = true
    }

    fun close() {
        locked("close") {
            uploadHandleBook.flush() // a stop leaves every handle record on file
            // The readers first: the writer is then the last connection, and its checkpoint can empty the WAL.
            closeReaders()
            statements.clear()
            scanStaging.close()
            _conn?.takeIf { !it.isClosed }?.let { c ->
                // Moves the WAL into the file and empties it (waits a second at most for another connection's reader), so a copy of state.db is complete.
                if (!readOnly && !isDisposable && StateDbSchemaCheck.changedSince(c, openedSchemaCookie)) {
                    // Drop sqlite_stat4 written by bundled SQLite 3.54: it forces bound lookups to recompile
                    // (37 -> 173 us, 3-8x slower merge; docs/dev/findings/state-db-optimize-page-size.md).
                    runCatching {
                        c.createStatement().use { stmt ->
                            stmt.execute("PRAGMA optimize")
                            stmt.executeUpdate("DROP TABLE IF EXISTS sqlite_stat4")
                        }
                    }.onFailure { e ->
                        log.debug("the optimize before the checkpoint failed ({}); the checkpoint and the close go on", e.message)
                    }
                    runCatching {
                        c.createStatement().use { stmt ->
                            stmt.execute("PRAGMA busy_timeout=$CLOSE_CHECKPOINT_WAIT_MS")
                            stmt.executeQuery("PRAGMA wal_checkpoint(TRUNCATE)").use { it.next() }
                        }
                    }
                }
                c.close()
            }
            disposableFile?.let { copy ->
                runCatching { Files.deleteIfExists(copy) }
                for (name in stagingFileNames()) runCatching { Files.deleteIfExists(copy.resolveSibling(name)) }
                runCatching { Files.deleteIfExists(copy.parent) }
                snapshotShutdownHook?.let { hook -> runCatching { Runtime.getRuntime().removeShutdownHook(hook) } }
                snapshotShutdownHook = null
            }
        }
    }

    /**
     * Rewrites the file once (`VACUUM`) if over a quarter of its pages are free and enough disk space exists;
     * records [COMPACTED_KEY]. Skipped while a manual batch is open. Returns whether it rewrote.
     */
    fun compactOnce(usableSpace: (Path) -> Long = { Files.getFileStore(it).usableSpace }): Boolean =
        locked("compactOnce") {
            if (getSyncState(COMPACTED_KEY) != null) return@locked false
            if (!rewriteIfFragmented(usableSpace, "once")) return@locked false
            setSyncState(COMPACTED_KEY, Instant.now().toString())
            true
        }

    /** [compactOnce] without the once-per-file guard, for bulk removals. */
    internal fun rewriteIfFragmented(
        usableSpace: (Path) -> Long = { Files.getFileStore(it).usableSpace },
        whenText: String = "after a bulk removal",
    ): Boolean =
        locked("rewriteIfFragmented") {
            if (readOnly || isDisposable || batchOwner != null) return@locked false
            StateRewrite.rewrite(this, conn, { statements.clear() }, usableSpace, whenText)
        }

    // Without planner stats SQLite scans alive rows for sparse predicates; read-only opens may predate the index.
    private fun sparseIndex(name: String): String = if (readOnly) "" else "INDEXED BY $name"

    /** Runs [body] on the writer connection inside one transaction, under the monitor. */
    internal fun <T> withWriter(
        method: String,
        body: (Connection) -> T,
    ): T = locked(method) { batch { body(conn) } }

    internal fun <T> readTable(
        method: String,
        body: (Connection) -> T,
    ): T = read(method) { body(it.connection) }

    // Returns null if closed, true if this call owned the transaction, false if it joined an existing one.
    internal fun writeUploadHandles(body: (Connection) -> Unit): Boolean? =
        locked("flushUploadHandles") {
            if (_conn?.isClosed != false) return@locked null
            beginWrite()
            conn.autoCommit.also { batch { body(conn) } }
        }

    private var snapshotShutdownHook: Thread? = null

    fun resetAll() {
        scanStaging.warmUp() // outside the monitor: the first open of the staging file can pause
        locked("resetAll") {
            // Restamp schema_version in the same tx or next open treats this as a pre-redesign DB and drops sync_entries.
            scanStaging.clearAll(reclaim = false)
            batch {
                conn.createStatement().use { stmt ->
                    stmt.executeUpdate("DELETE FROM sync_entries")
                    stmt.executeUpdate("DELETE FROM sync_state")
                }
                stampSchemaVersion()
                aliveCount = 0; deadRows.set(0)
            }
        }.also { scanStaging.reclaimSpace() } // outside the monitor: the staging's rewrite syncs to disk
    }

    /**
     * Like [resetAll] but keeps pending-upload rows and any alive file row for which [alsoKeep] returns true
     * (called under the lock inside the transaction). Returns the number of rows kept.
     */
    fun resetKeepingPending(alsoKeep: (SyncEntry) -> Boolean = { false }): Int {
        scanStaging.warmUp() // outside the monitor: the first open of the staging file can pause
        return locked("resetKeepingPending") {
            scanStaging.clearAll(reclaim = false)
            batch {
                val keep = LinkedHashSet<String>()
                conn.createStatement().use { stmt ->
                    stmt.executeQuery("SELECT remote_id FROM sync_entries ${sparseIndex("idx_sync_entries_pending_upload")} WHERE $PENDING_UPLOAD_ROWS").use { rs ->
                        while (rs.next()) keep += rs.getString(1)
                    }
                    stmt.executeQuery("SELECT * FROM alive_entries WHERE is_folder=0").use { rs ->
                        while (rs.next()) {
                            if (rs.getString("remote_id") in keep) continue
                            val candidate = rs.toSyncEntry()
                            if (alsoKeep(candidate)) keep += rs.getString("remote_id")
                        }
                    }
                }
                if (keep.isEmpty()) {
                    conn.createStatement().use { it.executeUpdate("DELETE FROM sync_entries") }
                } else {
                    // A temporary table, not an IN list: the number of rows to keep is not bounded by the number of
                    // parameters one statement binds. It lives on this connection and in this transaction.
                    conn.createStatement().use { stmt ->
                        stmt.executeUpdate("CREATE TEMP TABLE IF NOT EXISTS reset_keep (remote_id TEXT PRIMARY KEY)")
                        stmt.executeUpdate("DELETE FROM reset_keep")
                    }
                    conn.prepareStatement("INSERT INTO reset_keep (remote_id) VALUES (?)").use { insert ->
                        for (id in keep) {
                            insert.setString(1, id)
                            insert.addBatch()
                        }
                        insert.executeBatch()
                    }
                    conn.createStatement().use { stmt ->
                        stmt.executeUpdate(
                            "DELETE FROM sync_entries WHERE NOT EXISTS " +
                                "(SELECT 1 FROM reset_keep k WHERE k.remote_id = sync_entries.remote_id)",
                        )
                        stmt.executeUpdate("DROP TABLE reset_keep")
                    }
                }
                // sync_state holds the schema stamp too: restamp in the same transaction (see resetAll).
                conn.createStatement().use { stmt -> stmt.executeUpdate("DELETE FROM sync_state") }
                stampSchemaVersion()
                // Every row left is one of the alive rows [keep] names, each by its primary key.
                aliveCount = keep.size; deadRows.set(0)
                keep.size
            }
        }.also { scanStaging.reclaimSpace() } // outside the monitor, as in resetAll
    }

    @Synchronized
    private fun bootstrapSchema() {
        val syncStateExists = tableExists("sync_state")
        val recordedVersion = if (syncStateExists) readSchemaVersion() else null
        if (syncStateExists && recordedVersion == null) {
            conn.createStatement().use { stmt ->
                stmt.executeUpdate("DROP TABLE IF EXISTS sync_entries")
            }
        }
        recordedVersion?.let {
            // Never stamp downward; refuse newer schemas before any write.
            check(it <= SCHEMA_VERSION) {
                "state.db was written by a newer Universal Drive (schema $it, this build supports $SCHEMA_VERSION); " +
                    "upgrade Universal Drive or use a different state db."
            }
        }
        createTables()
        val migrated = recordedVersion != null && PendingUploadMigration.needed(conn)
        if (migrated) PendingUploadMigration.run(conn, ::stampSchemaVersion)
        dropMainFileStaging()
        // Avoid writing on an up-to-date open (each commit costs a flush).
        if (!migrated && recordedVersion != SCHEMA_VERSION) stampSchemaVersion()
    }

    // Drop legacy in-DB scan staging table/checkpoint keys (moved to [scanStaging]).
    private fun dropMainFileStaging() {
        val hadTable = tableExists("scan_staging")
        // Most opens find neither: then nothing is written (a commit per open would cost every CLI command a disk flush).
        if (!hadTable && !mainFileHoldsCheckpointKeys()) return
        conn.openTransaction()
        try {
            conn.createStatement().use { stmt ->
                if (hadTable) stmt.executeUpdate("DROP TABLE scan_staging")
            }
            conn.prepareStatement("DELETE FROM sync_state WHERE key IN (${checkpointKeyPlaceholders})").use { stmt ->
                SCAN_CHECKPOINT_KEYS.forEachIndexed { i, key -> stmt.setString(i + 1, key) }
                stmt.executeUpdate()
            }
            conn.commitTransaction()
        } catch (e: Exception) {
            // The transaction helpers restore the auto-commit flag on every path; no finally here.
            runCatching { conn.rollbackTransaction() }
            throw e
        }
        if (hadTable) log.info("Dropped the scan staging of {}: it lives in {} now; a scan in progress starts again", dbPath, SCAN_STAGING_FILE_NAME)
    }

    private fun mainFileHoldsCheckpointKeys(): Boolean =
        conn.prepareStatement("SELECT 1 FROM sync_state WHERE key IN (${checkpointKeyPlaceholders}) LIMIT 1").use { stmt ->
            SCAN_CHECKPOINT_KEYS.forEachIndexed { i, key -> stmt.setString(i + 1, key) }
            stmt.executeQuery().use { it.next() }
        }

    @Synchronized
    private fun createTables() {
        conn.createStatement().use { stmt ->
            stmt.executeUpdate(
                """
                CREATE TABLE IF NOT EXISTS sync_entries (
                    remote_id            TEXT PRIMARY KEY,
                    parent_uuid          TEXT,
                    path                 TEXT NOT NULL,
                    remote_path          TEXT,
                    remote_hash          TEXT,
                    remote_size          INTEGER NOT NULL DEFAULT 0,
                    remote_modified      TEXT,
                    local_mtime          INTEGER,
                    local_size           INTEGER,
                    is_folder            INTEGER NOT NULL DEFAULT 0,
                    is_pinned            INTEGER NOT NULL DEFAULT 0,
                    is_hydrated          INTEGER NOT NULL DEFAULT 0,
                    last_synced          TEXT NOT NULL,
                    status               TEXT NOT NULL DEFAULT 'EXISTS'
                                         CHECK (status IN ('EXISTS','TRASHED','DELETED')),
                    download_quarantined INTEGER NOT NULL DEFAULT 0,
                    last_error_at        TEXT,
                    local_hash           TEXT,
                    cache_backed         INTEGER,
                    upload_refused       TEXT,
                    name_block           TEXT,
                    edit_base            TEXT,
                    remote_version       TEXT,
                    mount_deleted_at     TEXT,
                    remote_content_id    TEXT,
                    pending_local        TEXT,
                    never_submitted      INTEGER,
                    hint_file_id         TEXT,
                    hint_bucket          TEXT,
                    hint_encrypt_version TEXT,
                    hint_size            INTEGER,
                    hint_modified        TEXT,
                    hint_updated_at      TEXT,
                    changed_by           TEXT,
                    changed_at_ms        INTEGER,
                    pending_upload       INTEGER NOT NULL DEFAULT 0,
                    upload_digest        TEXT
                )
            """,
            )
            // Partial unique index on path: only alive rows compete.
            stmt.executeUpdate(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_sync_entries_path_alive
                    ON sync_entries(path) WHERE status='EXISTS'
            """,
            )
            // The pending rows, by path. A schema 4 file gets the column and this index from
            // PendingUploadMigration; until then it has no column, so no index here.
            if (columnExists("sync_entries", "pending_upload")) {
                stmt.executeUpdate("CREATE INDEX IF NOT EXISTS idx_sync_entries_pending_upload ON sync_entries(path) WHERE status='EXISTS' AND pending_upload=1")
            }
            // No query asks for the children of a parent_uuid (listings go by path, see listDirectChildren), so the
            // (parent_uuid, status) index only cost writes and space; an older file loses it at its next open.
            stmt.executeUpdate("DROP INDEX IF EXISTS idx_sync_entries_parent_alive")
            stmt.executeUpdate(
                """
                CREATE INDEX IF NOT EXISTS idx_sync_entries_path_lower_alive
                    ON sync_entries(path COLLATE NOCASE) WHERE status='EXISTS'
            """,
            )
            // The sync loop reads only the alive_entries view. Recovery flows read sync_entries directly.
            stmt.executeUpdate(
                """
                CREATE VIEW IF NOT EXISTS alive_entries AS
                    SELECT * FROM sync_entries WHERE status='EXISTS'
            """,
            )
            stmt.executeUpdate(
                """
                CREATE TABLE IF NOT EXISTS sync_state (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
            """,
            )
            createSideTables(stmt)
            // Additive columns (no schema_version bump; defaults are valid for older rows).
            if (!columnExists("sync_entries", "download_quarantined")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN download_quarantined INTEGER NOT NULL DEFAULT 0",
                )
            }
            if (!columnExists("sync_entries", "last_error_at")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN last_error_at TEXT",
                )
            }
            if (!columnExists("sync_entries", "remote_path")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN remote_path TEXT",
                )
            }
            if (!columnExists("sync_entries", "local_hash")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN local_hash TEXT",
                )
            }
            if (!columnExists("sync_entries", "cache_backed")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN cache_backed INTEGER",
                )
            }
            if (!columnExists("sync_entries", "upload_refused")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN upload_refused TEXT")
            }
            if (!columnExists("sync_entries", "name_block")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN name_block TEXT")
            }
            if (!columnExists("sync_entries", "edit_base")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN edit_base TEXT")
            }
            if (!columnExists("sync_entries", "remote_version")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN remote_version TEXT",
                )
            }
            // Distinguishes mount deletes from remote reaps so a listing cannot resurrect a mount-deleted row.
            if (!columnExists("sync_entries", "mount_deleted_at")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN mount_deleted_at TEXT")
            }
            if (!columnExists("sync_entries", "remote_content_id")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN remote_content_id TEXT")
            }
            if (!columnExists("sync_entries", "never_submitted")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN never_submitted INTEGER")
            }
            if (!columnExists("sync_entries", "pending_local")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN pending_local TEXT")
            }
            for (col in listOf("changed_by TEXT", "changed_at_ms INTEGER", "upload_digest TEXT")) if (!columnExists("sync_entries", col.substringBefore(' '))) stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN $col")
            // Download hint columns (bumped SCHEMA_VERSION to 4 so older builds don't null them on INSERT OR REPLACE).
            for (hint in HINT_COLUMNS) {
                if (!columnExists("sync_entries", hint)) {
                    stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN $hint")
                }
            }
            stmt.executeUpdate(
                "CREATE INDEX IF NOT EXISTS idx_sync_entries_mount_deleted_at ON sync_entries(mount_deleted_at) " +
                    "WHERE mount_deleted_at IS NOT NULL",
            )
            stmt.executeUpdate(
                """
                CREATE INDEX IF NOT EXISTS idx_sync_entries_remote_path_set
                    ON sync_entries(remote_path) WHERE status='EXISTS' AND remote_path IS NOT NULL
            """,
            )
            stmt.executeUpdate(
                """
                CREATE INDEX IF NOT EXISTS idx_sync_entries_name_block
                    ON sync_entries(name_block) WHERE status='EXISTS' AND name_block IS NOT NULL
            """,
            )
            stmt.executeUpdate(
                """
                CREATE INDEX IF NOT EXISTS idx_sync_entries_pending_local
                    ON sync_entries(path) WHERE status='EXISTS' AND pending_local IS NOT NULL
            """,
            )
            stmt.executeUpdate(RefusedUploadsSql.CREATE_INDEX)
            stmt.executeUpdate(DELETED_ROWS_INDEX)
            stmt.executeUpdate("DROP INDEX IF EXISTS idx_sync_entries_remote_path_alive")
            // Parent folder expression (rtrim strips trailing non-'/' chars) so listings seek children.
            stmt.executeUpdate(
                """
                CREATE INDEX IF NOT EXISTS idx_sync_entries_dir_alive
                    ON sync_entries($PARENT_DIR_OF_PATH) WHERE status='EXISTS'
            """,
            )
        }
    }

    private fun columnExists(
        table: String,
        column: String,
    ): Boolean {
        conn.prepareStatement("SELECT 1 FROM pragma_table_info(?) WHERE name=?").use { stmt ->
            stmt.setString(1, table)
            stmt.setString(2, column)
            return stmt.executeQuery().next()
        }
    }

    private fun tableExists(name: String): Boolean {
        conn.prepareStatement(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        ).use { stmt ->
            stmt.setString(1, name)
            return stmt.executeQuery().next()
        }
    }

    private fun readSchemaVersion(): Int? {
        if (!tableExists("sync_state")) return null
        conn.prepareStatement("SELECT value FROM sync_state WHERE key=?").use { stmt ->
            stmt.setString(1, SCHEMA_VERSION_KEY)
            val rs = stmt.executeQuery()
            return if (rs.next()) rs.getString("value").toIntOrNull() else null
        }
    }

    private fun stampSchemaVersion() {
        conn.prepareStatement(
            "INSERT OR REPLACE INTO sync_state (key, value) VALUES (?, ?)",
        ).use { stmt ->
            stmt.setString(1, SCHEMA_VERSION_KEY)
            stmt.setString(2, SCHEMA_VERSION.toString())
            stmt.executeUpdate()
        }
    }

    /**
     * Runs [block] in a single SQLite transaction (nested calls reuse the open one).
     * If another thread owns a manual batch, [block] still gets its own transaction.
     */
    fun <T> batch(block: () -> T): T =
        locked("batch") {
            beginWrite()
            if (!conn.autoCommit) return block() // already inside a transaction
            conn.openTransaction()
            val countBefore = aliveCount
            val versionBefore = aliveCountVersion
            var committed = false
            try {
                val result = block()
                conn.commitTransaction()
                committed = true
                return result
            } catch (e: Throwable) {
                // Catch Throwable (not Exception): finally restores autoCommit, which JDBC treats as a commit.
                try {
                    conn.rollbackTransaction()
                } catch (rollbackFailure: java.sql.SQLException) {
                    e.addSuppressed(rollbackFailure)
                }
                restoreAliveCount(countBefore, versionBefore)
                throw e
            } finally {
                conn.autoCommit = true
                if (committed) batchCommitHook?.invoke()
            }
        }

    /**
     * Begins a manual transaction owned by the calling thread. A write from another thread commits
     * the suspended transaction and runs independently; the owner reopens one on its next write.
     */
    fun beginBatch() {
        locked("beginBatch") {
            val owner = batchOwner
            if (owner != null && owner !== Thread.currentThread()) {
                error("A batch is already open on thread '${owner.name}'; a StateDatabase supports one open batch at a time.")
            }
            beginWrite() // the owner calling again resumes a transaction a foreign write had closed
            if (conn.autoCommit) {
                conn.openTransaction()
                batchOwner = Thread.currentThread()
                aliveCountAtTransactionStart = aliveCount
                aliveCountVersionAtTransactionStart = aliveCountVersion
            }
        }
    }

    /** True when the calling thread owns the open manual batch ([beginBatch]). */
    fun ownsOpenBatch(): Boolean = batchOwner === Thread.currentThread()

    /** Commit a manual transaction started by [beginBatch]. */
    fun commitBatch() {
        locked("commitBatch") {
            if (!batchSuspended) {
                conn.commitTransaction()
                manualBatchCommits++
            }
            endBatch()
        }
    }

    /** Roll back a manual transaction started by [beginBatch]. */
    fun rollbackBatch() {
        locked("rollbackBatch") {
            if (!batchSuspended) {
                conn.rollbackTransaction()
                // Only roll back count when not suspended (a foreign write already committed it).
                restoreAliveCount(aliveCountAtTransactionStart, aliveCountVersionAtTransactionStart)
            }
            endBatch()
        }
    }

    private fun endBatch() {
        batchOwner = null
        batchSuspended = false
    }

    // Commits a foreign thread's open manual batch before writing, or reopens this thread's suspended batch.
    internal fun beginWrite() {
        committedRows.written = true; val owner = batchOwner ?: return
        if (owner === Thread.currentThread()) {
            if (batchSuspended) {
                conn.openTransaction()
                batchSuspended = false
                aliveCountAtTransactionStart = aliveCount
                aliveCountVersionAtTransactionStart = aliveCountVersion
            }
        } else if (!batchSuspended) {
            conn.autoCommit = true // JDBC commits the open transaction when autocommit comes back on
            batchSuspended = true
        }
    }

    /**
     * Upserts by `remote_id` (assigning `local:<uuid4>` when null).
     * Clears marks outside [SyncEntry] ([markUploadRefused], [markNameBlocked]) unless [keepMarks] is true.
     */
    fun upsertEntry(
        rawEntry: SyncEntry,
        keepMarks: Boolean = false,
    ) {
        locked("upsertEntry") { batch {
            val entry = storedForm(rawEntry, keepMarks)
            // Evict any other alive row at this path explicitly instead of via INSERT OR REPLACE so aliveCount stays exact.
            val storedId = entry.remoteId ?: storedRemoteIdFor(entry)
            val evictedIds = linkedMapOf<String, Boolean>() // id -> was a pending row
            var oldStatus: String? = null
            var ownPending = false
            cached(UPSERT_PROBE_SQL) { stmt ->
                stmt.setString(1, entry.path)
                stmt.setString(2, storedId)
                stmt.setString(3, storedId)
                stmt.executeQuery().use { rs ->
                    while (rs.next()) {
                        val id = rs.getString(1)
                        if (id == storedId) {
                            oldStatus = rs.getString(2); ownPending = rs.getInt(3) == 1
                        } else evictedIds[id] = rs.getInt(3) == 1
                    }
                }
            }
            if (upsertRefused(entry, storedId, ownPending, evictedIds)) return@batch
            if (evictedIds.isNotEmpty()) {
                conn
                    .prepareStatement(
                        "DELETE FROM sync_entries WHERE path=? AND status='EXISTS' AND remote_id<>?",
                    ).use { stmt ->
                        stmt.setString(1, entry.path)
                        stmt.setString(2, storedId)
                        countAlive(-stmt.executeUpdate())
                    }
                log.warnRekeyed(entry.path, entry.remoteId, evictedIds)
            }
            cached(if (keepMarks) UPSERT_ENTRY_KEEPING_MARKS_SQL else UPSERT_ENTRY_SQL) { stmt ->
                stmt.setString(1, storedId)
                stmt.setString(2, entry.parentUuid)
                stmt.setString(3, entry.path)
                stmt.setString(4, entry.remotePath)
                stmt.setString(5, entry.remoteHash)
                stmt.setLong(6, entry.remoteSize)
                stmt.setString(7, entry.remoteModified?.toString())
                entry.localMtime?.let { stmt.setLong(8, it) } ?: stmt.setNull(8, java.sql.Types.BIGINT)
                entry.localSize?.let { stmt.setLong(9, it) } ?: stmt.setNull(9, java.sql.Types.BIGINT)
                stmt.setInt(10, if (entry.isFolder) 1 else 0)
                stmt.setInt(11, if (entry.isPinned) 1 else 0)
                stmt.setInt(12, if (entry.isHydrated) 1 else 0)
                stmt.setString(13, entry.lastSynced.toString())
                stmt.setString(14, entry.status.name)
                stmt.setInt(15, if (entry.downloadQuarantined) 1 else 0)
                stmt.setString(16, entry.lastErrorAt?.toString())
                // A row without local bytes (placeholder, freed) has nothing a hash could describe: a later re-hydrate
                // must never inherit a hash of bytes that are gone.
                stmt.setString(17, if (entry.isHydrated) entry.localHash else null)
                // Likewise, where the baseline lives only means something while there are local bytes.
                val backed = if (entry.isHydrated) entry.cacheBacked else null
                if (backed == null) stmt.setNull(18, java.sql.Types.INTEGER) else stmt.setInt(18, if (backed) 1 else 0)
                stmt.setString(19, entry.editBase)
                stmt.setString(20, entry.remoteVersion)
                stmt.setString(21, entry.remoteContentId)
                // The download hint moves with the version, written by every upsert.
                entry.storedObject.let { hint ->
                    if (hint == null) {
                        stmt.setString(22, null)
                        stmt.setString(23, null)
                        stmt.setString(24, null)
                        stmt.setNull(25, java.sql.Types.BIGINT)
                        stmt.setString(26, null)
                        stmt.setString(27, null)
                    } else {
                        stmt.setString(22, hint.id)
                        stmt.setString(23, hint.bucket)
                        stmt.setString(24, hint.encoding)
                        stmt.setLong(25, hint.size)
                        stmt.setString(26, hint.modifiedRaw)
                        stmt.setString(27, hint.updatedAt?.toString())
                    }
                }
                stmt.bindChangeStamp(entry) // parameters 28 and 29, carried by every writer's copy()
                // pending_local is carried by every upsert and cleared only when the action lands or the row is
                // trashed. A touch or a same-path merge must not forget a remote change the next delta will not send.
                // The sub-select misses a path change, so that row stays unmarked until the failure path writes it.
                stmt.setString(30, storedId)
                stmt.setString(31, entry.path)
                if (keepMarks) {
                    // The sub-selects read the row this statement replaces, before it is replaced.
                    stmt.setString(32, storedId)
                    stmt.setString(33, entry.path)
                    stmt.setString(34, storedId)
                    stmt.setString(35, entry.path)
                }
                // The row never reached the cloud: the column says so, whatever the synthetic key looks like.
                stmt.setInt(if (keepMarks) 36 else 32, if (entry.remoteId == null) 1 else 0)
                stmt.setString(if (keepMarks) 37 else 33, entry.uploadDigest?.encoded()) // kept without local bytes, unlike local_hash
                stmt.executeUpdate()
            }
            // INSERT OR REPLACE swapped the row of this remote id (nothing, a tombstone or an alive row) for the new one.
            countAlive(DeadRowCount.delta(EntryStatus.EXISTS, oldStatus, entry.status), DeadRowCount.delta(EntryStatus.DELETED, oldStatus, entry.status))
        } }
    }

    // Reuses an existing pending synthetic id at this alive path, or mints a fresh one.
    private fun pickSyntheticIdForPath(pathRaw: String): String {
        val path = PathNormalizer.nfc(pathRaw)
        conn
            .prepareStatement(
                "SELECT remote_id FROM sync_entries WHERE path=? AND status='EXISTS' " +
                    "AND pending_upload=1 LIMIT 1",
            ).use { stmt ->
                stmt.setString(1, path)
                val rs = stmt.executeQuery()
                if (rs.next()) return rs.getString(1)
            }
        return "${PendingUploadKeys.PREFIX}${UUID.randomUUID()}"
    }

    // Refuses a cloud id colliding with a pending row's key, or a stale pending copy overwriting a matching cloud row.
    private fun upsertRefused(
        entry: SyncEntry,
        storedId: String,
        ownPending: Boolean,
        evictedIds: Map<String, Boolean>,
    ): Boolean {
        if (ownPending && entry.remoteId != null) {
            log.errorKeyCollision(entry.path, storedId)
            return true
        }
        if (entry.remoteId != null || evictedIds.values.none { !it } || !completedRowHoldsTheBytes(entry)) return false
        log.warnStalePendingCopy(entry.path)
        return true
    }

    private fun completedRowHoldsTheBytes(entry: SyncEntry): Boolean {
        val mtime = entry.localMtime ?: return false
        val size = entry.localSize ?: return false
        return conn
            .prepareStatement(
                "SELECT 1 FROM sync_entries WHERE path=? AND status='EXISTS' AND pending_upload=0 AND local_mtime=? AND local_size=? LIMIT 1",
            ).use { stmt ->
                stmt.setString(1, PathNormalizer.nfc(entry.path))
                stmt.setLong(2, mtime)
                stmt.setLong(3, size)
                stmt.executeQuery().use { rs -> rs.next() }
            }
    }

    private fun storedRemoteIdFor(entry: SyncEntry): String =
        entry.remoteId ?: pickSyntheticIdForPath(entry.path)

    fun getEntry(path: String): SyncEntry? =
        read("getEntry") { c ->
            // Rows are stored NFC; normalize the query so an NFD-origin path (a co-daemon FUSE op) still matches.
            c.cached(GET_ENTRY_SQL) { stmt ->
                stmt.setString(1, PathNormalizer.nfc(path))
                stmt.executeQuery().use { rs -> if (rs.next()) rs.toSyncEntry() else null }
            }
        }

    /**
     * Batched [getEntry], matched NFC and returned keyed by the caller's spelling (missing paths omitted).
     */
    fun getEntriesByPaths(paths: Collection<String>): Map<String, SyncEntry> =
        read("getEntriesByPaths") { c ->
            if (paths.isEmpty()) return emptyMap()
            val storedToCaller = HashMap<String, String>(paths.size * 2)
            for (path in paths) storedToCaller[PathNormalizer.nfc(path)] = path
            val found = HashMap<String, SyncEntry>(storedToCaller.size * 2)
            c.cached(ENTRIES_BY_PATHS_SQL) { stmt ->
                stmt.queryInChunks(storedToCaller.keys) { rs ->
                    val entry = rs.toSyncEntry()
                    storedToCaller[entry.path]?.let { callerPath -> found[callerPath] = entry }
                }
            }
            found
        }

    /** Batched [getEntryByRemoteId], keyed by id (missing ids omitted). */
    fun getEntriesByRemoteIds(remoteIds: Collection<String>): Map<String, SyncEntry> {
        val found = HashMap<String, SyncEntry>(remoteIds.size * 2)
        for (part in remoteIds.chunked(IN_LOOKUP_CHUNK * 4)) {
            read("getEntriesByRemoteIds") { c ->
                c.cached(ENTRIES_BY_REMOTE_IDS_SQL) { stmt -> stmt.queryInChunks(part) { rs -> found[rs.getString("remote_id")] = rs.toSyncEntry() } }
            }
        }
        return found
    }

    fun getEntryByRemoteId(remoteId: String): SyncEntry? =
        read("getEntryByRemoteId") { c ->
            c.cached(GET_ENTRY_BY_REMOTE_ID_SQL) { stmt ->
                stmt.setString(1, remoteId)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.toSyncEntry() else null }
            }
        }

    /** Lookup by effective remote path (`remote_path` when set, else `path`). */
    fun getEntryByRemotePath(remotePathRaw: String): SyncEntry? =
        read("getEntryByRemotePath") { c ->
            val remotePath = PathNormalizer.nfc(remotePathRaw)
            c.cached(BY_REMOTE_PATH) { stmt ->
                stmt.setString(1, remotePath)
                stmt.setString(2, remotePath)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.toSyncEntry() else null }
            } ?: spelledApartAt(remotePath)
        }

    // Matches a row whose stored remote_path differs from its NFC path only by Unicode normalization.
    private fun spelledApartAt(nfcPath: String): SyncEntry? {
        if (nfcPath.all { it < '\u0080' }) return null
        val row = getEntry(nfcPath) ?: return null
        val remote = row.remotePath ?: return null
        return row.takeIf { remote != nfcPath && PathNormalizer.nfc(remote) == nfcPath }
    }

    // Store paths in NFC, preserving provider spelling only for normalization collisions ([keptRemotePath], [keptSpelling]).
    private fun storedForm(
        rawEntry: SyncEntry,
        keepMarks: Boolean,
    ): SyncEntry {
        val nfcPath = PathNormalizer.nfc(rawEntry.path)
        val nfcRemotePath =
            rawEntry.remotePath?.let { keptRemotePath(nfcPath, it) }
                .let { if (keepMarks) it else keptSpelling(nfcPath, rawEntry.remoteId, it) }
        return if (nfcPath == rawEntry.path && nfcRemotePath == rawEntry.remotePath) {
            rawEntry
        } else {
            rawEntry.copy(path = nfcPath, remotePath = nfcRemotePath)
        }
    }

    // Keeps provider spelling when it differs from NFC only and belongs to a collision twin.
    private fun keptRemotePath(
        nfcPath: String,
        remotePathRaw: String,
    ): String {
        val nfc = PathNormalizer.nfc(remotePathRaw)
        if (nfc == remotePathRaw) return nfc
        val spelledApart = nfc == nfcPath || org.krost.unidrive.engine.DuplicateNames.keyOf(nfcPath, remotePathRaw) != null
        return if (spelledApart) remotePathRaw else nfc
    }

    // Non-merge writers preserve an existing non-NFC remote_path spelling for the same remoteId/path.
    private fun keptSpelling(
        nfcPath: String,
        remoteId: String?,
        remotePath: String?,
    ): String? {
        if (remoteId == null || nfcPath.all { it < '\u0080' }) return remotePath
        val stored =
            conn.prepareStatement("SELECT remote_path FROM alive_entries WHERE remote_id = ? AND path = ? AND pending_upload = 0").use { stmt ->
                stmt.setString(1, remoteId)
                stmt.setString(2, nfcPath)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
            } ?: return remotePath
        val nfc = PathNormalizer.nfc(stored)
        return if (nfc != stored && nfc == (remotePath ?: nfcPath)) stored else remotePath
    }

    fun getEntryCaseInsensitive(pathRaw: String): SyncEntry? =
        read("getEntryCaseInsensitive") { c ->
            caseInsensitivePathMatch(c, PathNormalizer.nfc(pathRaw))?.let { getEntry(it) }
        }

    /**
     * Cached count of alive rows (includes an open batch); recounted on unknown or `PRAGMA data_version` change.
     */
    fun getEntryCount(): Int =
        locked("getEntryCount") {
            val version = dataVersion()
            if (aliveCount == ALIVE_COUNT_UNKNOWN || version != aliveCountVersion) recountAlive(version)
            aliveCount
        }

    /** Cached count of `DELETED` rows; recounted on foreign commit or after [DeadRowCount.MAX_AGE]. */
    fun deadEntryCount(): Long = locked("deadEntryCount") { deadRows.get(dataVersion(), System.nanoTime()) { DeadRowCount.scan(conn) } }
    private fun dataVersion(): Long =
        conn.createStatement().use { stmt ->
            stmt.executeQuery("PRAGMA data_version").use { rs ->
                rs.next()
                rs.getLong(1)
            }
        }

    // Read [version] before scanning so a concurrent foreign commit invalidates the count on the next call.
    private fun recountAlive(version: Long) {
        tableCounts++
        conn.createStatement().use { stmt ->
            stmt.executeQuery("SELECT COUNT(*) FROM alive_entries").use { rs ->
                rs.next()
                aliveCount = rs.getInt(1)
            }
        }
        aliveCountVersion = version
    }

    private fun countAlive(delta: Int, deadDelta: Int = 0) { deadRows.add(deadDelta); if (aliveCount != ALIVE_COUNT_UNKNOWN) aliveCount += delta }

    private fun forgetAliveCount() { aliveCount = ALIVE_COUNT_UNKNOWN; deadRows.forget() }

    // Restores aliveCount after rollback only if data_version still matches (otherwise a foreign commit intervened).
    internal fun restoreAliveCount(
        count: Int,
        version: Long,
    ) {
        deadRows.forget(); if (aliveCountVersion == version) aliveCount = count else forgetAliveCount() // the batch's tombstones are gone too
    }

    /** Alive entries with `is_hydrated = 1` (used by empty-local delete guard). */
    fun getHydratedEntryCount(): Int =
        read("getHydratedEntryCount") { c ->
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery("SELECT COUNT(*) FROM alive_entries WHERE is_hydrated = 1")
                rs.next()
                return rs.getInt(1)
            }
        }

    /** Mark a path as no longer locally cached (is_hydrated = 0). */
    fun markUnhydrated(pathRaw: String) {
        locked("markUnhydrated") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn.prepareStatement(
                "UPDATE sync_entries SET is_hydrated = 0 WHERE path = ? AND status = 'EXISTS'",
            ).use { stmt ->
                stmt.setString(1, path)
                stmt.executeUpdate()
            }
        }
    }

    /** Aggregate counts and byte totals for `status` (files only; missing local sizes count as 0). */
    fun statusAggregates(): StatusAggregates =
        read("statusAggregates") { c ->
            c.createStatement().use { stmt ->
                stmt.executeQuery(
                    """
                    SELECT
                      COALESCE(SUM(CASE WHEN is_folder=0 AND is_hydrated=0 THEN 1 END), 0),
                      COALESCE(SUM(CASE WHEN is_folder=0 THEN remote_size END), 0),
                      COALESCE(SUM(CASE WHEN is_folder=0 AND is_hydrated=1 AND pending_upload=1 THEN COALESCE(local_size, 0) END), 0),
                      COALESCE(SUM(CASE WHEN is_folder=0 AND is_hydrated=1 AND pending_upload=0 THEN COALESCE(local_size, 0) END), 0)
                    FROM alive_entries
                    """.trimIndent(),
                ).use { rs ->
                    rs.next()
                    StatusAggregates(rs.getInt(1), rs.getLong(2), rs.getLong(3), rs.getLong(4))
                }
            }
        }

    // [read] for the report queries of FileTotals.kt.
    internal fun <T> readForReport(method: String, body: (CachingConnection) -> T): T = read(method, body)

    fun getAllEntries(): List<SyncEntry> =
        read("getAllEntries") { c ->
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery("SELECT * FROM alive_entries")
                val entries = mutableListOf<SyncEntry>()
                while (rs.next()) entries.add(rs.toSyncEntry())
                return entries
            }
        }

    /**
     * Scans alive rows in [chunkRows] batches in rowid order without holding the monitor over the whole table.
     * Rows written concurrently may be seen twice or skipped; [visit] runs inside the step's read.
     */
    fun scanAliveRows(
        chunkRows: Int = ALIVE_SCAN_CHUNK_ROWS,
        visit: (AliveRow) -> Unit,
    ) {
        require(chunkRows > 0)
        var after = Long.MIN_VALUE
        while (true) {
            var count = 0
            read("scanAliveRows") { c ->
                c
                    .prepareStatement("SELECT rowid AS scan_rowid, * FROM sync_entries WHERE status='EXISTS' AND rowid > ? ORDER BY rowid LIMIT ?")
                    .use { stmt ->
                        stmt.setLong(1, after)
                        stmt.setInt(2, chunkRows)
                        stmt.executeQuery().use { rs ->
                            val row = AliveRow(rs)
                            while (rs.next()) {
                                after = rs.getLong("scan_rowid")
                                count++
                                visit(row)
                            }
                        }
                    }
            }
            if (count < chunkRows) return
            aliveScanChunkGap()
        }
    }

    /** The row [scanAliveRows] is at: valid inside the visit only. */
    inner class AliveRow internal constructor(
        private val rs: ResultSet,
    ) {
        /** The remote id, null for a row that never reached the cloud. */
        val remoteId: String? get() = rs.getString("remote_id")?.takeUnless { rs.getInt("pending_upload") == 1 }

        val path: String get() = rs.getString("path")

        fun entry(): SyncEntry = rs.toSyncEntry()
    }

    /**
     * Whether anything under this top-level (e.g. `/Documents`) has ever been local, for the top-level-never-hydrated
     * delete guard.
     */
    fun hasHydratedDescendant(topLevelRaw: String): Boolean =
        read("hasHydratedDescendant") { c ->
            val topLevel = PathNormalizer.nfc(topLevelRaw)
            // Two seeks, not `path = ? OR <range>`: an OR around the range made SQLite read every alive row.
            val known = "(is_hydrated = 1 OR local_mtime IS NOT NULL)"
            c
                .prepareStatement(
                    "SELECT 1 FROM alive_entries WHERE path = ? AND $known " +
                        "UNION ALL SELECT 1 FROM alive_entries WHERE ${underPrefix("$topLevel/")} AND $known LIMIT 1",
                ).use { stmt ->
                    stmt.setString(1, topLevel)
                    stmt.bindPrefix(2, "$topLevel/")
                    val rs = stmt.executeQuery()
                    return rs.next()
                }
        }

    /**
     * The alive entries at and under a top-level path, the top-level row included: the denominator of the
     * per-subtree delete safeguard.
     */
    fun countEntriesUnderTopLevel(topLevelRaw: String): Int =
        read("countEntriesUnderTopLevel") { c ->
            val topLevel = PathNormalizer.nfc(topLevelRaw)
            c
                .prepareStatement(
                    // Two counts, each a seek: `path = ? OR <range>` reads every alive row.
                    "SELECT (SELECT COUNT(*) FROM alive_entries WHERE path = ?) + " +
                        "(SELECT COUNT(*) FROM alive_entries WHERE ${underPrefix("$topLevel/")})",
                ).use { stmt ->
                    stmt.setString(1, topLevel)
                    stmt.bindPrefix(2, "$topLevel/")
                    val rs = stmt.executeQuery()
                    rs.next()
                    return rs.getInt(1)
                }
        }

    /** Direct children of [parentPathRaw] (BINARY order; `""` is root). */
    fun listDirectChildren(parentPathRaw: String): List<SyncEntry> =
        read("listDirectChildren") { c ->
            val parentPath = PathNormalizer.nfc(parentPathRaw)
            val base = if (parentPath.isEmpty()) "/" else "$parentPath/"
            c.cached(DIRECT_CHILDREN_BY_PATH) { stmt ->
                stmt.setString(1, base)
                stmt.executeQuery().use { rs ->
                    val entries = mutableListOf<SyncEntry>()
                    while (rs.next()) entries.add(rs.toSyncEntry())
                    entries
                }
            }
        }

    /**
     * Whether any direct child of [parentPathRaw] is a cloud item, not a row that awaits its upload, without
     * materialising the children.
     */
    fun hasCloudChild(parentPathRaw: String): Boolean =
        read("hasCloudChild") { c ->
            val parentPath = PathNormalizer.nfc(parentPathRaw)
            val base = if (parentPath.isEmpty()) "/" else "$parentPath/"
            c
                .prepareStatement(
                    "SELECT 1 FROM alive_entries WHERE $PARENT_DIR_OF_PATH = ? " +
                        "AND remote_id IS NOT NULL AND pending_upload=0 LIMIT 1",
                ).use { stmt ->
                    stmt.setString(1, base)
                    return stmt.executeQuery().next()
                }
        }

    /**
     * The folders that hold an alive file row with a remote id and no content id, at most [limit], in BINARY order, each
     * after [after] (null starts at the first). A folder is given as `PARENT_DIR_OF_PATH` gives it, with its trailing
     * '/' (the root: `/`). Rows awaiting their first upload are not counted.
     */
    fun foldersWithoutContentIds(
        after: String?,
        limit: Int,
    ): List<String> =
        read("foldersWithoutContentIds") { c ->
            c.prepareStatement(FOLDERS_WITHOUT_CONTENT_IDS).use { stmt ->
                stmt.setString(1, after.orEmpty())
                stmt.setInt(2, limit)
                stmt.executeQuery().use { rs ->
                    val folders = mutableListOf<String>()
                    while (rs.next()) folders.add(rs.getString(1))
                    return folders
                }
            }
        }

    /** Sets `remote_content_id` only if the row still matches [expected]'s version, hash, size, and has no edit base. */
    fun fillContentId(
        expected: SyncEntry,
        contentId: String,
    ): Boolean =
        locked("fillContentId") {
            val remoteId = expected.remoteId ?: return false
            beginWrite()
            conn.prepareStatement(
                "UPDATE sync_entries SET remote_content_id = ? " +
                    "WHERE remote_id = ? AND path = ? AND status = 'EXISTS' AND pending_upload = 0 AND is_folder = 0 AND remote_content_id IS NULL " +
                    "AND edit_base IS NULL AND remote_hash IS ? AND remote_version IS ? AND remote_size = ? " +
                    "AND (remote_hash IS NOT NULL OR remote_version IS NOT NULL OR remote_modified IS ?)",
            ).use { stmt ->
                stmt.setString(1, contentId)
                stmt.setString(2, remoteId)
                stmt.setString(3, expected.path)
                stmt.setString(4, expected.remoteHash)
                stmt.setString(5, expected.remoteVersion)
                stmt.setLong(6, expected.remoteSize)
                stmt.setString(7, expected.remoteModified?.toString())
                stmt.executeUpdate() == 1
            }
        }

    /**
     * The exclusive upper bound of the paths under [prefix], which must end with '/': that '/' advanced to '0', the next
     * byte in BINARY collation. Unlike `substr(path, 1, length(?)) = ?`, the range can seek the alive path index.
     */
    private fun prefixUpperBound(prefix: String): String = prefix.dropLast(1) + "0"

    fun getEntriesByPrefix(prefixRaw: String): List<SyncEntry> =
        read("getEntriesByPrefix") { c ->
            val prefix = PathNormalizer.nfc(prefixRaw)
            c.cached("SELECT * FROM alive_entries WHERE ${underPrefix(prefix)}") { stmt ->
                stmt.bindPrefix(1, prefix)
                val entries = mutableListOf<SyncEntry>()
                stmt.executeQuery().use { rs -> while (rs.next()) entries.add(rs.toSyncEntry()) }
                entries
            }
        }

    /**
     * Whether any alive row lies below [prefixRaw] (ending with '/'), at any depth: [listDirectChildren] sees a folder
     * whose intermediate folder row is missing as empty.
     */
    fun hasEntriesBelow(prefixRaw: String): Boolean =
        read("hasEntriesBelow") { c ->
            val prefix = PathNormalizer.nfc(prefixRaw)
            c.prepareStatement("SELECT 1 FROM alive_entries WHERE ${underPrefix(prefix)} LIMIT 1").use { stmt ->
                stmt.bindPrefix(1, prefix)
                return stmt.executeQuery().next()
            }
        }

    /**
     * Whether the alive row at [pathRaw] or one below it is a cloud item, not a row that awaits its upload: the remote
     * had something there when the engine last looked.
     */
    fun hasRemoteRowAtOrBelow(pathRaw: String): Boolean {
        if (getEntry(pathRaw)?.remoteId != null) return true
        return read("hasRemoteRowAtOrBelow") { c ->
            val prefix = PathNormalizer.nfc(pathRaw).trimEnd('/') + "/"
            c
                .prepareStatement(
                    "SELECT 1 FROM alive_entries WHERE ${underPrefix(prefix)} AND remote_id IS NOT NULL AND pending_upload=0 LIMIT 1",
                ).use { stmt ->
                    stmt.bindPrefix(1, prefix)
                    return stmt.executeQuery().next()
                }
        }
    }

    /**
     * Insert a folder row for a freshly created cloud folder; a no-op if a row at [path] exists. [mtime] is the
     * provider-reported creation time, stored in remote_modified. [changedBy] says who made the change (`local` for the
     * mount's mkdir, `remote` for an adopted cloud item); null leaves the row unstamped.
     */
    fun insertFolder(
        path: String,
        remoteId: String,
        mtime: java.time.Instant,
        remotePath: String? = null,
        changedBy: String? = null,
    ) {
        locked("insertFolder") {
            val existing = getEntry(path)
            if (existing != null) return
            upsertEntry(
                SyncEntry(
                    path = path,
                    remotePath = remotePath,
                    remoteId = remoteId,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = mtime,
                    localMtime = null,
                    localSize = null,
                    isFolder = true,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = java.time.Instant.now(),
                    changedBy = changedBy,
                    changedAtMs = changedBy?.let { Instant.now().toEpochMilli() },
                ),
            )
        }
    }

    /**
     * Tombstone the row at [path] as DELETED (kept, not removed); a no-op without a row. DELETED is the engine-side
     * tombstone (mount rm, reconciler delete, enumeration reap) and does not mean the bytes are unrecoverable: the
     * provider may have trashed them. TRASHED is reserved for the delta-reported cloud cascade.
     */
    fun markDeleted(path: String, mountDelete: Boolean = false) {
        locked("markDeleted") {
            val existing = getEntry(path) ?: return
            // A row that never reached the cloud has nothing to tombstone (see deleteEntry): it goes, with its marks.
            if (existing.remoteId == null) return deleteEntry(path)
            val deletedAt = java.time.Instant.now()
            // The tombstone and its mount_deleted_at stamp land together or not at all.
            batch {
                upsertEntry(existing.copy(status = EntryStatus.DELETED, lastSynced = deletedAt))
                if (mountDelete) {
                    conn.prepareStatement(
                        "UPDATE sync_entries SET mount_deleted_at = ? WHERE path = ? AND pending_upload = 0 AND remote_id = ? AND status = 'DELETED'",
                    ).use { stmt ->
                        stmt.setString(1, deletedAt.toString())
                        stmt.setString(2, existing.path)
                        stmt.setString(3, existing.remoteId)
                        stmt.executeUpdate()
                    }
                }
            }
        }
    }

    /**
     * Deletes, in chunks that each commit, every alive row whose effective remote path (`remote_path`, else `path`) lies
     * outside [trackScope] and is not one of [ancestorPaths] (the scope roots' ancestor folders, which stay). Matching
     * is case-sensitive. Returns the rows deleted.
     */
    fun deleteOutOfScope(
        trackScope: List<String>,
        ancestorPaths: Set<String>,
        chunkSize: Int = DELETE_CHUNK_ROWS,
    ): Int {
        require(chunkSize > 0) { "chunkSize must be positive" }
        if (trackScope.isEmpty()) return 0 // the whole drive is tracked: nothing is out of scope
        val keep = StringBuilder("(")
        val params = mutableListOf<String>()
        trackScope.forEachIndexed { i, root ->
            if (i > 0) keep.append(" OR ")
            keep.append("(COALESCE(remote_path, path) = ? OR (COALESCE(remote_path, path) >= ? AND COALESCE(remote_path, path) < ?))")
            val prefix = if (root.endsWith("/")) root else "$root/"
            params += root
            params += prefix
            params += prefixUpperBound(prefix)
        }
        if (ancestorPaths.isNotEmpty()) {
            keep.append(" OR COALESCE(remote_path, path) IN (").append(ancestorPaths.joinToString(",") { "?" }).append(")")
            params += ancestorPaths
        }
        keep.append(")")
        var total = 0
        var cursor = 0L // each chunk resumes after the last row the previous one looked at
        while (true) {
            val (deleted, last) =
                locked("deleteOutOfScope") {
                    batch {
                        val victims = outOfScopeRowids(conn, keep.toString(), params, cursor, chunkSize)
                        if (victims.isNotEmpty()) {
                            conn.prepareStatement("DELETE FROM sync_entries WHERE rowid IN (" + victims.joinToString(",") + ")").use { it.executeUpdate() }
                            countAlive(-victims.size)
                        }
                        victims.size to (victims.lastOrNull() ?: cursor)
                    }
                }
            total += deleted
            cursor = last
            if (deleted < chunkSize) break
        }
        return total
    }

    /**
     * Marks [paths] as `DELETED` in [chunkSize] batches. When [expectedRows] is given, flips only rows whose
     * remote identity, hydration state, edit base, and pending_local still match (and skips null `remoteId`).
     */
    fun markDeletedChunked(
        paths: Collection<String>,
        chunkSize: Int = DELETE_CHUNK_ROWS,
        expectedRows: Map<String, SyncEntry>? = null,
    ): List<String> {
        val deleted = mutableListOf<String>()
        val at = java.time.Instant.now().toString()
        val guard = if (expectedRows == null) "" else
            " AND pending_upload = 0 AND remote_id = ? AND remote_path IS ? AND edit_base IS NULL AND is_hydrated = ? AND pending_local IS NULL"
        for (chunk in paths.chunked(chunkSize)) {
            locked("markDeletedChunked") {
                batch {
                    conn
                        .prepareStatement("UPDATE sync_entries SET status='DELETED', last_synced=? WHERE path=? AND status='EXISTS'$guard")
                        .use { stmt ->
                            for (raw in chunk) {
                                val expected = expectedRows?.get(raw)
                                if (expectedRows != null && !flippable(expected)) continue
                                stmt.setString(1, at)
                                stmt.setString(2, PathNormalizer.nfc(raw))
                                if (expected != null) {
                                    stmt.setString(3, expected.remoteId)
                                    stmt.setString(4, expected.remotePath)
                                    stmt.setInt(5, if (expected.isHydrated) 1 else 0)
                                }
                                if (stmt.executeUpdate() > 0) {
                                    countAlive(-1, 1)
                                    deleted += raw
                                }
                            }
                        }
                }
            }
        }
        return deleted
    }

    /**
     * Tombstone every alive row BELOW [folderPathRaw] in one statement (a folder's own row alone would leave its subtree
     * to be downloaded again) and return how many. Only rows still EXISTS are touched: rows the delta already flipped to
     * TRASHED ([setStatusTrashed]) keep their status. Descendants keep their remote ids, so a later tombstone report for
     * them is a no-op.
     */
    fun markDescendantsDeleted(folderPathRaw: String, mountDelete: Boolean = false, keep: Collection<String> = emptyList()): Int =
        locked("markDescendantsDeleted") {
            beginWrite()
            val folder = PathNormalizer.nfc(folderPathRaw)
            val prefix = if (folder.endsWith("/")) folder else "$folder/"
            // A range, not substr(path, 1, prefix.length): SQLite's substr counts code points and Kotlin's length UTF-16
            // units, so a folder name with a character outside the BMP (an emoji) would match nothing. Under BINARY
            // collation every path under "<folder>/" sorts in ["<folder>/", "<folder>0"), and the range uses the index.
            val upperBound = prefixUpperBound(prefix)
            // [keep] paths are left as they are (the mount keeps rows of unsent edits below a deleted folder).
            val kept = keepPathsJson(keep.map { PathNormalizer.nfc(it) })
            val inRange = "status = 'EXISTS' AND path >= ? AND path < ? AND path NOT IN (SELECT value FROM json_each(?))"
            // Rows that never reached the cloud have nothing to tombstone (see deleteEntry); the rest are tombstoned.
            val dropped =
                conn.prepareStatement("DELETE FROM sync_entries WHERE pending_upload = 1 AND $inRange").use { stmt ->
                    stmt.setString(1, prefix)
                    stmt.setString(2, upperBound)
                    stmt.setString(3, kept)
                    stmt.executeUpdate()
                }
            conn.prepareStatement(
                "UPDATE sync_entries SET status = 'DELETED', last_synced = ?, mount_deleted_at = ? WHERE pending_upload = 0 AND $inRange",
            ).use { stmt ->
                val deletedAt = java.time.Instant.now().toString()
                stmt.setString(1, deletedAt)
                stmt.setString(2, deletedAt.takeIf { mountDelete })
                stmt.setString(3, prefix)
                stmt.setString(4, upperBound)
                stmt.setString(5, kept)
                val tombstoned = stmt.executeUpdate()
                countAlive(-tombstoned - dropped, tombstoned)
                return tombstoned + dropped
            }
        }

    /**
     * The row's status regardless of whether it is alive: null when no row exists. [getEntry] reads
     * the alive view only, so a tombstoned row is invisible there — a tombstone check needs this.
     */
    fun statusOf(pathRaw: String): EntryStatus? =
        read("statusOf") { c ->
            // An alive row wins over a tombstone left at the same path by an earlier delete.
            c.prepareStatement(
                "SELECT status FROM sync_entries WHERE path = ? ORDER BY status = 'EXISTS' DESC LIMIT 1",
            ).use { stmt ->
                stmt.setString(1, PathNormalizer.nfc(pathRaw))
                val rs = stmt.executeQuery()
                return if (rs.next()) EntryStatus.valueOf(rs.getString(1)) else null
            }
        }

    /**
     * Hard-delete an alive row, no tombstone. Only for transitions that are no cloud-side delete: move-source cleanup
     * (the item moved) and pending-upload cleanup (the row never reached the cloud). A delete is tombstoned with
     * [markDeleted], or [setStatusTrashed] when the delta reports it.
     */
    fun deleteEntry(pathRaw: String) {
        locked("deleteEntry") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn.prepareStatement("DELETE FROM sync_entries WHERE path = ? AND status='EXISTS'").use { stmt ->
                stmt.setString(1, path)
                countAlive(-stmt.executeUpdate())
            }
        }
    }

    /**
     * Flip from EXISTS to TRASHED by `remote_id`; true if exactly one row flipped. `WHERE status='EXISTS'` makes
     * concurrent flippers safe: the second sees zero rows and re-emits no cascading work.
     */
    fun setStatusTrashed(remoteId: String): Boolean =
        locked("setStatusTrashed") {
            beginWrite()
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET status='TRASHED', pending_local=NULL WHERE remote_id=? AND status='EXISTS' AND pending_upload=0",
                ).use { stmt ->
                    stmt.setString(1, remoteId)
                    val flipped = stmt.executeUpdate()
                    countAlive(-flipped)
                    return flipped == 1
                }
        }

    /**
     * Remember that a remote change at this alive path is not applied yet ([org.krost.unidrive.sync.model.PendingLocal]).
     * False when no alive row has the path.
     */
    fun setPendingLocal(
        pathRaw: String,
        mark: String,
    ): Boolean =
        locked("setPendingLocal") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn.prepareStatement("UPDATE sync_entries SET pending_local=? WHERE path=? AND status='EXISTS'").use { stmt ->
                stmt.setString(1, mark)
                stmt.setString(2, path)
                return stmt.executeUpdate() == 1
            }
        }

    /** The remote change at this path landed. A no-op when the row is already clear or gone. */
    fun clearPendingLocal(pathRaw: String) {
        locked("clearPendingLocal") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET pending_local=NULL WHERE path=? AND status='EXISTS' AND pending_local IS NOT NULL",
                ).use { stmt ->
                    stmt.setString(1, path)
                    stmt.executeUpdate()
                }
        }
    }

    /** The mark of the alive row at this path, or null. */
    fun pendingLocalMarkAt(pathRaw: String): String? =
        read("pendingLocalMarkAt") { c ->
            c.prepareStatement("SELECT pending_local FROM sync_entries WHERE path=? AND status='EXISTS'").use { stmt ->
                stmt.setString(1, PathNormalizer.nfc(pathRaw))
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
            }
        }

    /** Alive rows that still owe a remote change, with the mark each one carries. Read from the base table. */
    fun pendingLocalMarks(): List<Pair<SyncEntry, String>> =
        read("pendingLocalMarks") { c ->
            c
                .prepareStatement(
                    "SELECT * FROM sync_entries ${sparseIndex("idx_sync_entries_pending_local")} WHERE status='EXISTS' AND pending_local IS NOT NULL",
                ).use { stmt ->
                    stmt.executeQuery().use { rs ->
                        val out = mutableListOf<Pair<SyncEntry, String>>()
                        while (rs.next()) {
                            val mark = rs.getString("pending_local") ?: continue
                            out.add(rs.toSyncEntry() to mark)
                        }
                        out
                    }
                }
        }

    /**
     * Mark a row as permanently failed for download (a stable 404, see [PermanentDownloadFailureException]). The
     * reconciler's recovery loop skips quarantined rows; [clearDownloadQuarantine] clears it when a delta re-reports
     * the remote_id. True if exactly one row flipped.
     */
    fun setDownloadQuarantine(
        remoteId: String,
        at: Instant,
    ): Boolean =
        locked("setDownloadQuarantine") {
            beginWrite()
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET download_quarantined=1, last_error_at=? " +
                        "WHERE remote_id=? AND status='EXISTS' AND pending_upload=0",
                ).use { stmt ->
                    stmt.setString(1, at.toString())
                    stmt.setString(2, remoteId)
                    return stmt.executeUpdate() == 1
                }
        }

    /**
     * Stamps `last_error_at` on the alive row at [pathRaw] after a failed write-back upload, by path (a never-uploaded
     * row's `remote_id` is a `local:` synthetic). Does NOT touch `download_quarantined`: the reconciler's download skip
     * must not fire for an upload condition. `doctor` reads it ([countWriteUploadFailed]). True if one row was stamped.
     */
    fun markUploadFailed(
        pathRaw: String,
        at: Instant,
    ): Boolean =
        locked("markUploadFailed") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET last_error_at=? WHERE path=? AND status='EXISTS'",
                ).use { stmt ->
                    stmt.setString(1, at.toString())
                    stmt.setString(2, path)
                    return stmt.executeUpdate() == 1
                }
        }

    /**
     * Records a provider upload refusal (`<mtime ms>|<size>|<retry-at ms>|<reason>`).
     * Moves local baseline to the stamp unless [keepCloudBaseline] is set on a cloud row.
     */
    fun markUploadRefused(
        pathRaw: String,
        stamp: String,
        keepCloudBaseline: Boolean = false,
    ): Boolean =
        locked("markUploadRefused") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            val takesStamp = if (keepCloudBaseline) "pending_upload=1" else "1"
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET upload_refused=?, " +
                        "local_mtime=CASE WHEN $takesStamp THEN ? ELSE local_mtime END, " +
                        "local_size=CASE WHEN $takesStamp THEN ? ELSE local_size END " +
                        "WHERE path=? AND status='EXISTS'",
                ).use { stmt ->
                    stmt.setString(1, stamp)
                    stmt.setLong(2, stamp.substringBefore('|').toLongOrNull() ?: return false)
                    stmt.setLong(3, stamp.substringAfter('|').substringBefore('|').toLongOrNull() ?: return false)
                    stmt.setString(4, path)
                    return stmt.executeUpdate() == 1
                }
        }

    /**
     * Forgets the refusal of the alive row at [pathRaw], so the next upload of its bytes asks the provider again (a
     * client's own retry). The baseline the refusal stamp moved stays. With [ifStamp], only while it is still that
     * refusal, so a newer one stays. True when one was cleared.
     */
    fun clearUploadRefusal(pathRaw: String, ifStamp: String? = null): Boolean =
        locked("clearUploadRefusal") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            val sql = "UPDATE sync_entries SET upload_refused=NULL WHERE path=? AND status='EXISTS' AND upload_refused IS NOT NULL"
            conn.prepareStatement(sql + if (ifStamp == null) "" else RefusedUploadsSql.IF_STAMP_STILL).use { stmt ->
                stmt.setString(1, path)
                if (ifStamp != null) stmt.setString(2, ifStamp)
                stmt.executeUpdate() == 1
            }
        }

    /**
     * Notes that the cache copy of the alive cloud file row at [pathRaw] holds an edit the cloud has not seen, started
     * from the cloud version [base] (the row's remote token, "" without one; see [SyncEntry.editBase]). Only the first
     * edit sets it: the base stays until an upload lands or a download replaces the copy. True when this call set it.
     */
    fun markEdited(
        pathRaw: String,
        base: String,
    ): Boolean =
        locked("markEdited") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET edit_base=? WHERE path=? AND status='EXISTS' AND is_folder=0 " +
                        "AND pending_upload=0 AND edit_base IS NULL",
                ).use { stmt ->
                    stmt.setString(1, base)
                    stmt.setString(2, path)
                    return stmt.executeUpdate() == 1
                }
        }

    /** Mark a write only while the row read by its caller still names the same file. */
    fun markEditedForWrite(expected: SyncEntry): Boolean =
        locked("markEditedForWrite") {
            beginWrite()
            val current = getEntry(expected.path) ?: return false
            if (current.remoteId != expected.remoteId || current.isFolder) return false
            if (current.remoteId != null) markEdited(current.path, expected.writeToken.orEmpty())
            true
        }

    /** Why the drive refuses an entry by its name: a stable [reason] token and the conflicting [sibling]'s name when known. */
    data class NameBlock(
        val reason: String,
        val sibling: String?,
    )

    /** A blocked row, as [blockedRows] reports it. */
    data class BlockedRow(
        val path: String,
        val isFolder: Boolean,
        val block: NameBlock,
    )

    /**
     * Records that the drive refuses the alive row at [pathRaw] by its NAME (it compares the name as equal to a
     * sibling's although the two differ), and stamps `last_error_at` like any failed upload. Unlike a refused
     * request ([markUploadRefused]) the refusal says nothing about the content, so it is kept per path and an
     * upsert of the row (a successful upload, the folder created at last) clears it, the remote merge's excepted.
     */
    fun markNameBlocked(
        pathRaw: String,
        reason: String,
        sibling: String?,
        at: Instant = Instant.now(),
        requireNoRemoteId: Boolean = false,
    ): Boolean =
        locked("markNameBlocked") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET name_block=?, last_error_at=? WHERE path=? AND status='EXISTS'" +
                        if (requireNoRemoteId) " AND (remote_id IS NULL OR remote_id LIKE 'local:%')" else "",
                ).use { stmt ->
                    stmt.setString(1, "$reason|${sibling ?: ""}")
                    stmt.setString(2, at.toString())
                    stmt.setString(3, path)
                    return stmt.executeUpdate() == 1
                }
        }

    /**
     * Takes the name block off the alive row at [pathRaw] (the clash is over), with the `last_error_at` stamp
     * [markNameBlocked] put, so the upload is not held back as a failed one. True when there was one.
     */
    fun clearNameBlock(pathRaw: String): Boolean =
        locked("clearNameBlock") {
            beginWrite()
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET name_block=NULL, last_error_at=NULL WHERE path=? AND status='EXISTS' AND name_block IS NOT NULL",
                ).use { stmt ->
                    stmt.setString(1, PathNormalizer.nfc(pathRaw))
                    return stmt.executeUpdate() == 1
                }
        }

    /**
     * Every first spelling a daemon run recorded ([recordNameSpelling]), loaded when the hydration layer starts so the
     * name_clash guard answers the same after a restart.
     */
    fun loadNameSpellings(): Map<String, String> =
        locked("loadNameSpellings") {
            conn.prepareStatement("SELECT nfc_path, raw_path FROM name_spellings").use { stmt ->
                stmt.executeQuery().use { rs ->
                    buildMap {
                        while (rs.next()) put(rs.getString(1), rs.getString(2))
                    }
                }
            }
        }

    /**
     * Drops the spellings of names without an alive row. A name that left by other means than the hydration verbs
     * (deleted in the cloud, reaped by a sync) is not forgotten by them, and its record would refuse the other spelling
     * for ever. Returns how many records went.
     */
    fun pruneNameSpellings(): Int =
        locked("pruneNameSpellings") {
            beginWrite()
            conn
                .prepareStatement(
                    "DELETE FROM name_spellings WHERE NOT EXISTS (SELECT 1 FROM alive_entries e WHERE e.path = name_spellings.nfc_path)",
                ).use { it.executeUpdate() }
        }

    /**
     * Records [rawPath] as the spelling a client first used for the name whose NFC form is [nfcPath]. INSERT OR IGNORE:
     * the first spelling wins, as the in-memory guard's putIfAbsent.
     */
    fun recordNameSpelling(
        nfcPath: String,
        rawPath: String,
    ) {
        locked("recordNameSpelling") {
            beginWrite()
            conn.prepareStatement("INSERT OR IGNORE INTO name_spellings (nfc_path, raw_path) VALUES (?, ?)").use { stmt ->
                stmt.setString(1, nfcPath)
                stmt.setString(2, rawPath)
                stmt.executeUpdate()
            }
        }
    }

    /**
     * The name at [nfcPath] and everything below it is gone or moved away: its spellings are free again. The range
     * `>= nfc || '/' and < nfc || '0'` is the subtree ('0' is '/' + 1), without LIKE wildcards.
     */
    fun forgetNameSpellings(nfcPath: String) {
        locked("forgetNameSpellings") {
            beginWrite()
            conn
                .prepareStatement(
                    "DELETE FROM name_spellings WHERE nfc_path=? OR (nfc_path>=?||'/' AND nfc_path<?||'0')",
                ).use { stmt ->
                    stmt.setString(1, nfcPath)
                    stmt.setString(2, nfcPath)
                    stmt.setString(3, nfcPath)
                    stmt.executeUpdate()
                }
        }
    }

    /**
     * The upload of [pathRaw] runs for the client handle [handleId]. Kept until the upload ends ([forgetUploadHandle]),
     * so a daemon that dies before that leaves it and the replay at the next start reports the upload's events under it.
     * A newer submission for the path replaces the record. Written in batches ([UploadHandleBook]: what a crash costs).
     */
    fun recordUploadHandle(
        pathRaw: String,
        handleId: String,
    ) = uploadHandleBook.record(PathNormalizer.nfc(pathRaw), handleId)

    /** The client handle the unfinished upload of [pathRaw] ran for ([recordUploadHandle]), or null. */
    fun uploadHandleOf(pathRaw: String): String? =
        locked("uploadHandleOf") {
            uploadHandleBook.flush()
            conn.prepareStatement("SELECT handle_id FROM upload_handles WHERE path=?").use { stmt ->
                stmt.setString(1, PathNormalizer.nfc(pathRaw))
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
            }
        }

    /** Every recorded client handle of an unfinished upload, by path. */
    fun uploadHandles(): Map<String, String> =
        locked("uploadHandles") {
            uploadHandleBook.flush()
            conn.prepareStatement("SELECT path, handle_id FROM upload_handles").use { stmt ->
                stmt.executeQuery().use { rs -> buildMap { while (rs.next()) put(rs.getString(1), rs.getString(2)) } }
            }
        }

    /**
     * The upload of [handleId] for [pathRaw] has ended (landed, failed for good or cancelled): its record goes. Scoped by
     * path too: two connections can hold the same handle id for different paths, and a record a newer submission wrote
     * under another id stays. Queued like [recordUploadHandle].
     */
    fun forgetUploadHandle(
        pathRaw: String,
        handleId: String,
    ) = uploadHandleBook.forget(PathNormalizer.nfc(pathRaw), handleId)

    /** Drops the records of paths without an alive row: nothing is left to replay under them. Returns how many. */
    fun pruneUploadHandles(): Int =
        locked("pruneUploadHandles") {
            uploadHandleBook.flush()
            beginWrite()
            conn
                .prepareStatement(
                    "DELETE FROM upload_handles WHERE NOT EXISTS (SELECT 1 FROM alive_entries e WHERE e.path = upload_handles.path)",
                ).use { it.executeUpdate() }
        }

    /** The name block recorded by [markNameBlocked] for this alive row, or null. */
    fun nameBlock(pathRaw: String): NameBlock? =
        read("nameBlock") { c ->
            val path = PathNormalizer.nfc(pathRaw)
            // Asked per item on the gather's hot path (RemoteGather): the statement is cached.
            c.cached(NAME_BLOCK_SQL) { stmt ->
                stmt.setString(1, path)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1)?.let { parseNameBlock(it) } else null }
            }
        }

    /** Every alive row blocked by name, ordered by path. */
    fun blockedRows(): List<BlockedRow> =
        read("blockedRows") { c ->
            val out = mutableListOf<BlockedRow>()
            c
                .createStatement()
                .use { stmt ->
                    val rs = stmt.executeQuery(BLOCKED_ROWS_SQL)
                    while (rs.next()) out += BlockedRow(rs.getString(1), rs.getInt(2) == 1, parseNameBlock(rs.getString(3)))
                }
            return out
        }

    fun blockedRowsWithRemoteId(): List<BlockedRow> =
        read("blockedRowsWithRemoteId") { c ->
            val out = mutableListOf<BlockedRow>()
            c
                .createStatement()
                .use { stmt ->
                    val rs = stmt.executeQuery(BLOCKED_ROWS_WITH_REMOTE_ID_SQL)
                    while (rs.next()) out += BlockedRow(rs.getString(1), rs.getInt(2) == 1, parseNameBlock(rs.getString(3)))
                }
            return out
        }

    /**
     * Every alive row as (path, the remote path the provider knows it by, name block or null), for the sweep at start
     * that brings the strict-name blocks in line with the provider's answer.
     */
    fun aliveNameBlockRows(): List<Triple<String, String, String?>> =
        read("aliveNameBlockRows") { c ->
            val out = mutableListOf<Triple<String, String, String?>>()
            c.createStatement().use { stmt ->
                stmt.executeQuery("SELECT path, COALESCE(remote_path, path), name_block FROM alive_entries").use { rs ->
                    while (rs.next()) out += Triple(rs.getString(1), rs.getString(2), rs.getString(3))
                }
            }
            return out
        }

    /**
     * How many alive rows carry a name block whose reason starts with [reasonPrefix] (compared as text, not as a LIKE
     * pattern): one counted query, for a status reply asked every few seconds.
     */
    fun countNameBlocked(reasonPrefix: String): Int =
        read("countNameBlocked") { c ->
            c.cached(COUNT_NAME_BLOCKED_SQL) { stmt ->
                stmt.setString(1, reasonPrefix)
                stmt.setString(2, reasonPrefix)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else 0 }
            }
        }

    /** The nearest proper ancestor folder of [pathRaw] that is blocked by name, or null. */
    fun blockedAncestor(pathRaw: String): String? =
        read("blockedAncestor") { c ->
            val path = PathNormalizer.nfc(pathRaw)
            c.cached(BLOCKED_ANCESTOR_SQL) { stmt ->
                stmt.setString(1, path)
                stmt.setString(2, path)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
            }
        }

    private fun parseNameBlock(stored: String): NameBlock =
        NameBlock(stored.substringBefore('|'), stored.substringAfter('|', "").ifEmpty { null })

    /**
     * The nearest proper ancestor folder of [pathRaw] whose own remote path differs from its path (a folder the drive
     * refused under its local name, landed under a server name): its path and its remote path. Everything beneath such
     * a folder lives beneath its remote path.
     */
    fun remoteAncestor(pathRaw: String): Pair<String, String>? =
        read("remoteAncestor") { c ->
            val path = PathNormalizer.nfc(pathRaw)
            c.cached(REMOTE_ANCESTOR_SQL) { stmt ->
                stmt.setString(1, path)
                stmt.setString(2, path)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) to rs.getString(2) else null }
            }
        }

    /** Every alive folder with a remote path of its own, as (path, remote path): see [remoteAncestor]. */
    fun foldersWithRemotePath(): List<Pair<String, String>> =
        read("foldersWithRemotePath") { c ->
            val out = mutableListOf<Pair<String, String>>()
            c
                .createStatement()
                .use { stmt ->
                    val rs =
                        stmt.executeQuery(
                            "SELECT path, remote_path FROM alive_entries WHERE remote_path IS NOT NULL AND is_folder=1 AND remote_path <> path",
                        )
                    while (rs.next()) out += rs.getString(1) to rs.getString(2)
                }
            return out
        }

    /**
     * Every alive row with a remote id and a remote path of its own, as (path, remote path, remote id). They are few, the
     * rows that hold a duplicate remote item among them.
     */
    fun rowsWithRemotePath(): List<Triple<String, String, String>> =
        read("rowsWithRemotePath") { c ->
            val out = mutableListOf<Triple<String, String, String>>()
            c
                .createStatement()
                .use { stmt ->
                    val rs =
                        stmt.executeQuery(
                            "SELECT path, remote_path, remote_id FROM alive_entries " +
                                "WHERE remote_path IS NOT NULL AND remote_path <> path AND pending_upload = 0",
                        )
                    while (rs.next()) out += Triple(rs.getString(1), rs.getString(2), rs.getString(3))
                }
            return out
        }

    /**
     * A remote item moved: every alive row whose remote path is [oldRemote] or lies beneath it follows to [newRemote],
     * and a remote path that equals its row's path again is dropped (NULL = "the remote path is the path"). Rows with
     * no remote path of their own are untouched: for them the move changed nothing the row records.
     */
    fun rebaseRemotePaths(
        oldRemoteRaw: String,
        newRemoteRaw: String,
    ) {
        locked("rebaseRemotePaths") {
            val oldRemote = PathNormalizer.nfc(oldRemoteRaw).trimEnd('/')
            val newRemote = PathNormalizer.nfc(newRemoteRaw).trimEnd('/')
            if (oldRemote == newRemote) return
            batch {
                conn
                    .prepareStatement(
                        // The row at the old remote path and the range of those beneath it (see [prefixUpperBound]),
                        // each a seek of idx_sync_entries_remote_path_set.
                        "UPDATE sync_entries SET remote_path = ? || substr(remote_path, length(?) + 1) WHERE rowid IN (" +
                            "SELECT rowid FROM sync_entries WHERE status='EXISTS' AND remote_path = ? " +
                            "UNION ALL SELECT rowid FROM sync_entries WHERE status='EXISTS' AND remote_path >= ? AND remote_path < ?)",
                    ).use { stmt ->
                        stmt.setString(1, newRemote)
                        stmt.setString(2, oldRemote)
                        stmt.setString(3, oldRemote)
                        stmt.setString(4, "$oldRemote/")
                        stmt.setString(5, prefixUpperBound("$oldRemote/"))
                        stmt.executeUpdate()
                    }
                conn.createStatement().use { stmt ->
                    stmt.executeUpdate("UPDATE sync_entries SET remote_path = NULL WHERE status='EXISTS' AND remote_path IS NOT NULL AND remote_path = path")
                }
            }
        }
    }

    /**
     * Gives every alive row at or beneath [pathRaw] that has no remote path of its own the one that follows from
     * [remoteRaw], the remote path of [pathRaw] itself (rows beneath a folder that lives under a server name must name
     * it, see [remoteAncestor]). A no-op when the two are equal.
     */
    fun assignRemotePaths(
        pathRaw: String,
        remoteRaw: String,
    ) {
        locked("assignRemotePaths") {
            val path = PathNormalizer.nfc(pathRaw).trimEnd('/')
            val remote = PathNormalizer.nfc(remoteRaw).trimEnd('/')
            if (path == remote) return
            beginWrite()
            conn
                .prepareStatement(
                    // The row at the path and the range of those beneath it, each a seek of idx_sync_entries_path_alive.
                    "UPDATE sync_entries SET remote_path = ? || substr(path, length(?) + 1) WHERE rowid IN (" +
                        "SELECT rowid FROM sync_entries WHERE status='EXISTS' AND path = ? AND remote_path IS NULL " +
                        "UNION ALL SELECT rowid FROM sync_entries WHERE status='EXISTS' AND path >= ? AND path < ? AND remote_path IS NULL)",
                ).use { stmt ->
                    stmt.setString(1, remote)
                    stmt.setString(2, path)
                    stmt.setString(3, path)
                    stmt.setString(4, "$path/")
                    stmt.setString(5, prefixUpperBound("$path/"))
                    stmt.executeUpdate()
                }
        }
    }

    /**
     * Records that no upload of the never-uploaded file row at [pathRaw] has been submitted, and none was possible while
     * the path was kept local, so no cloud write of its bytes can have landed. The caller records it only where it knows
     * that first-hand: the row was made while its path was excluded, or already carried the record and is only
     * restamped. Read by [neverSubmitted]; a row without it is probed when it goes.
     *
     * Any upsert clears it, and every writer of the row's bytes to the cloud calls [clearNeverSubmitted] BEFORE the first
     * provider call, so a crash after the cloud took the bytes leaves a row that is probed. Only a pending file row takes
     * it; true when it was set.
     */
    fun markNeverSubmitted(pathRaw: String): Boolean =
        locked("markNeverSubmitted") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET never_submitted=1 " +
                        "WHERE path=? AND status='EXISTS' AND is_folder=0 AND pending_upload=1",
                ).use { stmt ->
                    stmt.setString(1, path)
                    stmt.executeUpdate() == 1
                }
        }

    /** Ends the record of [markNeverSubmitted], before a first byte of the row is sent to the cloud. True when one was there. */
    fun clearNeverSubmitted(pathRaw: String): Boolean =
        locked("clearNeverSubmitted") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn
                .prepareStatement("UPDATE sync_entries SET never_submitted=NULL WHERE path=? AND status='EXISTS' AND never_submitted IS NOT NULL")
                .use { stmt ->
                    stmt.setString(1, path)
                    stmt.executeUpdate() > 0
                }
        }

    /** Whether the alive row at [pathRaw] carries the record of [markNeverSubmitted]. */
    fun neverSubmitted(pathRaw: String): Boolean =
        read("neverSubmitted") { c ->
            val path = PathNormalizer.nfc(pathRaw)
            c.prepareStatement("SELECT never_submitted FROM sync_entries WHERE path=? AND status='EXISTS'").use { stmt ->
                stmt.setString(1, path)
                val rs = stmt.executeQuery()
                return rs.next() && rs.getInt(1) == 1
            }
        }

    /** The refusal recorded by [markUploadRefused] for this alive row, or null. */
    fun uploadRefusal(pathRaw: String): String? =
        read("uploadRefusal") { c ->
            val path = PathNormalizer.nfc(pathRaw)
            c.prepareStatement("SELECT upload_refused FROM alive_entries WHERE path=?").use { stmt ->
                stmt.setString(1, path)
                val rs = stmt.executeQuery()
                return if (rs.next()) rs.getString(1) else null
            }
        }

    /**
     * Alive rows written locally whose upload failed: still pending upload, with a `last_error_at` stamp. `doctor`
     * warns about them: those files exist only on disk.
     */
    fun countWriteUploadFailed(): Int =
        read("countWriteUploadFailed") { c ->
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery(
                    "SELECT COUNT(*) FROM sync_entries ${sparseIndex("idx_sync_entries_pending_upload")} WHERE status='EXISTS' " +
                        "AND pending_upload=1 AND last_error_at IS NOT NULL",
                )
                rs.next()
                return rs.getInt(1)
            }
        }

    /**
     * Paths of the alive pending-upload file rows with local bytes, whether or not an attempt has failed yet: the rows
     * [SyncEntry.isPendingUpload] names, ordered by path for a deterministic replay. In a mount profile they are the
     * mount's (bytes in the hydration cache), the durable pending-upload set the daemon replays at startup. Rows the
     * LocalScanner wrote (bytes in the sync root) match too, which a profile converted to a mount can still hold; the
     * replay drops those (`HydrationImpl.replayable`).
     */
    fun pendingUploadPaths(): List<String> =
        read("pendingUploadPaths") { c ->
            val out = mutableListOf<String>()
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery("SELECT path FROM sync_entries ${sparseIndex("idx_sync_entries_pending_upload")} WHERE $PENDING_UPLOAD_ROWS ORDER BY path")
                while (rs.next()) out += rs.getString(1)
            }
            return out
        }

    /** The alive rows whose upload the provider refused `parent_gone` for the cloud folder [folder]. */
    fun pathsRefusedParentGone(folder: String): List<String> =
        read("pathsRefusedParentGone") { c ->
            val suffix = "|parent_gone: $folder"
            c.prepareStatement(RefusedUploadsSql.PATHS_REFUSED_PARENT_GONE).use { stmt ->
                stmt.setString(1, suffix)
                val rs = stmt.executeQuery()
                return generateSequence { if (rs.next()) rs.getString(1) to rs.getString(2) else null }.filter { it.second.endsWith(suffix) }.map { it.first }.toList()
            }
        }

    /**
     * One row awaiting upload, as [pendingUploadRows] reports it: when it was written ([lastSynced]), when an upload of
     * it last failed ([lastErrorAt], null = none since), and its [uploadRefusal] and [nameBlock] (null = none).
     */
    data class PendingUploadRow(
        val path: String,
        val lastSynced: Instant,
        val lastErrorAt: Instant?, val uploadRefusal: String? = null, val nameBlock: NameBlock? = null,
    )

    /** One row awaiting upload, for the recovery command: a zero local size with no cache content is the stranded shape. */
    data class PendingRowDetail(
        val path: String,
        val localSize: Long?,
        val lastSynced: Instant,
        val lastErrorAt: Instant?,
    )

    /** [pendingUploadRows] with the local size, for the recovery command. */
    fun pendingRowDetails(): List<PendingRowDetail> =
        read("pendingRowDetails") { c ->
            val out = mutableListOf<PendingRowDetail>()
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery("SELECT path, local_size, last_synced, last_error_at FROM sync_entries ${sparseIndex("idx_sync_entries_pending_upload")} WHERE $PENDING_UPLOAD_ROWS")
                while (rs.next()) {
                    out +=
                        PendingRowDetail(
                            path = rs.getString(1),
                            localSize = rs.getObject(2)?.let { (it as Number).toLong() },
                            lastSynced = IsoInstants.parse(rs.getString(3)),
                            lastErrorAt = rs.getString(4)?.let { IsoInstants.parse(it) },
                        )
                }
            }
            return out
        }

    /**
     * Deletes the row at [path] only while it is a pending-upload row, whatever the caller asked for: a row with a real
     * remote id is the cloud's truth and is never touched here. True when a row went away.
     */
    fun deleteLocalPendingRow(pathRaw: String): Boolean =
        locked("deleteLocalPendingRow") {
            // Without beginWrite() a delete that joins another thread's open batch would roll back with it: the row
            // would come back and the alive count would be wrong.
            beginWrite()
            conn.prepareStatement("DELETE FROM sync_entries WHERE path=? AND $PENDING_UPLOAD_ROWS").use { stmt ->
                stmt.setString(1, PathNormalizer.nfc(pathRaw))
                val deleted = stmt.executeUpdate()
                countAlive(-deleted)
                return deleted > 0
            }
        }

    /**
     * Deletes the alive file row at [path] while it is a pending-upload row without bytes (`is_hydrated=0`): the row of
     * a name a client refused before anything of it reached the engine. A row with a real remote id or a cache copy is
     * never touched here. True when a row went away.
     */
    fun deleteLocalEmptyRow(path: String): Boolean =
        locked("deleteLocalEmptyRow") {
            beginWrite() // same reasoning as deleteLocalPendingRow
            conn
                .prepareStatement(
                    "DELETE FROM sync_entries WHERE path=? AND status='EXISTS' AND pending_upload=1 AND is_folder=0 AND is_hydrated=0",
                ).use { stmt ->
                    stmt.setString(1, PathNormalizer.nfc(path))
                    val deleted = stmt.executeUpdate()
                    countAlive(-deleted)
                    return deleted > 0
                }
        }

    /**
     * The rows [pendingUploadPaths] names, with what the daemon's upload health reads: how long a row has waited (a
     * pending row is written once, so `last_synced` is when its content first existed only here) and whether an attempt
     * failed. Unordered; the caller aggregates.
     */
    fun pendingUploadRows(): List<PendingUploadRow> =
        read("pendingUploadRows") { c ->
            val out = mutableListOf<PendingUploadRow>()
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery("SELECT path, last_synced, last_error_at, upload_refused, name_block FROM sync_entries ${sparseIndex("idx_sync_entries_pending_upload")} WHERE $PENDING_UPLOAD_ROWS")
                while (rs.next()) {
                    out +=
                        PendingUploadRow(
                            path = rs.getString(1),
                            lastSynced = IsoInstants.parse(rs.getString(2)),
                            lastErrorAt = rs.getString(3)?.let { IsoInstants.parse(it) }, uploadRefusal = rs.getString(4), nameBlock = rs.getString(5)?.let(::parseNameBlock),
                        )
                }
            }
            return out
        }

    /**
     * Clear the quarantine flag when a delta reports the same `remote_id` alive (the object is back, or the 404 was
     * transient), so the next reconcile plans the download again. A no-op on rows that are not quarantined.
     */
    fun clearDownloadQuarantine(remoteId: String): Boolean =
        locked("clearDownloadQuarantine") {
            beginWrite()
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET download_quarantined=0, last_error_at=NULL " +
                        "WHERE remote_id=? AND status='EXISTS' AND pending_upload=0 AND download_quarantined=1",
                ).use { stmt ->
                    stmt.setString(1, remoteId)
                    return stmt.executeUpdate() == 1
                }
        }

    /**
     * Flip a TRASHED row back to EXISTS, when a scan reports the `remote_id` alive again; the reconciler then treats it
     * as an arrival.
     *
     * Not over another alive row: a file created at the path meanwhile holds the unique index, and the flip would fail
     * with a constraint violation that every pass repeats. False then, and the cloud item is merged as any delivery is.
     *
     * [unhydrate] also clears `is_hydrated`, for a restored file whose local copy is gone: if the planned download does
     * not run in this pass, a hydrated row without a file would read as a local delete next pass and trash the file
     * again. Unhydrated, it is re-planned as a download.
     */
    fun setStatusExists(
        remoteId: String,
        unhydrate: Boolean = false,
    ): Boolean =
        locked("setStatusExists") {
            beginWrite()
            val hydration = if (unhydrate) ", is_hydrated=0" else ""
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET status='EXISTS', pending_local=NULL$hydration WHERE remote_id=? AND status='TRASHED' " +
                        "AND pending_upload=0 AND NOT EXISTS (SELECT 1 FROM sync_entries o WHERE o.path = sync_entries.path AND o.status='EXISTS')",
                ).use { stmt ->
                    stmt.setString(1, remoteId)
                    val flipped = stmt.executeUpdate()
                    countAlive(flipped)
                    return flipped == 1
                }
        }

    /**
     * Moves alive rows at and below [oldPrefixRaw] to [newPrefixRaw] in [RENAME_CHUNK_ROWS] transactions
     * (clearing the destination first, moving descendants, then the root row). Subtrees outside [skipPrefixes]
     * only; overlapping prefixes run as one step. Inside a manual batch, a concurrent foreign write commits
     * mid-rename.
     */
    fun renamePrefix(
        oldPrefixRaw: String,
        newPrefixRaw: String,
        skipPrefixes: List<String> = emptyList(),
    ) {
        val oldPrefix = PathNormalizer.nfc(oldPrefixRaw)
        val newPrefix = PathNormalizer.nfc(newPrefixRaw)
        val old = if (oldPrefix.endsWith('/')) oldPrefix else "$oldPrefix/"
        val new = if (newPrefix.endsWith('/')) newPrefix else "$newPrefix/"
        // A rename onto itself must not run the destination clean-up below: it would delete the subtree it means to keep.
        if (old == new) return
        val skips =
            skipPrefixes
                .map { PathNormalizer.nfc(it).trimEnd('/') }
                .filter { it.isNotEmpty() }
                .distinct()
        val rename = PrefixRename(old, new, oldPrefix.removeSuffix("/"), newPrefix.removeSuffix("/"), skips)
        val rows = if (new.startsWith(old) || old.startsWith(new)) Int.MAX_VALUE else RENAME_CHUNK_ROWS
        while (true) {
            val clearedBefore = rename.destinationCleared
            val complete =
                try {
                    // batch{}: each step is one transaction (nested in a caller's batch it is part of that one).
                    locked("renamePrefix") { batch { renameStep(rename, rows) } }
                } catch (e: java.sql.SQLException) {
                    // A writer used the gap between two steps to put a row of its own at a path one of ours is going to
                    // (a provider whose remote ids are its paths lists the moved folder under new ids while the old rows
                    // are still here): the moved row wins, as it wins over what was at the destination before the rename.
                    if (!clearedBefore || (e.errorCode and SQLITE_RESULT_MASK) != SQLITE_CONSTRAINT) throw e
                    rename.destinationCleared = true
                    locked("renamePrefix") {
                        batch {
                            if (!coveredBySkip(rename.newRoot, rename.skips)) deleteAliveAt(rename.newRoot)
                            val cleared =
                                if (rename.skips.isEmpty()) {
                                    rewriteBelow(RENAME_CLEAR_IN_THE_WAY_SQL, listOf(rename.new, rename.old), rename.old, rows)
                                } else {
                                    clearInTheWaySkipping(rename, rows)
                                }
                            countAlive(-cleared)
                            renameStep(rename, rows)
                        }
                    }
                }
            if (complete) return
            renameChunkGap()
        }
    }

    /** What a [renamePrefix] is doing: its prefixes and whether the destination has been cleared yet. */
    private class PrefixRename(
        val old: String,
        val new: String,
        val oldRoot: String,
        val newRoot: String,
        val skips: List<String>,
    ) {
        var destinationCleared = false
    }

    /**
     * One transaction of a [renamePrefix]: writes at most [budget] rows and says whether the rename is complete. A step
     * that returns false is called again, possibly after other callers used the database; what it did stays.
     */
    private fun renameStep(
        rename: PrefixRename,
        budget: Int,
    ): Boolean {
        if (rename.skips.isNotEmpty()) return renameStepSkipping(rename, budget)
        var left = budget
        if (!rename.destinationCleared) {
            // The destination root itself and its descendants. Two statements, not `path = ? OR <range>`: the OR turns
            // the range into a scan of every alive row (EXPLAIN QUERY PLAN).
            deleteAliveAt(rename.newRoot)
            val removed = rewriteBelow(RENAME_CLEAR_BELOW_SQL, emptyList(), rename.new, left)
            countAlive(-removed)
            if (removed >= left) return false
            left -= removed
            rename.destinationCleared = true
        }
        // SQL's length(), not Kotlin's (UTF-16 units): substr counts characters.
        val moved = rewriteBelow(RENAME_MOVE_BELOW_SQL, listOf(rename.new, rename.old), rename.old, left)
        if (moved >= left) return false
        // A folder rename moves the folder's own row too (path swap /old -> /new); the statement above matches
        // old + "/" and skips it. The destination was cleared first, so no alive row is in the way.
        conn.prepareStatement("UPDATE sync_entries SET path = ? WHERE status='EXISTS' AND path = ?").use { stmt ->
            stmt.setString(1, rename.newRoot)
            stmt.setString(2, rename.oldRoot)
            stmt.executeUpdate()
        }
        return true
    }

    // [PrefixRename.skips] stay where they are. A row whose new path would land in one of them stays too, so a rename
    // never takes a tree another move still owns by deleting the row there.
    private fun renameStepSkipping(
        rename: PrefixRename,
        budget: Int,
    ): Boolean {
        var left = budget
        if (!rename.destinationCleared) {
            if (!coveredBySkip(rename.newRoot, rename.skips)) deleteAliveAt(rename.newRoot)
            val removed = clearBelowSkipping(rename, left)
            countAlive(-removed)
            if (removed >= left) return false
            left -= removed
            rename.destinationCleared = true
        }
        val moved = moveBelowSkipping(rename, left)
        if (moved >= left) return false
        if (!coveredBySkip(rename.newRoot, rename.skips) && !coveredBySkip(rename.oldRoot, rename.skips)) {
            conn.prepareStatement("UPDATE sync_entries SET path = ? WHERE status='EXISTS' AND path = ?").use { stmt ->
                stmt.setString(1, rename.newRoot)
                stmt.setString(2, rename.oldRoot)
                stmt.executeUpdate()
            }
        }
        return true
    }

    private fun coveredBySkip(
        path: String,
        skips: List<String>,
    ): Boolean = skips.any { path == it || path.startsWith("$it/") }

    private fun skipSql(
        pathExpr: String,
        count: Int,
    ): String =
        if (count == 0) {
            ""
        } else {
            " AND $pathExpr != ? AND NOT ($pathExpr >= ? AND $pathExpr < ?)".repeat(count)
        }

    private fun bindSkips(
        stmt: java.sql.PreparedStatement,
        index: Int,
        skips: List<String>,
    ): Int {
        var at = index
        for (skip in skips) {
            val below = "$skip/"
            stmt.setString(at++, skip)
            stmt.setString(at++, below)
            stmt.setString(at++, prefixUpperBound(below))
        }
        return at
    }

    // The destination expression is bound three times per skip: the `!=` test and each side of the range.
    private fun bindDestSkips(
        stmt: java.sql.PreparedStatement,
        index: Int,
        newPrefix: String,
        oldPrefix: String,
        skips: List<String>,
    ): Int {
        var at = index
        for (skip in skips) {
            val below = "$skip/"
            val upper = prefixUpperBound(below)
            stmt.setString(at++, newPrefix)
            stmt.setString(at++, oldPrefix)
            stmt.setString(at++, skip)
            stmt.setString(at++, newPrefix)
            stmt.setString(at++, oldPrefix)
            stmt.setString(at++, below)
            stmt.setString(at++, newPrefix)
            stmt.setString(at++, oldPrefix)
            stmt.setString(at++, upper)
        }
        return at
    }

    private fun clearBelowSkipping(
        rename: PrefixRename,
        limit: Int,
    ): Int {
        val sql =
            "DELETE FROM sync_entries WHERE rowid IN " +
                "(SELECT rowid FROM sync_entries WHERE status='EXISTS' AND path >= ? AND path < ?" +
                skipSql("path", rename.skips.size) +
                " LIMIT ?)"
        return conn.prepareStatement(sql).use { stmt ->
            stmt.setString(1, rename.new)
            stmt.setString(2, prefixUpperBound(rename.new))
            val at = bindSkips(stmt, 3, rename.skips)
            stmt.setInt(at, limit)
            stmt.executeUpdate()
        }
    }

    private fun moveBelowSkipping(
        rename: PrefixRename,
        limit: Int,
    ): Int {
        val dest = "(? || substr(path, length(?) + 1))"
        val sql =
            "UPDATE sync_entries SET path = ? || substr(path, length(?) + 1) WHERE rowid IN " +
                "(SELECT rowid FROM sync_entries WHERE status='EXISTS' AND path >= ? AND path < ?" +
                skipSql("path", rename.skips.size) +
                skipSql(dest, rename.skips.size) +
                " LIMIT ?)"
        return conn.prepareStatement(sql).use { stmt ->
            stmt.setString(1, rename.new)
            stmt.setString(2, rename.old)
            stmt.setString(3, rename.old)
            stmt.setString(4, prefixUpperBound(rename.old))
            var at = bindSkips(stmt, 5, rename.skips)
            at = bindDestSkips(stmt, at, rename.new, rename.old, rename.skips)
            stmt.setInt(at, limit)
            stmt.executeUpdate()
        }
    }

    private fun clearInTheWaySkipping(
        rename: PrefixRename,
        limit: Int,
    ): Int {
        val dest = "(? || substr(path, length(?) + 1))"
        val sql =
            "DELETE FROM sync_entries WHERE status='EXISTS' AND path IN " +
                "(SELECT ? || substr(path, length(?) + 1) FROM sync_entries WHERE rowid IN " +
                "(SELECT rowid FROM sync_entries WHERE status='EXISTS' AND path >= ? AND path < ?" +
                skipSql("path", rename.skips.size) +
                skipSql(dest, rename.skips.size) +
                " LIMIT ?))" +
                skipSql("path", rename.skips.size)
        return conn.prepareStatement(sql).use { stmt ->
            stmt.setString(1, rename.new)
            stmt.setString(2, rename.old)
            stmt.setString(3, rename.old)
            stmt.setString(4, prefixUpperBound(rename.old))
            var at = bindSkips(stmt, 5, rename.skips)
            at = bindDestSkips(stmt, at, rename.new, rename.old, rename.skips)
            stmt.setInt(at++, limit)
            bindSkips(stmt, at, rename.skips)
            stmt.executeUpdate()
        }
    }

    private fun deleteAliveAt(path: String) {
        conn.prepareStatement("DELETE FROM sync_entries WHERE status='EXISTS' AND path = ?").use { stmt ->
            stmt.setString(1, path)
            countAlive(-stmt.executeUpdate())
        }
    }

    /**
     * Runs [sql] on at most [limit] alive rows whose path starts with [prefix], in path order, and returns how many it
     * changed. [sql] takes the [leading] parameters, then `path >= ? AND path < ? LIMIT ?`. The range (see
     * [prefixUpperBound]) is a seek of the alive-path index; `substr(path, 1, length(?)) = ?` is a scan of every alive row.
     */
    private fun rewriteBelow(
        sql: String,
        leading: List<String>,
        prefix: String,
        limit: Int,
    ): Int =
        conn.prepareStatement(sql).use { stmt ->
            leading.forEachIndexed { i, value -> stmt.setString(i + 1, value) }
            stmt.setString(leading.size + 1, prefix)
            stmt.setString(leading.size + 2, prefixUpperBound(prefix))
            stmt.setInt(leading.size + 3, limit)
            stmt.executeUpdate()
        }

    // The keys of the scan checkpoint ([SCAN_CHECKPOINT_KEYS]) are read and written in the staging file, where the
    // checkpoint commits with its pages; the callers keep asking for them by key.
    fun getSyncState(key: String): String? =
        if (key in SCAN_CHECKPOINT_KEYS) scanStaging.meta(key) else mainSyncState(key)

    private fun mainSyncState(key: String): String? =
        read("getSyncState") { c ->
            c.cached(GET_SYNC_STATE_SQL) { stmt ->
                stmt.setString(1, key)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getString("value") else null }
            }
        }

    /** Persist a related state tuple only when no manual batch is open, without committing another writer's batch. */
    fun trySetSyncStatesWhenIdle(values: Map<String, String>): Boolean =
        locked("trySetSyncStatesWhenIdle") {
            if (batchOwner != null) return@locked false
            batch {
                values.forEach { (key, value) -> setSyncState(key, value) }
            }
            true
        }

    fun setSyncState(
        key: String,
        value: String,
    ) {
        if (key in SCAN_CHECKPOINT_KEYS) {
            scanStaging.setMeta(key, value)
            return
        }
        locked("setSyncState") {
            beginWrite()
            cached(SET_SYNC_STATE_SQL) { stmt ->
                stmt.setString(1, key)
                stmt.setString(2, value)
                stmt.executeUpdate()
            }
        }
    }

    /**
     * Drop every persisted enumeration baseline (the fast-bootstrap stamp and any scan checkpoint), for mirror adopt:
     * the first mirror sync must gather fresh, so the absence of a cloud row can never be read as a delete of a file the
     * old state had not known about.
     */
    fun clearEnumerationBaseline() {
        scanStaging.warmUp() // outside the monitor: the first open of the staging file can pause
        locked("clearEnumerationBaseline") {
            // The checkpoint and its rows first: a crash between the two files then leaves a stamp and no checkpoint
            // (the next gather lists fresh); the other order would leave a checkpoint the stamp no longer invalidates.
            scanStaging.clearAll(reclaim = false)
            beginWrite()
            conn.prepareStatement("DELETE FROM sync_state WHERE key = ?").use { stmt ->
                stmt.setString(1, "last_full_scan")
                stmt.executeUpdate()
            }
        }.also { scanStaging.reclaimSpace() } // outside the monitor, as in resetAll
    }

    fun addPinRule(
        pattern: String,
        pinned: Boolean,
    ) {
        locked("addPinRule") {
            beginWrite()
            conn.prepareStatement("INSERT OR REPLACE INTO pin_rules (pattern, pinned) VALUES (?, ?)").use { stmt ->
                stmt.setString(1, pattern)
                stmt.setInt(2, if (pinned) 1 else 0)
                stmt.executeUpdate()
            }
        }
    }

    fun removePinRule(pattern: String) {
        locked("removePinRule") {
            beginWrite()
            conn.prepareStatement("DELETE FROM pin_rules WHERE pattern = ?").use { stmt ->
                stmt.setString(1, pattern)
                stmt.executeUpdate()
            }
        }
    }

    fun getPinRules(): List<Pair<String, Boolean>> =
        read("getPinRules") { c ->
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery("SELECT pattern, pinned FROM pin_rules")
                val rules = mutableListOf<Pair<String, Boolean>>()
                while (rs.next()) rules.add(rs.getString("pattern") to (rs.getInt("pinned") == 1))
                return rules
            }
        }

    /**
     * Records, before the mount moves [RenameIntent.oldPath] in the cloud, that the row and its cache copy are to end at
     * [RenameIntent.newPath]. Kept until both are there ([clearRenameIntent]): a cache copy that could not follow at
     * once, or a daemon stopped between the cloud move and the row's, is finished from it later (roll forward). One
     * record per old path.
     */
    fun recordRenameIntent(intent: RenameIntent) {
        locked("recordRenameIntent") {
            beginWrite()
            conn.prepareStatement("INSERT OR REPLACE INTO rename_intents (old_path, new_path, remote_id, ghost) VALUES (?, ?, ?, ?)").use { stmt ->
                stmt.setString(1, intent.oldPath)
                stmt.setString(2, intent.newPath)
                stmt.setString(3, intent.remoteId)
                stmt.setInt(4, if (intent.ghost) 1 else 0)
                stmt.executeUpdate()
            }
        }
    }

    /** The renames [recordRenameIntent] recorded and nothing has cleared yet. */
    fun renameIntents(): List<RenameIntent> =
        read("renameIntents") { c ->
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery("SELECT old_path, new_path, remote_id, ghost FROM rename_intents")
                val intents = mutableListOf<RenameIntent>()
                while (rs.next()) {
                    intents += RenameIntent(rs.getString("old_path"), rs.getString("new_path"), rs.getString("remote_id"), rs.getInt("ghost") == 1)
                }
                return intents
            }
        }

    /** The rename of [oldPath] owes nothing any more (or never moved anything). */
    fun clearRenameIntent(oldPath: String) {
        locked("clearRenameIntent") {
            beginWrite()
            conn.prepareStatement("DELETE FROM rename_intents WHERE old_path = ?").use { stmt ->
                stmt.setString(1, oldPath)
                stmt.executeUpdate()
            }
        }
    }

    /**
     * Records, before the mount parks [ReplaceIntent.destPath] at [ReplaceIntent.parkingPath], that a replace-rename of
     * [ReplaceIntent.sourcePath] over it is under way. Kept until the replace is finished (parked file deleted) or undone
     * (parked file back at its name, [clearReplaceIntent]); a daemon stopped in between does either at its next start.
     * One record per parking path.
     */
    fun recordReplaceIntent(intent: ReplaceIntent) {
        locked("recordReplaceIntent") {
            beginWrite()
            conn.prepareStatement(
                "INSERT OR REPLACE INTO replace_intents (parking_path, source_path, dest_path, source_remote_id, dest_remote_id) VALUES (?, ?, ?, ?, ?)",
            ).use { stmt ->
                stmt.setString(1, intent.parkingPath)
                stmt.setString(2, intent.sourcePath)
                stmt.setString(3, intent.destPath)
                stmt.setString(4, intent.sourceRemoteId)
                stmt.setString(5, intent.destRemoteId)
                stmt.executeUpdate()
            }
        }
    }

    /** The replaces [recordReplaceIntent] recorded and nothing has cleared yet. */
    fun replaceIntents(): List<ReplaceIntent> =
        read("replaceIntents") { c ->
            c.createStatement().use { stmt ->
                val rs = stmt.executeQuery("SELECT parking_path, source_path, dest_path, source_remote_id, dest_remote_id FROM replace_intents")
                val intents = mutableListOf<ReplaceIntent>()
                while (rs.next()) {
                    intents +=
                        ReplaceIntent(
                            sourcePath = rs.getString("source_path"),
                            destPath = rs.getString("dest_path"),
                            parkingPath = rs.getString("parking_path"),
                            sourceRemoteId = rs.getString("source_remote_id"),
                            destRemoteId = rs.getString("dest_remote_id"),
                        )
                }
                return intents
            }
        }

    /** The replace that parked a file at [parkingPath] is finished or undone. */
    fun clearReplaceIntent(parkingPath: String) {
        locked("clearReplaceIntent") {
            beginWrite()
            conn.prepareStatement("DELETE FROM replace_intents WHERE parking_path = ?").use { stmt ->
                stmt.setString(1, parkingPath)
                stmt.executeUpdate()
            }
        }
    }

    /**
     * Starts a resumable scan: pages are staged as they arrive, and the staging slice and checkpoint are cleared once the
     * reconciler has consumed the full inventory, so a daemon that crashes mid-scan resumes from the stored marker. Both
     * live in their own file ([ScanStaging]), so a page commits with its marker without holding this database's monitor.
     * Staged rows hold raw cloud identity (uuid, parent uuid, name), not paths: Internxt's `delta()` knows a file's full
     * path only once every folder page has arrived. The `scan_in_progress_*` keys of [getSyncState] are answered from the
     * staging file.
     */
    fun beginScan(initialMarker: String?): String {
        val scanId = UUID.randomUUID().toString()
        scanStaging.begin(scanId, initialMarker)
        return scanId
    }

    /**
     * The active scan checkpoint, if its last persisted page is within [staleThreshold] (measured from the last page, not
     * the start: a full walk of a large account can outlast any threshold while paging steadily). Before the first page,
     * and for a checkpoint without the stamp, the start counts.
     *
     * Also stale when `last_full_scan` was set after the scan started: the cursor advanced underneath it, so the
     * persisted offsets index into a different result set and the next pages would skip items. The cursor commits in this
     * file and the checkpoint in the staging file, so a crash between the two leaves exactly this pair.
     *
     * A stale checkpoint and its staged rows are cleared, and null means "start from scratch".
     */
    fun getActiveScan(staleThreshold: Duration): ActiveScan? {
        val checkpoint = scanStaging.checkpoint()
        val scanId = checkpoint[SCAN_IN_PROGRESS_ID] ?: return null
        val startedAt = checkpoint[SCAN_IN_PROGRESS_STARTED_AT]?.let { runCatching { Instant.parse(it) }.getOrNull() }
        // Staleness is measured from the last persisted page; without one, from the start.
        val lastProgressAt =
            checkpoint[SCAN_IN_PROGRESS_LAST_PROGRESS_AT]?.let { runCatching { Instant.parse(it) }.getOrNull() }
                ?: startedAt
        val lastFullScan = getSyncState("last_full_scan")?.let { runCatching { Instant.parse(it) }.getOrNull() }
        val stale =
            startedAt == null ||
                lastProgressAt == null ||
                Instant.now().isAfter(lastProgressAt.plus(staleThreshold)) ||
                (lastFullScan != null && lastFullScan.isAfter(startedAt))
        if (stale) {
            completeScan(scanId)
            return null
        }
        return ActiveScan(scanId = scanId, marker = checkpoint[SCAN_IN_PROGRESS_MARKER], startedAt = startedAt)
    }

    /**
     * Stage one page and advance the checkpoint marker in one transaction of the staging file. Items are upserted, so a
     * re-issued page does not duplicate rows. Only cloud identity is stored, never the path: a path built per page is
     * partial (folders may arrive later), so the provider re-resolves paths from the folder graph on resume.
     */
    fun persistScanPage(
        scanId: String,
        items: List<CloudItem>,
        marker: String,
    ) {
        scanStaging.persistPage(scanId, items, marker)
    }

    /**
     * The staged rows of a scan as CloudItems, in stable id order, for the provider to merge with the fresh pages. Only
     * the cloud-identity fields are set; `path` is a placeholder `"/" + plainName` that the provider re-resolves. Returns
     * reconciled rows too (the provider needs the whole folder graph); see [loadStagedItemsByReconciled] for one slice.
     */
    fun loadStagedItems(scanId: String): List<CloudItem> = scanStaging.load(scanId, reconciled = null)

    /**
     * [loadStagedItems] a page at a time: at most [limit] rows whose id sorts after [afterId] (null: from the first), for
     * a provider that does not hold a long listing (see [org.krost.unidrive.ScanContext.stagedPage]).
     */
    fun loadStagedPage(
        scanId: String,
        afterId: String?,
        limit: Int,
    ): List<CloudItem> = scanStaging.loadPage(scanId, afterId, limit)

    /**
     * [loadStagedItems] for one slice only, in the same order. After a restart the reconciler re-processes the STAGED rows
     * (`reconciled = false`); the RECONCILED ones were already dispatched and upserted, and reconciling them again could
     * fire a download or upload twice.
     */
    fun loadStagedItemsByReconciled(
        scanId: String,
        reconciled: Boolean,
    ): List<CloudItem> = scanStaging.load(scanId, reconciled)

    /**
     * Flip staged rows to RECONCILED after a page's safe-now actions were dispatched, so a resumed scan skips them.
     * Idempotent.
     */
    fun markStagedReconciled(
        scanId: String,
        remoteIds: Collection<String>,
    ) {
        scanStaging.markReconciled(scanId, remoteIds)
    }

    /**
     * Clear a completed scan's checkpoint and staged rows (see [ScanStaging.clear]); the `sync_entries` rows written by
     * the engine stay. A no-op for an unknown scan id.
     */
    fun completeScan(scanId: String) {
        scanStaging.clear(scanId, SCAN_CLEAR_CHUNK_ROWS) { scanClearChunkGap() }
    }

    // A path prefix is matched exactly, by code points: SQLite's LIKE folds ASCII case, so `/docs/%` also matches rows
    // under `/Docs/` (a case-only folder rename would delete the subtree). Binds the two parameters of [underPrefix].
    private fun java.sql.PreparedStatement.bindPrefix(
        index: Int,
        prefix: String,
    ) {
        setString(index, prefix)
        setString(index + 1, prefixRangeEnd(prefix) ?: prefix)
    }

    /**
     * `path` starts with [prefix], as a range that seeks `idx_sync_entries_path_alive` (`substr(path, 1, length(?)) = ?`
     * reads every alive row). [UNDER_PREFIX] is left for a prefix whose last character has no successor. Two parameters,
     * bound by [bindPrefix].
     */
    private fun underPrefix(prefix: String): String = if (prefixRangeEnd(prefix) == null) UNDER_PREFIX else PATH_IN_RANGE

    /**
     * The exclusive upper bound of the strings that start with [prefix] in BINARY order: its last character advanced by
     * one ([prefixUpperBound] for a prefix that ends with '/'). SQLite compares the UTF-8 bytes, which sort as the code
     * points do, so every string that starts with the prefix sorts in the range and every other one outside it. Null for
     * an empty prefix and for a last character whose successor is no character of its own (a surrogate, U+FFFF).
     */
    private fun prefixRangeEnd(prefix: String): String? {
        val last = prefix.lastOrNull() ?: return null
        if (last in '\uD7FF'..'\uDFFF' || last == '\uFFFF') return null
        return prefix.dropLast(1) + (last + 1)
    }

    // Who last changed the row and when rides on the row, so a writer that carries it through copy() keeps the stamp and
    // only the writer that IS the change sets a new one. NULL both = unknown.
    private fun java.sql.PreparedStatement.bindChangeStamp(entry: SyncEntry) {
        setString(28, entry.changedBy)
        entry.changedAtMs?.let { setLong(29, it) } ?: setNull(29, java.sql.Types.BIGINT)
    }

    internal fun ResultSet.toSyncEntry(): SyncEntry {
        val storedId = getString("remote_id")
        // The storage-layer synthetic key reads back as Kotlin's null `remoteId`: the column says pending, not the key's
        // spelling (an S3 key may start with `local:`).
        val surfacedId = if (getInt("pending_upload") == 1) null else storedId
        return SyncEntry(
            path = getString("path"),
            remotePath = getString("remote_path"),
            remoteId = surfacedId,
            parentUuid = getString("parent_uuid"),
            remoteHash = getString("remote_hash"),
            remoteSize = getLong("remote_size"),
            remoteModified = getString("remote_modified")?.let { IsoInstants.parse(it) },
            localMtime = getLong("local_mtime").let { if (wasNull()) null else it },
            localSize = getLong("local_size").let { if (wasNull()) null else it },
            isFolder = getInt("is_folder") == 1,
            isPinned = getInt("is_pinned") == 1,
            isHydrated = getInt("is_hydrated") == 1,
            lastSynced = IsoInstants.parse(getString("last_synced")),
            status = EntryStatus.valueOf(getString("status")),
            downloadQuarantined = getInt("download_quarantined") == 1,
            lastErrorAt = getString("last_error_at")?.let { IsoInstants.parse(it) },
            localHash = getString("local_hash"),
            cacheBacked = getInt("cache_backed").let { if (wasNull()) null else it == 1 },
            editBase = getString("edit_base"),
            remoteVersion = getString("remote_version"),
            remoteContentId = getString("remote_content_id"),
            changedBy = getString("changed_by"),
            changedAtMs = getLong("changed_at_ms").let { if (wasNull()) null else it },
            uploadDigest = org.krost.unidrive.sync.model.UploadDigest.decode(getString("upload_digest")),
            // The hint columns read as one stored object; a tuple without its fileId reads as none known. hint_size is
            // read as the 64-bit number it is written as (a 32-bit read turns a 2 GiB object's size negative).
            storedObject =
                getString("hint_file_id")?.let { fileId ->
                    getLong("hint_size").let { size ->
                        org.krost.unidrive.StoredObject(
                            id = fileId,
                            bucket = getString("hint_bucket") ?: return@let null,
                            encoding = getString("hint_encrypt_version"),
                            size = size,
                            modifiedRaw = getString("hint_modified"),
                            updatedAt = getString("hint_updated_at")?.let { IsoInstants.parse(it) },
                        )
                    }
                },
        )
    }

    /**
     * The only path to TRASHED / DELETED rows from outside this class: nothing on [StateDatabase] itself returns a
     * non-EXISTS row, so a call through `db.recovery` marks every place that sees tombstones.
     *
     * Its reads go through [read] like every other read, never through a monitor of this object's own, so they never run
     * on the writer connection while another thread is inside a batch or closing it.
     */
    inner class Recovery {
        /** All TRASHED rows. */
        fun trashedEntries(): List<SyncEntry> =
            read("trashedEntries") { c ->
                c.createStatement().use { stmt ->
                    stmt.executeQuery("SELECT * FROM sync_entries WHERE status='TRASHED'").use { rs ->
                        val entries = mutableListOf<SyncEntry>()
                        while (rs.next()) entries.add(rs.toSyncEntry())
                        entries
                    }
                }
            }

        /** All rows regardless of status, for diagnostic dumps. */
        fun allEntriesAnyStatus(): List<SyncEntry> =
            read("allEntriesAnyStatus") { c ->
                c.createStatement().use { stmt ->
                    stmt.executeQuery("SELECT * FROM sync_entries").use { rs ->
                        val entries = mutableListOf<SyncEntry>()
                        while (rs.next()) entries.add(rs.toSyncEntry())
                        entries
                    }
                }
            }

        /**
         * The cloud ids of rows deleted through the mount at or after [since]. A remote enumeration reap also
         * tombstones DELETED rows, but must not hide a later remote restore. ISO text compares only to the second,
         * so the bound is cut to the second and lowered by one: a tombstone a moment older than [since] may still
         * count, never the reverse.
         */
        fun recentlyDeletedRemoteIds(since: java.time.Instant): Set<String> =
            read("recentlyDeletedRemoteIds") { c ->
                val bound = since.truncatedTo(java.time.temporal.ChronoUnit.SECONDS).minusSeconds(1).toString()
                c.prepareStatement(
                    "SELECT remote_id FROM sync_entries WHERE status = 'DELETED' AND pending_upload = 0 AND mount_deleted_at >= ?",
                ).use { stmt ->
                    stmt.setString(1, bound)
                    stmt.executeQuery().use { rs ->
                        val ids = HashSet<String>()
                        while (rs.next()) ids.add(rs.getString(1))
                        ids
                    }
                }
            }

        /** Lookup by remote_id across all statuses — needed for the un-trash decision path. */
        fun getEntryByRemoteIdAnyStatus(remoteId: String): SyncEntry? =
            read("getEntryByRemoteIdAnyStatus") { c ->
                c.prepareStatement("SELECT * FROM sync_entries WHERE remote_id = ? AND pending_upload = 0").use { stmt ->
                    stmt.setString(1, remoteId)
                    stmt.executeQuery().use { rs -> if (rs.next()) rs.toSyncEntry() else null }
                }
            }
    }

    companion object {
        private val log = LoggerFactory.getLogger(StateDatabase::class.java)

        private const val SNAPSHOT_DIR_PREFIX = org.krost.unidrive.FrozenNames.DRYRUN_SNAPSHOT_DIR_PREFIX

        /** Rows one transaction removes when the staged rows of a scan cannot be dropped as a table (see [ScanStaging.clear]). */
        internal const val SCAN_CLEAR_CHUNK_ROWS = 5_000

        /**
         * Rows one transaction of a [renamePrefix] clears or moves: the measured knee of hold time against commits (a
         * commit costs more than the rows of a smaller step).
         */
        internal const val RENAME_CHUNK_ROWS = 1_000

        /** Rows one chunk of [markDeletedChunked] flips: the merge's knee size. */
        internal const val DELETE_CHUNK_ROWS = 1_000

        /** How many rows one step of [scanAliveRows] reads under the monitor. */
        internal const val ALIVE_SCAN_CHUNK_ROWS = 5_000

        // The steps of a [renamePrefix]: the first LIMIT alive rows whose path is in a range (see [prefixUpperBound]).
        private const val RENAME_CLEAR_BELOW_SQL =
            "DELETE FROM sync_entries WHERE rowid IN " +
                "(SELECT rowid FROM sync_entries WHERE status='EXISTS' AND path >= ? AND path < ? LIMIT ?)"
        private const val RENAME_MOVE_BELOW_SQL =
            "UPDATE sync_entries SET path = ? || substr(path, length(?) + 1) WHERE rowid IN " +
                "(SELECT rowid FROM sync_entries WHERE status='EXISTS' AND path >= ? AND path < ? LIMIT ?)"

        // The alive rows at the paths those rows are going to (leading parameters: the new prefix, the old prefix).
        private const val RENAME_CLEAR_IN_THE_WAY_SQL =
            "DELETE FROM sync_entries WHERE status='EXISTS' AND path IN " +
                "(SELECT ? || substr(path, length(?) + 1) FROM sync_entries WHERE rowid IN " +
                "(SELECT rowid FROM sync_entries WHERE status='EXISTS' AND path >= ? AND path < ? LIMIT ?))"

        // SQLite result codes: the low byte of an extended code is the primary one, 19 is SQLITE_CONSTRAINT.
        private const val SQLITE_RESULT_MASK = 0xFF
        private const val SQLITE_CONSTRAINT = 19

        // The alive file rows awaiting upload with local bytes: by the `pending_upload` column, not a key like `local:`.
        // A query that must not walk the table names idx_sync_entries_pending_upload ([sparseIndex]).
        internal const val PENDING_UPLOAD_ROWS = "status='EXISTS' AND pending_upload=1 AND is_folder=0 AND is_hydrated<>0"

        /**
         * The rows blocked by name, ordered by path. `ORDER BY path` alone lets SQLite walk the whole path index to get
         * the order (before it has statistics), reading every row under the monitor on each call. The unary plus keeps
         * the order but ends the use of that index, so the partial index of the few blocked rows answers.
         */
        internal const val BLOCKED_ROWS_SQL =
            "SELECT path, is_folder, name_block FROM alive_entries WHERE name_block IS NOT NULL ORDER BY +path"

        internal const val BLOCKED_ROWS_WITH_REMOTE_ID_SQL =
            "SELECT path, is_folder, name_block FROM alive_entries " +
                "WHERE name_block IS NOT NULL AND remote_id IS NOT NULL AND remote_id NOT LIKE 'local:%' " +
                "AND substr(name_block, 1, 17) <> 'name_incompatible' ORDER BY +path"

        /** [StateDatabase.aliveCount] before the alive rows have been counted. */
        private const val ALIVE_COUNT_UNKNOWN = -1

        /** Most prepared statements kept (see [StatementCache]); the hot calls use about eight texts. */
        private const val STATEMENT_CACHE_LIMIT = 32

        /** Most read-only connections beside the writer (4 x 8 MiB of page cache beside the writer's 64 MiB). */
        internal const val READER_CONNECTIONS = 4

        /** Page cache of a reader connection, in KiB. */
        private const val READER_PAGE_CACHE_KIB = 8_192

        /** Most prepared statements a reader keeps; it runs the lookups only. */
        private const val READER_STATEMENT_CACHE_LIMIT = 16

        /** How long [close]'s checkpoint waits for a reader of another connection. */
        private const val CLOSE_CHECKPOINT_WAIT_MS = 1_000

        // The pause before each try to open the file (see [openWritable]): about 1.7 s in all.
        private val OPEN_RETRY_PAUSES_MS = longArrayOf(0, 200, 500, 1_000)

        /** The sync_state key that records the one compaction of the file ([compactOnce]). */
        internal const val COMPACTED_KEY = "compacted_at"

        /** The SQLite files of a state.db besides the file itself: the WAL, its index, and a rollback journal. */
        fun sidecarNames(stateDbName: String = "state.db"): List<String> = listOf("$stateDbName-wal", "$stateDbName-shm", "$stateDbName-journal")

        // The SQL of the calls that go through [cached]; the text is the cache key.
        private const val GET_ENTRY_SQL = "SELECT * FROM alive_entries WHERE path = ?"
        private const val GET_ENTRY_BY_REMOTE_ID_SQL = "SELECT * FROM alive_entries WHERE remote_id = ? AND pending_upload = 0"
        private val ENTRIES_BY_PATHS_SQL = inLookupSql("SELECT * FROM alive_entries WHERE path")
        private val ENTRIES_BY_REMOTE_IDS_SQL = inLookupSql("SELECT * FROM alive_entries WHERE pending_upload = 0 AND remote_id")
        private const val NAME_BLOCK_SQL = "SELECT name_block FROM alive_entries WHERE path=?"
        private const val COUNT_NAME_BLOCKED_SQL = "SELECT COUNT(*) FROM alive_entries WHERE name_block IS NOT NULL AND substr(name_block, 1, length(?)) = ?"
        private const val BLOCKED_ANCESTOR_SQL =
            "SELECT path FROM alive_entries WHERE name_block IS NOT NULL AND is_folder=1 " +
                "AND length(path) < length(?) AND substr(?, 1, length(path) + 1) = path || '/' " +
                "ORDER BY length(path) DESC LIMIT 1"
        private const val GET_SYNC_STATE_SQL = "SELECT value FROM sync_state WHERE key = ?"
        private const val SET_SYNC_STATE_SQL = "INSERT OR REPLACE INTO sync_state (key, value) VALUES (?, ?)"

        // What an upsert needs to know first, in one statement: the alive rows at its path under another remote id (they
        // are evicted, see upsertEntry), and the row under its own remote id, if any, with its status. Two seeks of two
        // indexes; `path = ? AND ... OR remote_id = ?` would not promise that.
        private const val UPSERT_PROBE_SQL =
            "SELECT remote_id, status, pending_upload FROM sync_entries WHERE path=? AND status='EXISTS' AND remote_id<>? " +
                "UNION ALL SELECT remote_id, status, pending_upload FROM sync_entries WHERE remote_id=?"
        private const val UPSERT_ENTRY_SQL =
            "INSERT OR REPLACE INTO sync_entries " +
                "(remote_id, parent_uuid, path, remote_path, remote_hash, remote_size, remote_modified, " +
                "local_mtime, local_size, is_folder, is_pinned, is_hydrated, last_synced, status, " +
                "download_quarantined, last_error_at, local_hash, cache_backed, edit_base, remote_version, remote_content_id, " +
                "hint_file_id, hint_bucket, hint_encrypt_version, hint_size, hint_modified, hint_updated_at, " +
                "changed_by, changed_at_ms, pending_local, pending_upload, upload_digest) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, " +
                "(SELECT pending_local FROM sync_entries WHERE remote_id=? AND path=? AND status='EXISTS'), ?, ?)"

        // The same, with the refusal stamp, the name block and pending_local of the row it replaces carried over: a
        // same-path merge must not drop them.
        private const val UPSERT_ENTRY_KEEPING_MARKS_SQL =
            "INSERT OR REPLACE INTO sync_entries " +
                "(remote_id, parent_uuid, path, remote_path, remote_hash, remote_size, remote_modified, " +
                "local_mtime, local_size, is_folder, is_pinned, is_hydrated, last_synced, status, " +
                "download_quarantined, last_error_at, local_hash, cache_backed, edit_base, remote_version, remote_content_id, " +
                "hint_file_id, hint_bucket, hint_encrypt_version, hint_size, hint_modified, hint_updated_at, " +
                "changed_by, changed_at_ms, pending_local, upload_refused, name_block, pending_upload, upload_digest) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, " +
                "(SELECT pending_local FROM sync_entries WHERE remote_id=? AND path=? AND status='EXISTS'), " +
                "(SELECT upload_refused FROM sync_entries WHERE remote_id=? AND path=? AND status='EXISTS'), " +
                "(SELECT name_block FROM sync_entries WHERE remote_id=? AND path=? AND status='EXISTS'), ?, ?)"

        // The download hint's columns, moved as one tuple wherever the row is written.
        private val HINT_COLUMNS =
            listOf("hint_file_id", "hint_bucket", "hint_encrypt_version", "hint_size", "hint_modified", "hint_updated_at")

        /** `path` starts with the bound prefix, exactly (see [bindPrefix]): two parameters, both the prefix. A scan. */
        private const val UNDER_PREFIX = "substr(path, 1, length(?)) = ?"

        /** `path` starts with the bound prefix, as a range (see [underPrefix]): the prefix and its range end. */
        private const val PATH_IN_RANGE = "path >= ? AND path < ?"

        // The folder part of `path`, up to and including its last '/' (`/a/b.txt` -> `/a/`, `/x` -> `/`): rtrim strips
        // the trailing characters that occur in the path without its slashes, never the '/' itself. SQLite counts
        // characters, so names outside the BMP work. The expression of `idx_sync_entries_dir_alive`; SQLite uses the
        // index only for exactly this text.
        private const val PARENT_DIR_OF_PATH = "rtrim(path, replace(path, '/', ''))"

        private const val REMOTE_ANCESTOR_SQL =
            "SELECT path, remote_path FROM alive_entries WHERE remote_path IS NOT NULL AND is_folder=1 AND remote_path <> path " +
                "AND length(path) < length(?) AND substr(?, 1, length(path) + 1) = path || '/' " +
                "ORDER BY length(path) DESC LIMIT 1"

        /** The direct children of a path: one parameter, the folder with its trailing '/' (the root: `/`). */
        internal const val DIRECT_CHILDREN_BY_PATH = "SELECT * FROM alive_entries WHERE $PARENT_DIR_OF_PATH = ?"

        // [foldersWithoutContentIds]: the folder expression and alive predicate are those of
        // `idx_sync_entries_dir_alive`, so the folders come in index order from the bound, one seek per page.
        private const val FOLDERS_WITHOUT_CONTENT_IDS =
            "SELECT DISTINCT $PARENT_DIR_OF_PATH AS dir FROM sync_entries " +
                "WHERE status='EXISTS' AND $PARENT_DIR_OF_PATH > ? AND is_folder=0 AND remote_content_id IS NULL " +
                "AND remote_id IS NOT NULL AND pending_upload=0 ORDER BY dir LIMIT ?"

        /**
         * The lookup by effective remote path (`COALESCE(remote_path, path) = ?`) as two seeks, both parameters the
         * remote path. Two rows match only for duplicate remote items: the twin's row keeps the canonical path in
         * `remote_path` under a longer, decorated local path, so the shortest path is the row that holds the name.
         */
        internal const val BY_REMOTE_PATH =
            "SELECT * FROM (" +
                "SELECT * FROM alive_entries WHERE remote_path = ? " +
                "UNION ALL SELECT * FROM alive_entries WHERE path = ? AND remote_path IS NULL" +
                ") ORDER BY length(path) LIMIT 1"

        /** Extra room required beyond the source size before a snapshot is attempted. */
        private const val SNAPSHOT_SPACE_FACTOR = 1.2

        /**
         * Creates a consistent throwaway copy via `VACUUM INTO` (`--dry-run`) using a read-only connection.
         * Deleted on [StateDatabase.close] or by [sweepStaleSnapshots] after [staleAfter].
         */
        fun snapshotOf(
            source: Path,
            tempRoot: Path = Path.of(System.getProperty("java.io.tmpdir")),
            staleAfter: Duration = Duration.ofHours(24),
            usableSpace: (Path) -> Long = { Files.getFileStore(it).usableSpace },
        ): StateDatabase {
            Files.createDirectories(tempRoot)
            sweepStaleSnapshots(tempRoot, staleAfter)
            // The copy lists every path, so the folder is owner-only (on Windows it would inherit the temp folder's ACL).
            val dir = org.krost.unidrive.io.createOwnerOnlyTempDirectory(tempRoot, SNAPSHOT_DIR_PREFIX)
            val copy = dir.resolve("state.db")
            try {
                // The staging file and its WAL are copied in the same pass. Leaving them out of this check
                // under-counts, and a short disk then fails inside SQLite instead of on this path.
                val staging = source.resolveSibling(SCAN_STAGING_FILE_NAME)
                val stagingWal = source.resolveSibling("$SCAN_STAGING_FILE_NAME-wal")
                fun bytesOf(path: Path): Long = if (Files.isRegularFile(path)) Files.size(path) else 0L
                val bytes = bytesOf(source) + bytesOf(staging) + bytesOf(stagingWal)
                if (bytes > 0 && usableSpace(dir) < (bytes * SNAPSHOT_SPACE_FACTOR).toLong()) {
                    throw IllegalStateException(
                        "Not enough free space in '$tempRoot' to preview against a copy of state.db " +
                            "(${bytes / 1_048_576} MB needed). Free some space, or use --reset --dry-run for a blank preview.",
                    )
                }
                if (Files.exists(source)) {
                    // Build the source URI from Path.toUri() (percent-encoded):
                    // a raw file: URI truncated at characters like space or '#'
                    // silently opened an EMPTY phantom database instead of the
                    // source. mode=ro is parsed from the query and becomes the
                    // OPEN_READONLY flag; busy_timeout waits out a daemon that
                    // is mid-commit instead of failing the dry-run with
                    // SQLITE_BUSY.
                    val srcUri = "jdbc:sqlite:${source.toAbsolutePath().toUri()}?mode=ro&busy_timeout=5000"
                    DriverManager.getConnection(srcUri).use { c ->
                        readSchemaVersionOf(c)?.let { recorded ->
                            check(recorded <= SCHEMA_VERSION) {
                                "state.db was written by a newer Universal Drive (schema $recorded, this build supports $SCHEMA_VERSION)."
                            }
                        }
                        c.createStatement().use { it.execute("VACUUM INTO '${copy.toAbsolutePath().toString().replace('\\', '/').replace("'", "''")}'") }
                    }
                }
                // The staged scan too, so the preview resumes the scan the real run would resume.
                if (Files.exists(staging)) {
                    DriverManager.getConnection("jdbc:sqlite:${staging.toAbsolutePath().toUri()}?mode=ro&busy_timeout=5000").use { c ->
                        val target = copy.resolveSibling(SCAN_STAGING_FILE_NAME).toAbsolutePath().toString().replace('\\', '/').replace("'", "''")
                        c.createStatement().use { it.execute("VACUUM INTO '$target'") }
                    }
                }
                val db = StateDatabase(copy, disposableFile = copy)
                db.initialize()
                val hook = Thread { runCatching { dir.toFile().deleteRecursively() } }
                runCatching { Runtime.getRuntime().addShutdownHook(hook) }.onSuccess { db.snapshotShutdownHook = hook }
                return db
            } catch (e: Exception) {
                runCatching { dir.toFile().deleteRecursively() }
                throw e
            }
        }

        /**
         * Copies the database at [source] into the new file [target] with `VACUUM INTO` through a read-only connection:
         * consistent while another connection (the daemon) holds writes, and one file without sidecars. The copy is not
         * opened or migrated. `sync --reset` and `refresh --reset` keep the state they clear this way.
         */
        fun copyInto(
            source: Path,
            target: Path,
        ) {
            DriverManager.getConnection("jdbc:sqlite:${source.toAbsolutePath().toUri()}?mode=ro&busy_timeout=5000").use { c ->
                val into = target.toAbsolutePath().toString().replace('\\', '/').replace("'", "''")
                c.createStatement().use { it.execute("VACUUM INTO '$into'") }
            }
        }

        private fun readSchemaVersionOf(c: Connection): Int? =
            try {
                c.prepareStatement("SELECT value FROM sync_state WHERE key=?").use { st ->
                    st.setString(1, SCHEMA_VERSION_KEY)
                    st.executeQuery().use { rs -> if (rs.next()) rs.getString(1).toIntOrNull() else null }
                }
            } catch (e: java.sql.SQLException) {
                // A damaged file is not "no schema version": that would read as an older unidrive.
                if (StateDbCorruptException.isCorruption(e)) throw e
                null // no sync_state table yet: an empty or brand-new file
            }

        /** Deletes snapshot directories left in [tempRoot] by a process that was killed before it could clean up. */
        fun sweepStaleSnapshots(
            tempRoot: Path,
            staleAfter: Duration = Duration.ofHours(24),
        ) {
            val cutoff = Instant.now().minus(staleAfter)
            runCatching {
                Files.newDirectoryStream(tempRoot, "$SNAPSHOT_DIR_PREFIX*").use { dirs ->
                    for (d in dirs) {
                        if (Files.isDirectory(d) && Files.getLastModifiedTime(d).toInstant().isBefore(cutoff)) {
                            runCatching { d.toFile().deleteRecursively() }
                        }
                    }
                }
            }
        }

        // 1 = path primary key, no tombstones; 2 = remote_id primary key with status, parent_uuid and the alive view.
        // A column that an older build's upsert would reset bumps the number (an INSERT OR REPLACE writes only the
        // columns that build knows, so it would NULL the rest); an older build then refuses the file at open (the guard
        // in bootstrapSchema), and an older file gets the columns it lacks, its rows kept. A table of its own
        // (rename_intents and the like) does not bump it.
        // 3 = the columns added at 2 (download_quarantined through remote_content_id, see createTables).
        // 4 = the download hint's six columns (hint_file_id through hint_updated_at).
        internal const val SCHEMA_VERSION: Int = 5 // 5: pending_upload, see PendingUploadMigration
        internal const val SCHEMA_VERSION_KEY: String = "schema_version"

        // The keys of the resumable-scan checkpoint, read and written through
        // getSyncState/setSyncState and stored in the staging file. Public so
        // tests can inject + assert directly without grepping the .kt source.
        const val SCAN_IN_PROGRESS_ID: String = "scan_in_progress_id"
        const val SCAN_IN_PROGRESS_MARKER: String = "scan_in_progress_marker"
        const val SCAN_IN_PROGRESS_STARTED_AT: String = "scan_in_progress_started_at"

        /** The instant of the last page the scan persisted; [getActiveScan] measures staleness from it, else from the start. */
        const val SCAN_IN_PROGRESS_LAST_PROGRESS_AT: String = "scan_in_progress_last_progress_at"
        internal val SCAN_CHECKPOINT_KEYS =
            setOf(SCAN_IN_PROGRESS_ID, SCAN_IN_PROGRESS_MARKER, SCAN_IN_PROGRESS_STARTED_AT, SCAN_IN_PROGRESS_LAST_PROGRESS_AT)

        /** One `?` per checkpoint key, for the `IN (...)` of the main file's staging drop. */
        private val checkpointKeyPlaceholders: String = SCAN_CHECKPOINT_KEYS.joinToString(", ") { "?" }

        /** The file of the resumable scan's staged rows and checkpoint, next to `state.db` (see [ScanStaging]). */
        const val SCAN_STAGING_FILE_NAME: String = "scan-staging.db"

        /** The staging file and the sidecars SQLite keeps next to it in WAL mode. */
        fun stagingFileNames(): List<String> = listOf(SCAN_STAGING_FILE_NAME, "$SCAN_STAGING_FILE_NAME-wal", "$SCAN_STAGING_FILE_NAME-shm")
    }
}

/** The numbers of [StateDatabase.statusAggregates]. */
data class StatusAggregates(
    val sparseFiles: Int,
    val remoteBytes: Long,
    val pendingBytes: Long,
    val hydratedBytes: Long,
)

/**
 * Snapshot of an in-progress remote scan: enough to decide between resume and start-from-scratch on the next pass.
 * [marker] is opaque to the engine: the provider parses it into its pagination cursor.
 */
data class ActiveScan(
    val scanId: String,
    val marker: String?,
    val startedAt: Instant,
)
