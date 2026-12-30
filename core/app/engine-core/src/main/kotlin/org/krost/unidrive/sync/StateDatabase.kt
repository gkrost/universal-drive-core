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
 * Persistence layer for the sync state.
 *
 * Schema invariants (enforced by [createTables] and the [Recovery] split):
 * - `remote_id` is the primary key (Internxt UUID, or a `local:<uuid4>`
 *   synthetic for pending-upload rows that have no cloud identity yet).
 * - `path` is unique only among alive rows (partial unique index `WHERE
 *   status='EXISTS'`), so trashing `/foo` and re-creating a different file
 *   at the same path is a clean INSERT, not a UNIQUE violation.
 * - `parent_uuid` references another row's `remote_id` (no FK enforced;
 *   relink happens lazily as ancestors arrive). NULL = drive root.
 * - `status` is one of EXISTS / TRASHED / DELETED. The sync loop reads only
 *   via [getEntry] / [getAllEntries] / [getEntriesByPrefix] / etc., which
 *   query the `alive_entries` view; tombstones are reachable only via
 *   [recovery]. This is the compiler-enforced split — there is no method
 *   on `StateDatabase` that returns a non-EXISTS row.
 * - Neither tombstone says whether the bytes are recoverable: TRASHED is
 *   written when a remote delta reports the deletion, DELETED when the
 *   engine itself deletes or reaps the row, and the provider may have
 *   routed either to its own trash (archive#151). Recovery asking "can this be
 *   restored?" must consult the provider's trash; the status only says
 *   which side noticed.
 *
 * Upgrade story: [schemaVersion] starts at the constant [SCHEMA_VERSION].
 * A pre-redesign DB (sync_state present without `schema_version`) drops
 * `sync_entries` and recreates with the new shape; the next scan repopulates.
 */
class StateDatabase(
    private val dbPath: Path,
    // UD-738: when true, open an in-memory SQLite DB instead of a file-backed
    // one. Used by `--reset --dry-run` to plan against a clean slate without
    // touching the on-disk state.db. dbPath is retained for callers that
    // still want to know "where the real one lives" but is not used for the
    // connection URL.
    internal val inMemory: Boolean = false,
    // A throwaway on-disk copy made by [snapshotOf]; close() deletes it.
    private val disposableFile: Path? = null,
    // Open the existing file read-only (SQLite mode=ro) for commands that only report: no mkdir, no
    // schema stamp, no migration. A file without a current schema is refused instead of rebuilt, and
    // every write fails. Missing file: refused, and none is created.
    private val readOnly: Boolean = false,
    // Where the connections come from: the xerial JDBC driver on desktop, the app's own SQLite on Android.
    internal val connector: StateDatabaseConnector = JdbcStateDatabaseConnector,
    // Test seam: the busy timeout a connection waits for the write lock (the BEGIN IMMEDIATE regression test).
    private val busyTimeoutMs: Int = SqliteConnections.BUSY_TIMEOUT_MS,
) {
    /** True when this database can be discarded without losing real state (in-memory shadow or snapshot copy). */
    val isDisposable: Boolean get() = inMemory || disposableFile != null
    internal val isWritable: Boolean get() = !readOnly

    /** Path of the backing file (for a snapshot: the copy, not the source it was taken from). */
    val file: Path get() = dbPath

    private var _conn: Connection? = null
    private var openedSchemaCookie: Long? = null // SQLite's schema cookie as the writable connection opened, before the bootstrap
    internal val conn: Connection
        get() = _conn ?: error("StateDatabase not initialized — call initialize() first")

    // The thread that opened the manual batch ([beginBatch]) holding the connection's one SQLite
    // transaction, or null when no manual batch is open. SQLite has no per-thread transactions, so every
    // other thread's write would silently join it (archive#300); [beginWrite] uses this to tell them apart.
    // Both fields are guarded by the instance monitor; [read] also reads [batchOwner] without it, to ask whether the
    // calling thread owns the batch, which only that thread can make true.
    @Volatile internal var batchOwner: Thread? = null
        private set

    // True while another thread's write has closed the open batch's transaction (the batch is still open
    // for its owner, which reopens a transaction on its next write).
    private var batchSuspended: Boolean = false

    // The number of alive rows (what [getEntryCount] answers), kept in step with every write that changes it, so that
    // asking is a read of this field and not a scan of the table: the scan was two per enumeration pass, 128 ms each on a
    // 388,000-row table, held under the monitor (archive#983). Guarded by the monitor, like the connection. [ALIVE_COUNT_UNKNOWN]
    // until counted: the next [getEntryCount] counts once. Every write that changes the number of alive rows says by
    // how much ([countAlive]); a write that cannot say sets the number back to unknown ([forgetAliveCount]).
    internal var aliveCount: Int = ALIVE_COUNT_UNKNOWN
    internal val deadRows = DeadRowCount() // the DELETED rows, kept the same way (gkrost/universal-drive-core#1503)
    internal val committedRows = CommittedRows({ readers != null }) { openReader() } // both counts as last committed, for status

    // The file's `data_version` when [aliveCount] was counted: SQLite changes it whenever ANOTHER connection (the CLI,
    // a second process, another StateDatabase on the file) commits to the file, never for this connection's own commits.
    // A different value means the number may be stale: it is counted again.
    internal var aliveCountVersion: Long = 0

    // [aliveCount] when the transaction of the open manual batch began (or was reopened after a foreign write closed
    // it): what [rollbackBatch] puts back.
    private var aliveCountAtTransactionStart: Int = ALIVE_COUNT_UNKNOWN

    // [aliveCountVersion] at the same moment: a count taken since is of another table than [aliveCountAtTransactionStart].
    private var aliveCountVersionAtTransactionStart: Long = 0

    // How many times the table was counted since this object was made: the scans a test can see, whatever the clock says.
    internal var tableCounts: Int = 0
        private set

    // Test seam (archive#149): fired after a top-level [batch] has COMMITTED, before control
    // returns to the caller. Lets the sync tests observe filesystem side effects that
    // must happen outside the transaction (the reap's cache eviction). Public, not internal,
    // since archive#560 U2: the class lives in :app:engine-core and the tests that use the seam
    // drive SyncEngine in :app:sync. Production code never sets it.
    var batchCommitHook: (() -> Unit)? = null

    // Test seam (gkrost/unidrive-cli#439): how many times [commitBatch] has ended a transaction with a real commit,
    // so a test can count the commits of a pass that commits by time. Public for the same reason as [batchCommitHook].
    @Volatile
    var manualBatchCommits: Long = 0
        private set

    // Runs between the chunks of a staged-row delete (see [ScanStaging.clear]), outside its transaction and its lock.
    // The pause lets a reader that queued on the lock during the chunk take it before the next chunk starts (a monitor
    // is not fair: its last owner would otherwise walk in again). A test replaces it.
    internal var scanClearChunkGap: () -> Unit = { Thread.yield() }

    // The resumable scan's staged rows and checkpoint: a file of their own next to this one (in memory for an in-memory
    // database, a copy in the snapshot's folder for a snapshot), with a lock of their own.
    internal val scanStaging =
        ScanStaging(if (inMemory) null else dbPath.resolveSibling(SCAN_STAGING_FILE_NAME), connector, readOnly)

    // Runs between the steps of a [renamePrefix], outside the transaction and, unless the caller holds it, outside the
    // monitor, for the reason given at [scanClearChunkGap]. A test replaces it to look at the database between steps.
    internal var renameChunkGap: () -> Unit = { Thread.yield() }

    // Runs between the steps of [scanAliveRows], outside the monitor, for the reason given at [scanClearChunkGap].
    internal var aliveScanChunkGap: () -> Unit = { Thread.yield() }

    val recovery: Recovery = Recovery()

    // Per method: how long its calls waited for the instance monitor and how long they held it (see [locked]).
    internal val holds = MonitorHolds()

    // gkrost/unidrive-cli#1085: the client handles of unfinished uploads, kept in memory and written in batches.
    internal val uploadHandleBook = UploadHandleBook(this)

    // The prepared statements of the hot calls, by SQL text. Guarded by the monitor, like the connection they belong to.
    private val statements = StatementCache(STATEMENT_CACHE_LIMIT)

    // The read-only connections the reads of a thread without a batch run on (see [read]); null where there are none.
    // Set and cleared under the monitor, read without it.
    @Volatile private var readers: ReaderPool? = null

    // The reader this thread has borrowed for the read it is in, for a read nested in it (see [read]).
    private val borrowedReader = ThreadLocal<CachingConnection?>()

    // How many readers [initialize] allows; a test lowers it.
    internal var readerPoolSize: Int = READER_CONNECTIONS

    // Test seams: how many prepared statements are cached, and the value of a PRAGMA on the connection.
    internal fun cachedStatementCount(): Int = synchronized(this) { statements.size }

    internal fun pragma(name: String): String =
        synchronized(this) {
            conn.createStatement().use { stmt -> stmt.executeQuery("PRAGMA $name").use { rs -> rs.next(); rs.getString(1) } }
        }

    /**
     * Runs [body] with the instance monitor held: what `@Synchronized` did for each public method, plus the measure of
     * the hold. The time from the first line to the acquisition is the wait, from the acquisition to the release the
     * hold; both go to [holds] after the monitor is given back, so the measure never lengthens a hold. A call made while
     * this thread holds the monitor already (a method used from within a [batch]) is part of the outer call's hold and
     * is not measured on its own.
     */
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

    /**
     * Runs [body] with the prepared statement for [sql] (the cached one, or a new one), its parameters cleared, and gives it
     * back to the cache afterwards. [body] binds every parameter, executes, and CLOSES its result sets before it returns:
     * an open cursor keeps the read lock, which stops every other connection's commit. A statement whose [body] failed is
     * closed, not given back. Call it with the monitor held, and let [body] return its value (a `return` out of it would
     * skip the give-back and merely close the statement).
     */
    private inline fun <R> cached(
        sql: String,
        body: (PreparedStatement) -> R,
    ): R = writerConnection().cached(sql, body)

    // The writer connection with its statements, for the reads that run on it (see [read]). Call it with the monitor held.
    private fun writerConnection() = CachingConnection(conn, statements)

    /**
     * Runs the read [body] on a connection: one of the [readers] when the thread holds no batch, so the read neither
     * waits for the monitor nor sees another thread's open batch (it sees the last commit); the writer connection, under
     * the monitor ([locked]), when the thread holds the monitor (a call from within a [batch] or another locked call) or
     * owns the open manual batch ([beginBatch]), so it reads its own writes; and the writer connection as well where
     * there are no readers (in memory, a snapshot, read-only, a file SQLite did not switch to WAL). A read nested in a
     * read on a reader (a lookup from a [scanAliveRows] visit) uses the same reader. The wait for a reader and the time it
     * is kept go to [holds] like a monitor's, marked as a reader's.
     */
    private inline fun <T> read(
        method: String,
        body: (CachingConnection) -> T,
    ): T {
        val pool = readers?.takeUnless { Thread.holdsLock(this) || batchOwner === Thread.currentThread() }
        val nested = borrowedReader.get()
        val outermost = pool != null && nested == null
        val requested = if (outermost) System.nanoTime() else 0L
        // A pool closed meanwhile (the database is closing) lends nothing: the read then meets the closed writer.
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
            // A damaged file is its own failure (#581): neither an older schema nor a locked file.
            if (!inMemory && StateDbCorruptException.isCorruption(e)) throw StateDbCorruptException(dbPath, e)
            throw e
        }
    }

    private fun openAndBootstrap() {
        // The writable open pauses between its tries (up to 1.7 s, see [openWritable]); it runs before the monitor is
        // taken, so a thread that calls into this database meanwhile waits for nothing but its own turn (#531).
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
                    // A refused open (archive#323) must not leak the connection it opened.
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

    // The writable connection with its settings. The first statements after a process died with the file open in WAL
    // mode fail on Windows until the dead process's mapping of the -shm file is gone (SQLITE_IOERR_TRUNCATE; seen with a
    // halted test writer: an open some 10 ms later failed as well, one 200 ms later did not), so a few tries a little
    // apart before the failure is the caller's.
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

    /**
     * WAL: a reader in another connection (a CLI command reading the whole table) no longer fails this connection's
     * commits with SQLITE_BUSY, and a small commit costs a fifth of one with a rollback journal (archive#951). `synchronous=FULL`
     * keeps every commit durable across a power loss, as the rollback journal did: a pending-upload row is the only
     * record of an edit the cloud has not seen. The mode is persistent (an older build keeps running in it). A throwaway
     * copy stays in its journal mode. [SqliteConnections] applies this, tolerating a refused switch.
     */
    private fun connectionSettings() =
        SqliteConnections.Settings(
            synchronous = if (isDisposable) null else SqliteConnections.Synchronous.FULL,
            wal = !isDisposable,
            cacheKib = SqliteConnections.PAGE_CACHE_KIB,
            journalSizeLimitBytes = SqliteConnections.JOURNAL_SIZE_LIMIT_BYTES,
            busyTimeoutMs = busyTimeoutMs,
        )

    /**
     * The WAL holds commits the file does not have yet, so it and its index are the current user's only, like state.db.
     * SQLite creates them at the first transaction after the open (the schema check above) and removes them at the last
     * close; a checkpoint only truncates the WAL, so they keep these permissions while this connection is open.
     */
    private fun restrictSidecars() = SqliteConnections.restrictSidecars(connector, dbPath, includeMainFile = false, log = log)

    // Readers for a writable file in WAL mode only. With a rollback journal a reader would hold up the writer's commits
    // (SQLITE_BUSY after the busy timeout) instead of reading beside them, so such a file keeps its one connection, as
    // do a database in memory and a snapshot copy.
    private fun readerPoolFor(): ReaderPool? {
        if (readOnly || isDisposable) return null
        if (!pragma("journal_mode").equals("wal", ignoreCase = true)) return null
        return ReaderPool(readerPoolSize) { openReader() }
    }

    // A read-only connection with a small page cache that refuses every write even if the driver let one through.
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

    // No more reads on the readers: the idle ones close now, a lent one when its read is done. Called with the monitor
    // held; it never waits for a reader, whose read may itself be waiting for the monitor.
    private fun closeReaders() {
        val pool = readers ?: return
        readers = null
        pool.close(); committedRows.close()
    }

    // Test seams: whether reads can run beside the writer, how many readers are open and the most that ever were, and a
    // reader connection lent to [body] (null when there are none).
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
            StateDbSchemaCheck.admit(dbPath, recorded, c, connector) // never migrated from here (#845)
        } catch (e: Throwable) {
            runCatching { c.close() }
            throw e
        }
        _conn = c
        conn.autoCommit = true
    }

    fun close() {
        locked("close") {
            uploadHandleBook.flush() // gkrost/unidrive-cli#1085: a stop leaves every handle record on file
            // The readers first: the writer is then the last connection, and its checkpoint can empty the WAL.
            closeReaders()
            statements.clear()
            scanStaging.close()
            _conn?.takeIf { !it.isClosed }?.let { c ->
                // Moves the WAL into the file and empties it (waits a second at most for another connection's reader), so a copy of state.db is complete.
                if (!readOnly && !isDisposable && StateDbSchemaCheck.changedSince(c, openedSchemaCookie)) {
                    // #384 (measured in docs/dev/findings/state-db-optimize-page-size.md): the default `PRAGMA optimize`
                    // records the planner statistics before the checkpoint, so the next start reads them from the file —
                    // never a plain ANALYZE or an optimize mask, which analyse fully. Since SQLite 3.54 the bundled driver
                    // writes sqlite_stat4 even for the default form (3.53 wrote only sqlite_stat1), and with sqlite_stat4
                    // present every bound lookup recompiles (the findings measured 37 -> 173 us and a 3-8x slower merge),
                    // so the table is dropped again and only its sqlite_stat1 rows stay. A failure is logged and ignored —
                    // the statistics come from a later close.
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
     * Rewrites the file once when more than a quarter of its pages are free (`VACUUM`): the staged listing of a large
     * drive used to leave a third of a 434 MB file free, with the live rows scattered over the rest (archive#951 measured 17.6 s
     * and 266 MB for that file). Once per file: the time is recorded under [COMPACTED_KEY], and a file that has it is
     * never rewritten again. Skipped while a manual batch is open, and when the folder has less free space than twice
     * the logical database (`page_count * page_size`, plus the current `-wal` if it is there): the rewrite and the WAL
     * it writes. The main file stays smaller than that until a checkpoint. A failed rewrite (another connection
     * reading) leaves the file as it was and the next start asks again. For the daemon's start, before it serves: the
     * rewrite holds the file alone.
     * Returns whether the file was rewritten.
     */
    fun compactOnce(usableSpace: (Path) -> Long = { Files.getFileStore(it).usableSpace }): Boolean =
        locked("compactOnce") {
            if (getSyncState(COMPACTED_KEY) != null) return@locked false
            if (!rewriteIfFragmented(usableSpace, "once")) return@locked false
            setSyncState(COMPACTED_KEY, Instant.now().toString())
            true
        }

    /**
     * [compactOnce] without its once-per-file rule, for callers that have just freed many rows (a reset, a purge of
     * tombstones). Logged as "Rewrote ... [whenText]". Returns whether the file was rewritten.
     */
    internal fun rewriteIfFragmented(
        usableSpace: (Path) -> Long = { Files.getFileStore(it).usableSpace },
        whenText: String = "after a bulk removal",
    ): Boolean =
        locked("rewriteIfFragmented") {
            if (readOnly || isDisposable || batchOwner != null) return@locked false
            StateRewrite.rewrite(this, conn, { statements.clear() }, usableSpace, whenText)
        }

    // Without planner statistics (none before the first clean close) SQLite answers a question about few rows by reading every alive
    // one (#1710), so the query names its index. Not on a read-only open: the file can be older than the index.
    private fun sparseIndex(name: String): String = if (readOnly) "" else "INDEXED BY $name"

    /** Runs [body] on the writer connection inside one transaction, with the monitor held (the purge of tombstones, see TombstonePurge.kt). */
    internal fun <T> withWriter(
        method: String,
        body: (Connection) -> T,
    ): T = locked(method) { batch { body(conn) } }

    // gkrost/unidrive-cli#1085, [UploadHandleBook.flush]: [withWriter], returning null when the database is not open (nothing
    // run), true when the transaction was the call's own (committed), false when [body] joined one of this thread's ([batch], [beginBatch]).
    internal fun writeUploadHandles(body: (Connection) -> Unit): Boolean? =
        locked("flushUploadHandles") {
            if (_conn?.isClosed != false) return@locked null
            beginWrite()
            conn.autoCommit.also { batch { body(conn) } }
        }

    private var snapshotShutdownHook: Thread? = null

    fun resetAll() {
        scanStaging.warmUp() // outside the monitor: the first open of the staging file can pause (#531)
        locked("resetAll") {
            // sync_state also holds the schema stamp. Wiping it without restamping makes the
            // next open read this file as a pre-redesign database and drop sync_entries (archive#411),
            // so the restamp shares the transaction with the deletes. The staged scan goes first, in its own file: a
            // scan that finds no checkpoint starts again, while a checkpoint left over the reset would resume a listing
            // the reset has discarded.
            scanStaging.clearAll(reclaim = false)
            batch {
                conn.createStatement().use { stmt ->
                    stmt.executeUpdate("DELETE FROM sync_entries")
                    stmt.executeUpdate("DELETE FROM sync_state")
                }
                stampSchemaVersion()
                aliveCount = 0; deadRows.set(0)
            }
        }.also { scanStaging.reclaimSpace() } // outside the monitor: the staging's rewrite syncs to disk (#531, #865)
    }

    /**
     * [resetAll] for a profile whose mount may hold writes that have not reached the cloud: the rows that
     * still await upload stay, and everything else (the other rows, the tombstones, `sync_state`) is cleared
     * exactly as [resetAll] clears it, in one transaction: a failure leaves rows and `sync_state` as they were.
     *
     * A row awaits upload when [pendingUploadPaths] names it. A file row is also kept when [alsoKeep] says so;
     * it is asked about every other alive FILE row (never a folder, never a row that is kept already), so the
     * caller can name the rows whose local copy holds an edit the cloud has not seen (an upload under way, a
     * hydration-cache copy newer than the row's watermark: `RemoteEnumeration.ReapGuards.holdsUnsyncedEdit`).
     * It runs inside the transaction with the database locked, once per such row (every file row of a large
     * drive: hundreds of thousands), so it must be cheap for most rows; if it throws, nothing is cleared but the
     * staged scan, which goes first (as in [resetAll]) and only means that the next scan starts again.
     *
     * Returns the number of rows kept.
     */
    fun resetKeepingPending(alsoKeep: (SyncEntry) -> Boolean = { false }): Int {
        scanStaging.warmUp() // outside the monitor: the first open of the staging file can pause (#531)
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
                // sync_state holds the schema stamp too: restamp in the same transaction (see resetAll, archive#411).
                conn.createStatement().use { stmt -> stmt.executeUpdate("DELETE FROM sync_state") }
                stampSchemaVersion()
                // Every row left is one of the alive rows [keep] names, each by its primary key.
                aliveCount = keep.size; deadRows.set(0)
                keep.size
            }
        }.also { scanStaging.reclaimSpace() } // outside the monitor, as in resetAll
    }

    /**
     * Three bootstrap cases (acceptance criterion: upgrade path):
     * 1. `sync_state` missing entirely → fresh install. Create everything
     *    from the new schema and stamp `schema_version`.
     * 2. `sync_state` present, no `schema_version` row → pre-redesign DB.
     *    DROP TABLE sync_entries and recreate with the new shape; the next
     *    scan repopulates. `sync_state` and `pin_rules` are preserved.
     * 3. `sync_state` present with `schema_version=SCHEMA_VERSION` → nothing
     *    to do beyond ensuring objects exist (CREATE IF NOT EXISTS is safe).
     *    An older stamp (2) gets the columns it lacks from [createTables] and is
     *    stamped [SCHEMA_VERSION]; a newer one is refused before any write.
     */
    @Synchronized
    private fun bootstrapSchema() {
        val syncStateExists = tableExists("sync_state")
        val recordedVersion = if (syncStateExists) readSchemaVersion() else null
        if (syncStateExists && recordedVersion == null) {
            // Case 2: pre-redesign DB. Drop sync_entries; the new schema
            // below recreates it. Drop any old indexes the previous shape
            // owned so SQLite's auto-recreation on CREATE TABLE doesn't
            // collide with stale objects.
            conn.createStatement().use { stmt ->
                stmt.executeUpdate("DROP TABLE IF EXISTS sync_entries")
            }
        }
        recordedVersion?.let {
            // archive#323: an older jar must never stamp the version downward — the
            // next upgrade would believe nothing changed and skip migrations. Refuse
            // before any write (mirrors the read-only and snapshot guards).
            check(it <= SCHEMA_VERSION) {
                "state.db was written by a newer Universal Drive (schema $it, this build supports $SCHEMA_VERSION); " +
                    "upgrade Universal Drive or use a different state db."
            }
        }
        createTables()
        // Schema 5 (#845), one transaction that stamps itself; a new file has the column from createTables. One more probe, like
        // the twenty createTables makes: files whose stamp is current but lack a column (the additive-column fixtures) still migrate.
        val migrated = recordedVersion != null && PendingUploadMigration.needed(conn)
        if (migrated) PendingUploadMigration.run(conn, ::stampSchemaVersion)
        dropMainFileStaging()
        // The stamp is a write in autocommit: the most common open — an up-to-date
        // file — must not write (see dropMainFileStaging). Only an unstamped or older file is stamped.
        if (!migrated && recordedVersion != SCHEMA_VERSION) stampSchemaVersion()
    }

    // The staged scan used to live in this file (a `scan_staging` table, the checkpoint in the `scan_state` keys of
    // [SCAN_CHECKPOINT_KEYS]); it has a file of its own now ([scanStaging]). Both go, in one transaction; a scan that was
    // in flight starts again, its staged rows are not carried over. Idempotent: on a migrated or new file there is
    // nothing to drop.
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
            // Partial unique index on path — only alive rows compete. Trashing
            // /foo and re-creating a different file at the same path is now
            // INSERT-clean.
            stmt.executeUpdate(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_sync_entries_path_alive
                    ON sync_entries(path) WHERE status='EXISTS'
            """,
            )
            // gkrost/unidrive-cli#845: the pending rows, by path. A schema 4 file gets the column and this index from
            // PendingUploadMigration; until then it has no column, so no index here.
            if (columnExists("sync_entries", "pending_upload")) {
                stmt.executeUpdate("CREATE INDEX IF NOT EXISTS idx_sync_entries_pending_upload ON sync_entries(path) WHERE status='EXISTS' AND pending_upload=1")
            }
            // No query asks for the children of a parent_uuid (listings go by path, see listDirectChildren), and the
            // column is NULL on the alive rows of a large drive: the (parent_uuid, status) index cost every upsert a
            // write and 7 MB on a 372,000-row file for nothing (archive#951). An older file loses it at its next open.
            stmt.executeUpdate("DROP INDEX IF EXISTS idx_sync_entries_parent_alive")
            stmt.executeUpdate(
                """
                CREATE INDEX IF NOT EXISTS idx_sync_entries_path_lower_alive
                    ON sync_entries(path COLLATE NOCASE) WHERE status='EXISTS'
            """,
            )
            // The alive_entries VIEW is the only surface the sync loop reads
            // from. Recovery flows hit sync_entries directly.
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
            // Permanent-failure quarantine columns on `sync_entries`: an additive
            // column with no schema_version bump because the columns carry safe
            // defaults (0 / NULL) so any pre-quarantine row reads as
            // "not quarantined", which is the correct initial state. The
            // CREATE TABLE above already includes them for fresh installs.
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
            // archive#115: canonical REMOTE path for XDG locale-aliased rows. Mirrors
            // the additive-column pattern above — no schema_version bump
            // because the column carries a safe default (NULL = remote path
            // equals `path`), so any pre-archive#115 row reads as non-aliased, which
            // is the correct, byte-identical-to-today initial state. Existing
            // deployed state.db files open unchanged: the ADD COLUMN runs once
            // when the column is missing, every existing row's remote_path is
            // NULL, and the effective-remote-path = `remote_path ?: path`
            // semantic collapses to today's `path`-only behaviour. The CREATE
            // TABLE above already includes it for fresh installs.
            if (!columnExists("sync_entries", "remote_path")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN remote_path TEXT",
                )
            }
            // archive#396: SHA-256 of the local bytes the engine last wrote or sent, for
            // providers with no remote content hash. Same additive-column pattern —
            // no schema_version bump, NULL = "unknown" so every pre-archive#396 row keeps
            // today's mtime+size behaviour until the engine next transfers the file.
            // The CREATE TABLE above already includes it for fresh installs.
            if (!columnExists("sync_entries", "local_hash")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN local_hash TEXT",
                )
            }
            // archive#449: where the row's local baseline lives (see SyncEntry.cacheBacked). NULL = unknown, 1 = the
            // hydration cache copy, 0 = not the cache copy. Same additive pattern, no schema_version bump.
            // The CREATE TABLE above includes it for fresh installs.
            if (!columnExists("sync_entries", "cache_backed")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN cache_backed INTEGER",
                )
            }
            // archive#493: the provider refused the upload of this row's content as a request (PermanentUploadFailureException).
            // Hydration stores the content stamp, retry deadline and reason. Same additive pattern, no schema_version bump:
            // NULL = not refused, which is every older row. Any upsert of the row clears it, a successful upload included.
            if (!columnExists("sync_entries", "upload_refused")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN upload_refused TEXT")
            }
            // The drive refuses this entry by its NAME (it compares the name as equal to a sibling's), as
            // `<reason>|<sibling name or empty>`: see [markNameBlocked]. Same additive pattern, no schema_version bump:
            // NULL = not blocked, which is every older row. Any upsert of the row (INSERT OR REPLACE) clears it, a
            // successful upload or a folder created at last included.
            if (!columnExists("sync_entries", "name_block")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN name_block TEXT")
            }
            // archive#1070/#1069: the cloud version an unsynced edit in the mount's cache copy started from (see
            // SyncEntry.editBase). Same additive pattern, no schema_version bump: NULL = no unsynced edit is known,
            // which is every older row. Unlike the two columns above it is carried by SyncEntry, so a merge's
            // copy() keeps it and only the upload that lands (or a download that replaces the copy) clears it.
            if (!columnExists("sync_entries", "edit_base")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN edit_base TEXT")
            }
            // The provider's write token of the recorded version, apart from the content hash (see
            // SyncEntry.remoteVersion). Same additive pattern, no schema_version bump, no backfill: NULL = none known,
            // which is every older row until its item is delivered or uploaded again; the token is then remote_hash.
            if (!columnExists("sync_entries", "remote_version")) {
                stmt.executeUpdate(
                    "ALTER TABLE sync_entries ADD COLUMN remote_version TEXT",
                )
            }
            // A remote reap also marks a row DELETED. Only a delete initiated through the mount may hide a
            // provider listing that still reports the item. Old rows have no such provenance.
            if (!columnExists("sync_entries", "mount_deleted_at")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN mount_deleted_at TEXT")
            }
            // gkrost/unidrive-cli#164: the provider's name for the bytes of the recorded version, where remote_hash is no content
            // hash (see SyncEntry.remoteContentId). Same additive pattern, no schema_version bump, nothing filled here: NULL = none
            // known, which is every older row until its item is delivered, read or uploaded again, or a mount fills it once from a
            // listing of its folder (gkrost/unidrive-cli#202, foldersWithoutContentIds); remote_hash decides alone meanwhile.
            if (!columnExists("sync_entries", "remote_content_id")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN remote_content_id TEXT")
            }
            // gkrost/unidrive-cli#585: durable proof that no upload of this never-uploaded row was ever submitted (see
            // [markNeverSubmitted]). Same additive pattern, no schema_version bump, and no backfill: NULL = unknown, which is
            // every older row, every row an upsert wrote and every row an older build's upsert reset. Unknown is the safe
            // reading (the cloud is asked), so a reset costs a round trip and nothing else.
            if (!columnExists("sync_entries", "never_submitted")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN never_submitted INTEGER")
            }
            // A remote delete, rename, or new folder the delta will not deliver again, still not applied locally.
            // NULL = nothing pending. Same additive pattern, no schema_version bump: every older row reads as nothing pending.
            if (!columnExists("sync_entries", "pending_local")) {
                stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN pending_local TEXT")
            }
            // gkrost/unidrive-cli#849: who last changed the row and when the engine saw it (SyncEntry.changedBy); #1018 item 16: what its upload sent
            // (SyncEntry.uploadDigest). Additive, no schema_version bump, no backfill: NULL = unknown, every older row; an older build's upsert resets them to it.
            for (col in listOf("changed_by TEXT", "changed_at_ms INTEGER", "upload_digest TEXT")) if (!columnExists("sync_entries", col.substringBefore(' '))) stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN $col")
            // gkrost/unidrive-cli#414: the download hint the row carries (SyncEntry.storedObject): the stored object of
            // the version the row records, so a download after a daemon restart seeds the provider's in-memory hint from
            // the row and skips the metadata call it would otherwise pay per file. Unlike the additive columns above,
            // these bump SCHEMA_VERSION (now 4, the #269/#337 rule): a build that does not know them resets them on every
            // INSERT OR REPLACE, and the row's downloads would pay the call again without anything saying so. The six
            // columns move as one tuple: they are written in lockstep with the version the row takes, and a tuple missing
            // its fileId (the pre-#414 default) reads as none known.
            for (hint in HINT_COLUMNS) {
                if (!columnExists("sync_entries", hint)) {
                    stmt.executeUpdate("ALTER TABLE sync_entries ADD COLUMN $hint")
                }
            }
            stmt.executeUpdate(
                "CREATE INDEX IF NOT EXISTS idx_sync_entries_mount_deleted_at ON sync_entries(mount_deleted_at) " +
                    "WHERE mount_deleted_at IS NOT NULL",
            )
            // The rows that carry a remote path of their own (the server name of an entry the drive refused under its
            // local name) and the rows blocked by name are few, and every mount operation asks for the nearest ancestor
            // of its path among them. Partial indexes keep that question proportional to those rows, not to the table.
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
            stmt.executeUpdate(RefusedUploadsSql.CREATE_INDEX) // the few refused rows, for ParentBackOffers (#1162)
            stmt.executeUpdate(DELETED_ROWS_INDEX) // the tombstones by date, for the purge's selection (#607)
            // Every item a gather brings is looked up by its effective remote path (getEntryByRemotePath), as two seeks
            // ([BY_REMOTE_PATH]): the few rows with a remote path of their own by idx_sync_entries_remote_path_set, the
            // rest by idx_sync_entries_path_alive. The index of the expression COALESCE(remote_path, path) it replaces
            // held the same keys as the path index while remote_path is NULL (48 MB on a 372,000-row file, written by
            // every upsert, archive#951); an older file loses it at its next open.
            stmt.executeUpdate("DROP INDEX IF EXISTS idx_sync_entries_remote_path_alive")
            // The folder of each alive row (its path up to and including the last '/': rtrim strips the trailing
            // characters that are not '/'), so a listing seeks its children instead of walking every row under the
            // folder: the root of a 372,000-row drive took 147 ms under the monitor, 0.6 ms with this index (archive#951,
            // about 8% more work per merged row). An existing file gets it at its next open.
            stmt.executeUpdate(
                """
                CREATE INDEX IF NOT EXISTS idx_sync_entries_dir_alive
                    ON sync_entries($PARENT_DIR_OF_PATH) WHERE status='EXISTS'
            """,
            )
        }
    }

    /**
     * PRAGMA-driven column-presence probe. The idempotency guard for the
     * additive-column migrations: CREATE TABLE IF NOT
     * EXISTS does not pick up new columns on an existing table, so the
     * ADD COLUMN runs only when the column is missing. Matches SQLite's
     * `IF NOT EXISTS` semantic for ALTER TABLE, which the SQLite version
     * we ship doesn't expose natively.
     */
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
     * Run [block] inside a single SQLite transaction. All writes inside the block share one
     * fsync instead of one per statement. Nested calls are no-ops (autoCommit already false).
     * Called while another thread's manual batch is open, the block still gets a transaction of its
     * own (see [beginBatch]).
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
                // Throwable, not Exception: the finally below turns auto-commit back on, and JDBC commits the open
                // transaction then, so an Error (out of memory, stack overflow) escaping the block would commit what
                // the block had written so far.
                try {
                    conn.rollbackTransaction()
                } catch (rollbackFailure: java.sql.SQLException) {
                    e.addSuppressed(rollbackFailure)
                }
                // Nothing the block did to the table stays, so nothing it did to the number does either.
                restoreAliveCount(countBefore, versionBefore)
                throw e
            } finally {
                conn.autoCommit = true
                if (committed) batchCommitHook?.invoke()
            }
        }

    /**
     * Begin a manual transaction (for suspend callers that can't use the [batch] lambda).
     *
     * The batch belongs to the calling thread: a write from any other thread (an IPC hydration verb while
     * the engine is in Pass 1) never joins it. That write first commits the transaction as it stands,
     * runs and commits on its own, and the batch continues in a new transaction on its owner's next
     * write (archive#300). A SQLite connection has one transaction, so a rollback therefore discards only what
     * the owner wrote since the last such interruption; with no other writer a batch is atomic as before.
     * Only the owner's calls belong to the batch, so a coroutine that begins it must keep writing on the
     * same thread (`runBlocking` does); on a different thread its writes commit one by one. Opening a
     * second batch from another thread while one is open fails: there is only one transaction to own.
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

    /**
     * True when the calling thread owns the open manual batch ([beginBatch]): a write it makes joins that transaction,
     * costs no commit of its own, and must stay on this thread to keep doing so (see [StateGroupCommit]).
     */
    fun ownsOpenBatch(): Boolean = batchOwner === Thread.currentThread()

    /** Commit a manual transaction started by [beginBatch] (from whichever thread ends it). */
    fun commitBatch() {
        locked("commitBatch") {
            if (!batchSuspended) {
                conn.commitTransaction()
                manualBatchCommits++
            }
            endBatch()
        }
    }

    /** Roll back a manual transaction started by [beginBatch] (from whichever thread ends it). */
    fun rollbackBatch() {
        locked("rollbackBatch") {
            if (!batchSuspended) {
                conn.rollbackTransaction()
                // With the transaction suspended there is nothing to roll back: a foreign write committed it.
                restoreAliveCount(aliveCountAtTransactionStart, aliveCountVersionAtTransactionStart)
            }
            endBatch()
        }
    }

    private fun endBatch() {
        batchOwner = null
        batchSuspended = false
    }

    /**
     * Called first by every method that writes, with the monitor held. If another thread's manual batch
     * has the connection's transaction open, closes it so this write is not part of it; if this thread
     * owns a batch whose transaction was closed that way, reopens it. A no-op when no batch is open.
     */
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
     * Upsert by remote_id (the primary key). Rows with a real cloud UUID
     * survive the path partial-unique index trivially. Rows with
     * `remoteId=null` (pending-upload placeholders from LocalScanner) get
     * a stable `local:<uuid4>` synthetic so the PK is satisfied; later, when
     * the real upload completes and the same path is upserted with a real
     * `remoteId`, the partial unique on path triggers INSERT OR REPLACE to
     * swap the synthetic out cleanly.
     *
     * An upsert rewrites the row, so it also clears the marks the columns outside [SyncEntry] hold ([markUploadRefused],
     * [markNameBlocked]): a successful upload, a created folder, a new name each settle them. [keepMarks] is for a writer
     * that only brings the cloud's view of the same item (the remote merge): the marks of the row it replaces, at the same
     * path, stay.
     */
    fun upsertEntry(
        rawEntry: SyncEntry,
        keepMarks: Boolean = false,
    ) {
        // #744 finding 5: the eviction and the insert are one transaction (a batch is re-entrant).
        locked("upsertEntry") { batch {
            val entry = storedForm(rawEntry, keepMarks)
            // Path-collision resolution: if a different alive row already holds
            // this path, the partial unique index `WHERE status='EXISTS'` would
            // block our INSERT. SQLite's INSERT OR REPLACE deletes the
            // conflicting row by PK only, not by other unique constraints, so
            // we explicitly delete the colliding-path alive row first.
            //
            // archive#401: capture what the delete evicts. Removing a pending-upload
            // synthetic (`local:`) is the normal upload-completion swap; removing
            // a row whose id is a REAL cloud uuid means a tracked remote item is
            // being silently re-keyed (e.g. an incremental delta carrying only the
            // other of two same-named items) — WARN so the row flip is visible.
            val storedId = entry.remoteId ?: storedRemoteIdFor(entry)
            val evictedIds = linkedMapOf<String, Boolean>() // id -> was a pending row
            // The same lookup also says whether the row this one replaces (the same remote id) is alive: the alive
            // count changes by what the new row is minus what the old one was (see below).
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
                // archive#396: a row without real local bytes (placeholder, freed) has nothing a hash could
                // describe. Dropping it here means every dehydrate path clears it and a later
                // re-hydrate can never inherit a hash of bytes that are gone.
                stmt.setString(17, if (entry.isHydrated) entry.localHash else null)
                // archive#449: like the hash, where the baseline lives only means something while there are local bytes.
                val backed = if (entry.isHydrated) entry.cacheBacked else null
                if (backed == null) stmt.setNull(18, java.sql.Types.INTEGER) else stmt.setInt(18, if (backed) 1 else 0)
                stmt.setString(19, entry.editBase)
                stmt.setString(20, entry.remoteVersion)
                stmt.setString(21, entry.remoteContentId)
                // gkrost/unidrive-cli#414: the download hint moves with the version, written by every upsert (an older
                // build would reset it — that is what the schema bump protects).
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
                stmt.bindChangeStamp(entry) // gkrost/unidrive-cli#849: parameters 28 and 29, carried by every writer's copy()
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
                stmt.setString(if (keepMarks) 37 else 33, entry.uploadDigest?.encoded()) // #1018 item 16: kept without local bytes, unlike local_hash
                stmt.executeUpdate()
            }
            // INSERT OR REPLACE swapped the row of this remote id (nothing, a tombstone or an alive row) for the new one.
            countAlive(DeadRowCount.delta(EntryStatus.EXISTS, oldStatus, entry.status), DeadRowCount.delta(EntryStatus.DELETED, oldStatus, entry.status))
        } }
    }

    /**
     * For a pending-upload row whose Kotlin `remoteId` is null, reuse any
     * existing synthetic ID already pinned to this alive path so the row
     * count stays at one and the PK doesn't churn. Otherwise mint a fresh
     * `local:<uuid4>` synthetic.
     */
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

    /**
     * The upserts [upsertEntry] refuses, each with its line in the log:
     * - gkrost/unidrive-cli#845: a cloud id equal to a pending row's minted key would replace that row (path, marks,
     *   cache bytes).
     * - gkrost/unidrive-cli#1000: a pending copy that would evict a cloud row carrying the same local bytes was read
     *   before that row's upload completed. Writing it would make the file never-uploaded again and drop the cloud id.
     */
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

    /**
     * gkrost/unidrive-cli#1000: whether the alive cloud row at [entry]'s path (one that is no pending upload) keeps the
     * same local stamp as the pending [entry]. A row is queued as pending only when its stamp differs from the row's, so
     * an equal stamp means the entry is a copy of the row read before its upload completed, not new bytes.
     */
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

    /** For upsertEntry's collision DELETE step — get the storage-layer key without minting one. */
    private fun storedRemoteIdFor(entry: SyncEntry): String =
        entry.remoteId ?: pickSyntheticIdForPath(entry.path)

    fun getEntry(path: String): SyncEntry? =
        read("getEntry") { c ->
            // archive#171: rows are stored NFC; normalize the query so an NFD-origin path
            // (e.g. from a co-daemon FUSE op) still matches.
            c.cached(GET_ENTRY_SQL) { stmt ->
                stmt.setString(1, PathNormalizer.nfc(path))
                stmt.executeQuery().use { rs -> if (rs.next()) rs.toSyncEntry() else null }
            }
        }

    /**
     * archive#728: [getEntry] for many paths in one query — one `alive_entries` statement instead of one per
     * path, so a caller that classifies a whole batch holds the instance monitor once, not once per
     * row. Paths are matched NFC like [getEntry]; the returned map is keyed by the caller's spelling,
     * and a path without an alive row is simply absent. The caller keeps the batch bounded (the
     * eviction pass asks about one LRU slice at a time); it is asked in chunks of one cached statement ([queryInChunks]).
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

    /** #841 (#742-8): [getEntryByRemoteId] for many ids, keyed by id (absent: no alive row); one bounded read per 512 ids. */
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

    /**
     * archive#115: lookup by EFFECTIVE remote path (`remote_path` when set, else
     * `path`). A locale-aliased row keyed at the real-local `path`
     * (e.g. /Bilder/x.jpg) carries its canonical remote path
     * (/Pictures/x.jpg) in `remote_path`; a delta reported at the canonical
     * key finds it here. Non-aliased rows have `remote_path` NULL, so this
     * collapses to a plain `path` match — identical to [getEntry].
     */
    fun getEntryByRemotePath(remotePathRaw: String): SyncEntry? =
        read("getEntryByRemotePath") { c ->
            val remotePath = PathNormalizer.nfc(remotePathRaw)
            c.cached(BY_REMOTE_PATH) { stmt ->
                stmt.setString(1, remotePath)
                stmt.setString(2, remotePath)
                stmt.executeQuery().use { rs -> if (rs.next()) rs.toSyncEntry() else null }
            } ?: spelledApartAt(remotePath)
        }

    // archive#491: the row at [nfcPath] whose remote path is the provider's own spelling of that very path (see
    // [keptRemotePath]): its effective remote path is that spelling, so the lookup above, by the NFC form, misses it.
    // Only a name with a non-ASCII character can be spelled apart; ASCII-only paths never take the second lookup.
    private fun spelledApartAt(nfcPath: String): SyncEntry? {
        if (nfcPath.all { it < '\u0080' }) return null
        val row = getEntry(nfcPath) ?: return null
        val remote = row.remotePath ?: return null
        return row.takeIf { remote != nfcPath && PathNormalizer.nfc(remote) == nfcPath }
    }

    // archive#171: store paths in NFC so the reconciler's NFC keys and direct lookups
    // (incl. the co-daemon's possibly-NFD getEntry) match the stored rows.
    // remote_path is normalized on write too, so getEntryByRemotePath — which
    // canonicalizes its query — still matches an aliased row whose cloud path
    // arrived in NFD instead of treating the next delta as a new remote item.
    // archive#491: except the provider's own spelling on a row of a normalisation collision ([keptRemotePath], [keptSpelling]).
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

    /**
     * archive#491: the remote path a row is stored with. In NFC (archive#171) unless [remotePathRaw] is the provider's own spelling
     * of a name that differs from its NFC form only, on a row of a collision: the twin under its decorated name (the
     * spelling's NFC form decorates to [nfcPath]) or the item that holds the NFC name ([nfcPath] is the spelling's NFC
     * form). Such a row has a twin at the NFC key, so a drive that addresses its items by path (localfs, S3) reaches
     * this item only under its own spelling. Every other remote path, a server name or a locale alias, is stored in NFC
     * as before.
     */
    private fun keptRemotePath(
        nfcPath: String,
        remotePathRaw: String,
    ): String {
        val nfc = PathNormalizer.nfc(remotePathRaw)
        if (nfc == remotePathRaw) return nfc
        val spelledApart = nfc == nfcPath || org.krost.unidrive.engine.DuplicateNames.keyOf(nfcPath, remotePathRaw) != null
        return if (spelledApart) remotePathRaw else nfc
    }

    /**
     * archive#491: a writer that brings the NFC key of a row's item (a download, an upload, a placeholder: they know the item
     * by its key) keeps the provider's spelling the row holds in remote_path; only the remote merge, which sees the
     * spelling, sets or clears it. [remotePath] is what the writer brings, null for "the path itself".
     */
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
     * The number of alive rows. Kept in memory, in step with every write ([aliveCount]): the engine asks twice per
     * enumeration pass and each ask was a scan of the whole table under the monitor (128 ms on average on 388,000 rows,
     * 22 s in 88 minutes, archive#983). Counted again only when the number is unknown (a read-only handle's first ask, after a
     * write that cannot say how many rows it changed) or when another connection has committed to the file since the
     * last count (`PRAGMA data_version`, a lookup of one number): a CLI command that writes while the daemon runs, or a
     * second process, cannot leave this number stale. The number is the writer's, an open batch's rows included, so it
     * is asked under the monitor and not on a reader: the ask is a read of a field.
     */
    fun getEntryCount(): Int =
        locked("getEntryCount") {
            val version = dataVersion()
            if (aliveCount == ALIVE_COUNT_UNKNOWN || version != aliveCountVersion) recountAlive(version)
            aliveCount
        }

    /** The number of `DELETED` rows: kept in memory like [getEntryCount], counted again on a foreign commit or after [DeadRowCount.MAX_AGE]. */
    fun deadEntryCount(): Long = locked("deadEntryCount") { deadRows.get(dataVersion(), System.nanoTime()) { DeadRowCount.scan(conn) } }
    // SQLite's counter of commits by other connections; this connection's own commits leave it as it is.
    private fun dataVersion(): Long =
        conn.createStatement().use { stmt ->
            stmt.executeQuery("PRAGMA data_version").use { rs ->
                rs.next()
                rs.getLong(1)
            }
        }

    // The one scan. [version] is read BEFORE it: a commit by another connection between the two shows up as a different
    // version at the next ask and is counted again, never missed.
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

    // A write changed the number of alive rows by [delta] (negative: fewer).
    private fun countAlive(delta: Int, deadDelta: Int = 0) { deadRows.add(deadDelta); if (aliveCount != ALIVE_COUNT_UNKNOWN) aliveCount += delta }

    // The number is unknown until the next [getEntryCount] counts it.
    private fun forgetAliveCount() { aliveCount = ALIVE_COUNT_UNKNOWN; deadRows.forget() }

    // A transaction was rolled back: the number is what it was when the transaction began ([count], counted at [version]).
    // A count taken inside it (another connection had committed, so the version moved) saw the transaction's own rows or
    // the other connection's, and [count] under the newer version would be a number for no table at all.
    internal fun restoreAliveCount(
        count: Int,
        version: Long,
    ) {
        deadRows.forget(); if (aliveCountVersion == version) aliveCount = count else forgetAliveCount() // the batch's tombstones are gone too
    }

    /**
     * Count of alive entries whose content has actually been downloaded
     * locally (`is_hydrated = 1`). Used by the empty-local sanity guard
     * to distinguish "user wiped a populated drive" (lots of hydrated
     * entries missing — refuse to propagate as deletes) from "previous
     * sync got far enough to write metadata but never finished
     * downloads" (no hydrated entries — let UD-225 recovery re-download
     * everything).
     */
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

    /**
     * gkrost/unidrive-cli#455: the four numbers `status` shows, from one aggregate query instead of every row as an object (the 700 GiB
     * Internxt drive has millions): the files not hydrated ([StatusAggregates.sparseFiles]), the sum of the files' remote sizes, and the
     * local bytes of hydrated files split into pending upload (a row with the synthetic `local:` id) and in sync. Same rules as
     * counting over [getAllEntries]: folders count in none of them, a missing local size counts 0.
     */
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

    // #841 (#749-8): [read] for the report queries of FileTotals.kt.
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
     * archive#1027: [visit] for every alive row, in steps of [chunkRows] rows. [getAllEntries] reads the whole table under the
     * monitor and builds one object per row (2 s and 372,794 objects on the `internxt-3` profile, once per full
     * listing). Here each step is one short read in the order of the table, the monitor is free between the steps, and a
     * row becomes a [SyncEntry] only when [AliveRow.entry] is asked for it. A row written while the scan runs may be
     * seen or not, and a row replaced meanwhile (it moves to the end of the table) twice: the callers are sweeps that
     * judge each row on its own. [visit] runs inside the read of its step (see [read]: on a reader, or under the monitor
     * on the writer), so it must be quick; a read it makes runs on the same connection.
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
     * UD-264: cheap "has anything under this top-level ever been hydrated
     * locally?" probe for the top-level-never-hydrated delete guard. The
     * top-level is passed as e.g. `/Documents`; we test against descendants
     * under `/Documents/`. Returns true on the first hit (`LIMIT 1`) — the
     * intent is "is this subtree known to the user", not a count.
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
     * UD-265: count tracked entries under a given top-level cloud path
     * (e.g. `/Documents`). Used by the per-subtree deletion safeguard to
     * compute the denominator when evaluating "delete N% of this subtree".
     * Counts the top-level row itself plus all descendants — matches what
     * the deletion plan operates on.
     */
    fun countEntriesUnderTopLevel(topLevelRaw: String): Int =
        read("countEntriesUnderTopLevel") { c ->
            val topLevel = PathNormalizer.nfc(topLevelRaw)
            c
                .prepareStatement(
                    // Two counts, each a seek: `path = ? OR <range>` read every alive row (143 ms on 372,000 rows, 6 ms as
                    // two counts, archive#951).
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

    /**
     * Direct children (one level only) of [parentPath] from the alive view.
     * `parentPath = ""` selects root-level rows (paths like `/foo`); any
     * non-empty prefix selects rows whose path is exactly `<prefix>/<name>`
     * with no further slashes. Path-based, not parent_uuid-based: the
     * hydration SPI's caller (FUSE co-daemon) addresses everything by path
     * and folder rows aren't always populated when leaf rows are.
     *
     * One seek of `idx_sync_entries_dir_alive`: [DIRECT_CHILDREN_BY_PATH] binds the parent, with its trailing
     * slash, to the folder expression. The comparison is BINARY, so names that differ only in case stay apart.
     */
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
     * Whether any direct child of [parentPathRaw] from the alive view carries the id of a remote item, not the
     * `local:` synthetic of a row that awaits its upload: the same question
     * `listDirectChildren(parentPath).any { it.remoteId != null }` answers, without materialising the children.
     * Stops at the first hit (`LIMIT 1`). Like [listDirectChildren], path-based, NFC-normalised, one seek of
     * `idx_sync_entries_dir_alive`.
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
     * gkrost/unidrive-cli#202: the folders that hold an alive file row with a remote id and no content id (`remote_content_id`
     * NULL: a row written before the column, or one whose item named no bytes), at most [limit] of them, in BINARY order,
     * each after [after]. A folder is given as `PARENT_DIR_OF_PATH` gives it, with its trailing '/' (the root: `/`); null
     * [after] starts at the first. Rows awaiting their first upload have no remote id and are not counted.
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

    /**
     * gkrost/unidrive-cli#202: records [contentId] as the name of the bytes of [expected]'s row, only if the row is still
     * exactly the version [expected] read: the same remote id at the same path, alive, a file, the same hash, version and
     * size (for a row with neither hash nor version, the same modified time too), no content id yet and no unsynced edit
     * noted. Nothing else of the row changes (hydration, the baseline, the pin, the marks). False when the row moved on in
     * between (a delivery, a download, an edit): the caller then leaves the row to whatever changed it.
     */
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
     * The exclusive upper bound of the paths under [prefix], which must end with '/': the trailing '/' advanced
     * to '0', the next byte in BINARY collation. `path >= prefix AND path < prefixUpperBound(prefix)` is exactly
     * "path starts with prefix" (every string in the range shares the prefix; anything without it sorts at or
     * above the bound), and unlike `substr(path, 1, length(?)) = ?` it can seek `idx_sync_entries_path_alive`
     * instead of scanning every alive row (archive#727, archive#489).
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
     * Whether any alive row lies below [prefixRaw] (which ends with '/'), at any depth: [listDirectChildren] sees
     * only the rows exactly one level down, so a folder whose intermediate folder row is missing
     * (`/dir/sub/file.txt` without `/dir/sub`) looks empty to it. Stops at the first hit (`LIMIT 1`).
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
     * Whether the alive row at [pathRaw] or one below it carries the id of a remote item, not the `local:` synthetic of a
     * row that awaits its upload: the remote had something there when the engine last looked. Stops at the first hit.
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
     * Insert a folder row representing a freshly-created cloud folder.
     * No-op (idempotent) if a row at [path] already exists. Defaults:
     * is_folder = true, is_hydrated = false, local_mtime / local_size = null,
     * remote_size = 0, last_synced = Instant.now(), status = EXISTS.
     *
     * The [mtime] argument is the provider-reported creation time
     * (CloudItem.modified) stored in the remote_modified column. The caller says who the
     * change came from ([changedBy], stamped now; gkrost/unidrive-cli#849): the mount's own mkdir (`local`) or a
     * cloud item the drive adopted (`remote`); null leaves the row unstamped.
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
     * Mark the row at [path] as deleted: status = DELETED. The row itself is
     * NOT removed (preserves deletion-history invariant). No-op if the row
     * does not exist. Works for both files and folders.
     *
     * DELETED is the engine-side tombstone (mount rm, reconciler delete,
     * enumeration reap). It does not mean the bytes are unrecoverable: a
     * delete the provider routed to its trash is still DELETED here (archive#151).
     * TRASHED is reserved for the delta-reported cloud cascade.
     */
    fun markDeleted(path: String, mountDelete: Boolean = false) {
        locked("markDeleted") {
            val existing = getEntry(path) ?: return
            // A row that never reached the cloud has nothing to tombstone (see deleteEntry): it goes, with its marks.
            if (existing.remoteId == null) return deleteEntry(path)
            val deletedAt = java.time.Instant.now()
            // #744 finding 5: the tombstone and its mount_deleted_at stamp land together or not at all.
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
     * Client-side review: deletes, in chunks that each commit, every alive row whose EFFECTIVE remote path
     * (`remote_path`, else `path`) lies outside [trackScope] (a scope root or below one) and is not one of
     * [ancestorPaths] (the scope roots' ancestor folders, which stay). The scope-narrowing of [ScopeTransition] used
     * to load the whole table and issue one DELETE per row inside one transaction (372k rows on a large profile).
     * Matching is case-sensitive. Returns the rows deleted.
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
        var cursor = 0L // #744 finding 9: each chunk resumes after the last row the previous one looked at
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
     * Client-side review: flips every alive row of [paths] to `DELETED` (`last_synced` = now, as [markDeleted]), in chunks of
     * [chunkSize] rows, each its own commit unless a manual batch is open: a large reap never holds the monitor (and every
     * writer behind it) for one unbounded transaction (archive#147). The caller looks rows up and checks files BEFORE this.
     * With [expectedRows], a flip also requires the same remote identity and hydration state, no edit base and no pending local
     * action, so a write begun after the caller's check is not tombstoned. Returns only paths actually flipped.
     * gkrost/unidrive-cli#782, on purpose: an expected row without a remote id (never uploaded; its stored `local:` synthetic
     * never meets `remote_id IS NULL`) is never flipped, as a cloud tombstone at its path is not about a file the cloud never had.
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
     * archive#87: tombstone every alive row BELOW [folderPathRaw] in one statement, and return how many. A
     * folder deleted from the mount (hydration.rmdir) or by the reconciler used to tombstone only the
     * folder's own row — a subtree of ~133k rows stayed EXISTS, survived into the next fresh mount and
     * was planned for re-download. The UPDATE touches only rows still EXISTS: rows the delta already
     * flipped to TRASHED ([setStatusTrashed]) keep their status, so the two paths agree and neither
     * undoes the other. Descendants keep their remote ids, so a later tombstone report for them is a
     * no-op exactly as for the folder's own row. One UPDATE, not one call per row: state.db carries
     * hundreds of thousands of rows and this runs inside the delete's write.
     */
    fun markDescendantsDeleted(folderPathRaw: String, mountDelete: Boolean = false, keep: Collection<String> = emptyList()): Int =
        locked("markDescendantsDeleted") {
            beginWrite()
            val folder = PathNormalizer.nfc(folderPathRaw)
            val prefix = if (folder.endsWith("/")) folder else "$folder/"
            // A range, not substr(path, 1, prefix.length): SQLite's substr counts code points, Kotlin's
            // length counts UTF-16 units, so a folder name with a character outside the BMP (an emoji)
            // matched nothing. Under BINARY collation every path that starts with "<folder>/" sorts in
            // ["<folder>/", "<folder>0") — '0' is the character after '/' — and the range can use the
            // alive-path index.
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
     * Hard-delete an alive row (no tombstone). Use this only for transitions
     * that DO NOT correspond to a cloud-side delete: move-source cleanup
     * (the item moved, didn't disappear) and pending-upload-row cleanup
     * (the row never reached the cloud, so there's nothing to tombstone).
     *
     * For cloud deletes, call [setStatusTrashed] instead.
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
     * Idempotent flip from EXISTS to TRASHED, keyed by `remote_id`. Returns
     * true if exactly one row was flipped; false if no alive row carried that
     * id (already trashed, already deleted, or the daemon never tracked it).
     *
     * The `WHERE status='EXISTS'` clause makes concurrent flippers safe — the
     * second writer sees zero rows updated and moves on without re-emitting
     * any cascading work.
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
     * Mark a row as permanently-failed for download, keyed by `remote_id`.
     * Triggered when `applyDownload` catches a stable 404 (object is gone,
     * retry won't recover it — see [PermanentDownloadFailureException]).
     * The reconciler skips quarantined rows in its UD-225 recovery loop;
     * the flag clears automatically when a delta event re-reports the same
     * remote_id via [clearDownloadQuarantine]. Returns true if exactly one
     * row was flipped.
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
     * Record that a write-back upload failed for the alive row at [path],
     * keyed by path (the never-uploaded row's `remote_id` is a `local:`
     * synthetic, so path is the stable key). Stamps `last_error_at` WITHOUT
     * touching `download_quarantined` — this is an upload condition, and the
     * reconciler's download-skip on quarantined rows must NOT fire here.
     * The companion to [countWriteUploadFailed] / [writeUploadFailedPaths],
     * which `unidrive doctor` reads to surface "written locally but not
     * uploaded to cloud." Returns true if exactly one row was stamped.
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
     * archive#493: records that the provider refused the upload of this row's current content as a request. [stamp] is
     * `<cache mtime ms>|<cache size>|<retry-at epoch ms>|<reason>`; legacy stamps without a deadline are eligible once
     * after upgrade. Replay and same-content submissions skip it only until the retry deadline. A row upsert clears it,
     * except the remote merge's ([upsertEntry] `keepMarks`).
     *
     * The stamp's mtime and size become the row's local baseline, so that the refused bytes are not seen as a change at
     * every scan. Not for a row the cloud holds when [keepCloudBaseline] is set: the mount's baseline is the cloud's
     * version in the cache, and moving it onto the refused edit would make the edit look like that version (evictable,
     * never replayed as a dirty overwrite). A row that never reached the cloud takes the stamp in both cases: its
     * baseline is the watermark the recovery scanner compares the cache with.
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
     * gkrost/unidrive-cli#134: forgets the refusal [markUploadRefused] recorded for the alive row at [pathRaw], so that the next
     * upload of its bytes asks the provider again. A client's own retry does it. The row's local baseline, which the refusal
     * stamp moved, stays. Returns true when a refusal was there; with [ifStamp] only when it is still that one (#1162: an offer made
     * for a refusal that another has replaced since leaves the newer one).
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
     * archive#1070/#1069: notes that the cache copy of the alive cloud-backed file row at [pathRaw] holds an edit the cloud
     * has not seen, started from the cloud version [base] (the row's remote token, "" when it has none; see
     * [SyncEntry.editBase]). Only the first edit sets it: a row that already carries a base keeps it until an upload
     * lands or a download replaces the copy, whatever the row's token became in between. Returns true when this call
     * set it.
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
    ): Boolean =
        locked("markNameBlocked") {
            beginWrite()
            val path = PathNormalizer.nfc(pathRaw)
            conn
                .prepareStatement(
                    "UPDATE sync_entries SET name_block=?, last_error_at=? WHERE path=? AND status='EXISTS'",
                ).use { stmt ->
                    stmt.setString(1, "$reason|${sibling ?: ""}")
                    stmt.setString(2, at.toString())
                    stmt.setString(3, path)
                    return stmt.executeUpdate() == 1
                }
        }

    /**
     * Takes the name block off the alive row at [pathRaw] (gkrost/unidrive-cli#24: the client's clash that caused it is over), and the
     * `last_error_at` stamp [markNameBlocked] put with it, so the row's upload is not held back as a failed one. True when there was one.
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
     * gkrost/unidrive-cli#24: every first spelling a daemon run recorded (see [recordNameSpelling]). Loaded once when the
     * hydration layer starts, so the name_clash guard of the IPC verbs answers the same after a restart as before.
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
     * gkrost/unidrive-cli#24: drops the spellings of names that have no alive row any more. A name that left by other means than the
     * hydration verbs (deleted in the cloud, reaped by a sync) is not forgotten by them, and a persisted record would refuse its
     * other spelling for ever. Returns how many records went.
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
     * gkrost/unidrive-cli#24: the spelling [rawPath] of the name whose NFC form is [nfcPath], as a client named it first.
     * INSERT OR IGNORE: the first spelling wins, exactly as the in-memory guard's putIfAbsent.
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
     * gkrost/unidrive-cli#24: the name at [nfcPath] and everything below it is gone (or has moved away): its spellings
     * are free again. The range `>= nfc || '/' and < nfc || '0'` is the subtree ('0' is '/' + 1), no LIKE wildcards.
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
     * gkrost/unidrive-cli#437: the upload of [pathRaw] runs for the client handle [handleId]. Kept until the handle's upload
     * ends ([forgetUploadHandle]); a daemon that stops or dies before that leaves it, and the replay at the next start reports
     * the upload's events under it. A newer submission for the path replaces the record. Kept in memory and written in
     * batches, off the writer monitor (gkrost/unidrive-cli#1085, [UploadHandleBook]: what a crash costs).
     */
    fun recordUploadHandle(
        pathRaw: String,
        handleId: String,
    ) = uploadHandleBook.record(PathNormalizer.nfc(pathRaw), handleId)

    /** gkrost/unidrive-cli#437: the client handle the unfinished upload of [pathRaw] ran for ([recordUploadHandle]), or null. */
    fun uploadHandleOf(pathRaw: String): String? =
        locked("uploadHandleOf") {
            uploadHandleBook.flush()
            conn.prepareStatement("SELECT handle_id FROM upload_handles WHERE path=?").use { stmt ->
                stmt.setString(1, PathNormalizer.nfc(pathRaw))
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getString(1) else null }
            }
        }

    /** gkrost/unidrive-cli#437: every recorded client handle of an unfinished upload, by path. */
    fun uploadHandles(): Map<String, String> =
        locked("uploadHandles") {
            uploadHandleBook.flush()
            conn.prepareStatement("SELECT path, handle_id FROM upload_handles").use { stmt ->
                stmt.executeQuery().use { rs -> buildMap { while (rs.next()) put(rs.getString(1), rs.getString(2)) } }
            }
        }

    /**
     * gkrost/unidrive-cli#437: the upload of [handleId] for [pathRaw] has ended (landed, failed for good or cancelled by its
     * client): its record goes. Scoped by path as well: two connections can hold the same handle id for different paths, and a
     * record a newer submission wrote under another id stays. Queued like [recordUploadHandle].
     */
    fun forgetUploadHandle(
        pathRaw: String,
        handleId: String,
    ) = uploadHandleBook.forget(PathNormalizer.nfc(pathRaw), handleId)

    /**
     * gkrost/unidrive-cli#437: drops the records of paths that have no alive row any more (deleted or renamed away while no
     * daemon ran): nothing is left to replay under them. Returns how many records went.
     */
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
            // Client-side review: asked per item on the gather's hot path (RemoteGather): the statement is cached.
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

    /**
     * Every alive row as (its path, the remote path the provider knows it by, its name block or null), for the sweep that brings the
     * strict-name blocks in line with the provider's answer at start. The remote path is the row's own path unless an alias moved it.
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
     * How many alive rows carry a name block whose reason starts with [reasonPrefix]: one counted query, for a status reply that is
     * asked every few seconds, instead of reading every blocked row. The prefix is compared as text, not as a LIKE pattern.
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
     * Every alive row with a remote id and a remote path of its own, as (path, remote path, remote id): the rows a
     * duplicate remote item (archive#403) is kept under are among them, and they are few.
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
     * gkrost/unidrive-cli#585: records that no upload of the never-uploaded file row at [pathRaw] has been submitted and
     * none was ever possible while its path was kept local, so no cloud write of its bytes can have landed. The caller
     * records it only where it knows that first-hand: the row was made while its path was excluded (create), or already
     * carried the record and is only restamped (the keep-local branch). The record is a fact about the row's history and
     * is read by [neverSubmitted]; a row whose history is unknown carries none and is probed when it goes.
     *
     * Any upsert of the row clears it (the row is then written by a path that does not vouch for the history), and
     * [clearNeverSubmitted] ends it explicitly: every writer of the row's bytes to the cloud calls that BEFORE the first
     * provider call, so that a crash after the cloud took the bytes and before the row learned of it leaves a row that
     * is probed, never one that vouches for a history that has ended. Only a pending file row takes it; true when it was set.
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

    /** gkrost/unidrive-cli#585: ends the record of [markNeverSubmitted], before a first byte of the row is sent to the cloud. True when one was there. */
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

    /** gkrost/unidrive-cli#585: whether the alive row at [pathRaw] carries the record of [markNeverSubmitted]. */
    fun neverSubmitted(pathRaw: String): Boolean =
        read("neverSubmitted") { c ->
            val path = PathNormalizer.nfc(pathRaw)
            c.prepareStatement("SELECT never_submitted FROM sync_entries WHERE path=? AND status='EXISTS'").use { stmt ->
                stmt.setString(1, path)
                val rs = stmt.executeQuery()
                return rs.next() && rs.getInt(1) == 1
            }
        }

    /** archive#493: the refusal recorded by [markUploadRefused] for this alive row, or null. */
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
     * Count alive rows that were written locally but never made it to the
     * cloud: a `local:` synthetic `remote_id` (never uploaded) AND a stamped
     * `last_error_at` (an upload was attempted and failed). `unidrive doctor`
     * surfaces this as a WARN so the operator knows N files exist only on disk.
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
     * Paths of alive FILE rows holding local content that has never reached
     * the cloud (`local:` synthetic remote_id, hydrated, whether or not an
     * attempt has failed yet): the rows [SyncEntry.isPendingUpload] names.
     * The query does not tell the two writers apart. In a mount profile the
     * rows are the mount's (create / open_write, bytes in the hydration cache)
     * and this is the durable pending-upload set the daemon replays at startup;
     * rows [org.krost.unidrive.sync.LocalScanner] wrote (is_hydrated=1, bytes in
     * the sync root) match too, which a legacy profile converted to a mount can
     * still hold, and the replay drops them because they have no cache copy
     * (`HydrationImpl.replayable`). Ordered by path for deterministic replay.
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

    /** gkrost/unidrive-cli#951: the alive rows whose upload the provider refused `parent_gone` for the cloud folder [folder]. */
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
     * One row awaiting upload, as [pendingUploadRows] reports it: when it was written ([lastSynced]), when an upload of it last
     * failed ([lastErrorAt], null = no attempt has failed since), and its [uploadRefusal] and [nameBlock] (null = none).
     */
    data class PendingUploadRow(
        val path: String,
        val lastSynced: Instant,
        val lastErrorAt: Instant?, val uploadRefusal: String? = null, val nameBlock: NameBlock? = null,
    )

    /**
     * The rows [pendingUploadPaths] names, with the two stamps the daemon's upload health (archive#658) reads: how
     * long a row has been waiting (a `local:` row is written once, so `last_synced` is when its content
     * first existed only on this machine) and whether an attempt failed. Unordered; the caller aggregates.
     */
    /**
     * One row awaiting upload with what archive#753's recovery needs: the local size (a zero size with no cache content is the stranded shape) and the two stamps.
     */
    data class PendingRowDetail(
        val path: String,
        val localSize: Long?,
        val lastSynced: Instant,
        val lastErrorAt: Instant?,
    )

    /** [pendingUploadRows] with the remote id and the local size, for the recovery command. */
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
     * Deletes the pending row at [path] — only while it is still a `local:` row, whatever the caller asked
     * for (archive#753): a row with a real remote id is the cloud's truth and is never touched here. True when a
     * row went away.
     */
    fun deleteLocalPendingRow(pathRaw: String): Boolean =
        locked("deleteLocalPendingRow") {
            // The one write pair without beginWrite() (found by a client-side review): a hydration delete that joins another
            // thread's open manual batch rolls back with it and resurrects the row (archive#300 class), and the alive
            // count then lies. The path is normalised like every other writer's.
            beginWrite()
            conn.prepareStatement("DELETE FROM sync_entries WHERE path=? AND $PENDING_UPLOAD_ROWS").use { stmt ->
                stmt.setString(1, PathNormalizer.nfc(pathRaw))
                val deleted = stmt.executeUpdate()
                countAlive(-deleted)
                return deleted > 0
            }
        }

    /**
     * Deletes the alive file row at [path] while it is a `local:` row that holds no bytes (`is_hydrated=0`): the row of a name a client
     * refused before anything of it reached the engine (gkrost/unidrive-cli#24). A row with a real remote id, or one with a cache copy,
     * is never touched here. True when a row went away.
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
     * Clear the permanent-failure quarantine flag on a row. Called when a
     * fresh delta event reports the same `remote_id` as alive — that's the
     * cloud telling us "the object is back" (or "it was never gone, the
     * 404 was a transient cluster-level fault"), so we drop the
     * quarantine and let the next reconcile re-emit the download.
     * Idempotent — a no-op on rows that aren't quarantined.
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
     * Flip a TRASHED row back to EXISTS. Triggered when a scan reports a
     * previously-trashed `remote_id` is alive again on the cloud — the
     * reconciler then treats it as an arrival. Idempotent.
     *
     * Not over another alive row: a file created at the path since it was trashed holds the partial unique index, and the
     * flip would fail with a constraint violation that every pass repeats. False then, like for no such row; the item the
     * cloud reports is merged at its path as any delivery is.
     *
     * #448: [unhydrate] also clears `is_hydrated` in the same statement, for a restored file whose local copy is gone.
     * The refill download is only planned; when it does not run in this pass (refresh, safeguard, interrupt), a
     * hydrated row with no file would read as a local delete next pass and send the restored file back to the trash.
     * Unhydrated, the row is re-planned as a download by the unhydrated-row recovery.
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
     * Moves the alive rows at and below [oldPrefixRaw] to [newPrefixRaw], after removing every alive row at and below
     * the destination (UD-901c: when LocalScanner had already written pending rows at the destination because the user
     * moved a folder locally, the move collided with the path's partial unique index).
     *
     * A folder rename through the mount rewrote every row of the subtree in one locked transaction: 134,877 rows held
     * the monitor for 15 s on a copy of the 372,588-row `internxt-3` table (10.5 s seen live, archive#989), and every
     * `daemon.status`, listing and enumeration merge waited. The same statements on the index range of the path, in one
     * transaction, took 11-19 s: the time is the rewrite of the row and of the three indexes on the path, not the
     * search. So the work goes in steps of [RENAME_CHUNK_ROWS] rows, one transaction each, with the monitor free between
     * them ([renameChunkGap]), the way [completeScan] and the merge are chunked (135 holds of 0.1-0.4 s on that copy, the
     * whole rename 23 s instead of 15 s: a commit per step):
     * 1. the alive rows at and below the destination are removed,
     * 2. the rows below the old prefix move,
     * 3. the row of the folder itself moves, last.
     *
     * What a reader sees between two steps: every row lives under exactly one path at every moment (a row moves in a
     * single UPDATE), never under both and never under none, and the number of alive rows only changes in step 1. A
     * subtree of up to about a thousand rows is one transaction, exactly as before. A bigger one is visible half-moved
     * while the steps run: a listing of the old folder shows the rows that have not moved yet, a listing of the new path
     * those that have, and the parent lists the folder under its old name until step 3 (the new folder has no row before
     * it). A writer that puts a row of its own at a path one of the next rows is going to, in the gap between two steps
     * (a provider whose remote ids are its paths lists the moved folder under new ids while the old rows are still
     * here), loses it to the moved row, as the rows that were at the destination before the rename do. Any other
     * failure in step 2 leaves what moved so far at the new prefix; the next full listing, which finds rows by remote
     * id, puts the rest where the cloud has them.
     *
     * Called inside a [batch], the steps are part of the caller's transaction and the monitor is held throughout: one
     * transaction, as before. Inside a manual batch they are part of the caller's transaction as long as no other thread
     * writes in the gaps; such a write commits the transaction as it stands, half-moved subtree included (archive#300, see
     * [beginBatch]), as it does between any two calls of the batch. Prefixes inside one another (a folder moved into
     * itself) cannot be walked in steps, the moved rows would match the old range again: they stay one step.
     *
     * [skipPrefixes] are left untouched, slash-bounded, and nothing is moved onto them: a tree this pass already
     * moved, or one another rename in the same pass has not left. Empty keeps the statements above.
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
     * that returns false is called again, possibly after other callers used the database; what it did stays, and the
     * next one carries on (a destination already cleared stays cleared, rows already moved are not below the old prefix).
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
        // archive#489: SQL's length(), not Kotlin's (UTF-16 units): substr counts characters.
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

    // [PrefixRename.skips] stay where they are. A row whose new path would land in one of them stays too: deleting
    // the row already there is how a same-delta rename used to take a tree another move still owns.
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
     * archive#604 (mirror adopt): drop every persisted enumeration baseline — the fast-bootstrap
     * stamp and any scan-in-progress checkpoint. Those describe the OLD coordinated state;
     * after a conversion the first mirror sync must gather fresh, so the absence of a cloud
     * row can never be read as a delete of a file the legacy state had not known about.
     */
    fun clearEnumerationBaseline() {
        scanStaging.warmUp() // outside the monitor: the first open of the staging file can pause (#531)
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
     * archive#1040 M4 (the owner's decision of 2026-10-28, roll forward): records, before the mount moves [RenameIntent.oldPath] in
     * the cloud, that the row and its cache copy are to end at [RenameIntent.newPath]. The record stays until both are there
     * ([clearRenameIntent]): a cache copy that could not follow at once, or a daemon that stopped between the cloud move and the
     * row's, is finished from it later. One record per old path; a new one for the same path replaces it.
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

    /** archive#1040 M4: the renames [recordRenameIntent] recorded and nothing has cleared yet. */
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

    /** archive#1040 M4: the rename of [oldPath] owes nothing any more (or never moved anything). */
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
     * gkrost/unidrive-cli#311: records, before the mount parks [ReplaceIntent.destPath] at [ReplaceIntent.parkingPath], that a
     * replace-rename of [ReplaceIntent.sourcePath] over it is under way. The record stays until the replace is finished (the parked
     * file deleted) or undone (the parked file back at its name) ([clearReplaceIntent]); a daemon stopped in between does either
     * at its next start. One record per parking path.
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

    /** gkrost/unidrive-cli#311: the replaces [recordReplaceIntent] recorded and nothing has cleared yet. */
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

    /** gkrost/unidrive-cli#311: the replace that parked a file at [parkingPath] is finished or undone. */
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
     * Resumable-scan staging slice + checkpoint primitives.
     *
     * The scan model: the engine generates a scan id, writes pages to the
     * staging as they arrive, and clears both the staging slice and the
     * checkpoint when the reconciler has consumed the full inventory. A daemon
     * crash mid-scan leaves both in place; the next launch resumes from the
     * stored marker rather than re-fetching every page from offset 0.
     *
     * Storage layout:
     * - Staged rows and the checkpoint live in their own file ([ScanStaging]),
     *   so a page commits with its marker and none of it holds this database's
     *   monitor or leaves free pages in this file.
     * - The rows hold raw cloud identity (uuid, parent_uuid, name, etc.)
     *   so the provider can rebuild its folder graph on resume and
     *   re-resolve paths — Internxt's `delta()` only knows the full path
     *   of a file once every folder page has arrived, so per-page staging
     *   must store the raw uuid graph, not the partially-resolved path.
     * - The view + path partial-unique on `sync_entries` are untouched —
     *   staging is fully orthogonal to the live alive set.
     * - The checkpoint keys are the `scan_in_progress_*` keys of
     *   [getSyncState], answered from the staging file.
     */
    fun beginScan(initialMarker: String?): String {
        val scanId = UUID.randomUUID().toString()
        scanStaging.begin(scanId, initialMarker)
        return scanId
    }

    /**
     * Returns the active scan checkpoint when one exists and made progress within
     * [staleThreshold]: the horizon is measured from the instant of the last page
     * the scan persisted (each page refreshes it, see [ScanStaging.persistPage]),
     * not from its start — a full walk of a large account can run longer than any
     * threshold while paging steadily, and measured from the start every restart
     * past the threshold would discard a living scan's progress and page from item
     * 0 again. A checkpoint no page has advanced yet, and one an older jar wrote
     * without the stamp, falls back to its start. A stale checkpoint is cleared
     * in-place (staging slice deleted + checkpoint cleared) so the caller can
     * treat a null return as "start from scratch".
     *
     * Also invalidates the checkpoint when `last_full_scan` was set AFTER
     * the scan started. That marker is stamped by `promotePendingCursor`
     * on completion AND by the UD-223 fast-bootstrap path; either event
     * means the cursor advanced underneath us, so the persisted offsets
     * index into a different result set than the next gather will return.
     * Without this self-heal, a state.db left over from an older jar
     * (whose fast-bootstrap didn't clear the checkpoint) silently pages
     * past items modified in the seam. The check matters more now that the
     * two live in different files: the cursor and its stamp commit in this
     * one, the checkpoint in the staging file, so a crash between the stamp
     * and the clear of the checkpoint leaves exactly this pair.
     */
    fun getActiveScan(staleThreshold: Duration): ActiveScan? {
        val checkpoint = scanStaging.checkpoint()
        val scanId = checkpoint[SCAN_IN_PROGRESS_ID] ?: return null
        val startedAt = checkpoint[SCAN_IN_PROGRESS_STARTED_AT]?.let { runCatching { Instant.parse(it) }.getOrNull() }
        // The horizon of the staleness verdict: the last page this scan persisted, which every page refreshes;
        // before the first page (and for a checkpoint an older jar wrote without the stamp) it is the start.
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
     * Persist one page of scan items atomically: stage the rows + advance the
     * checkpoint marker in a single transaction of the staging file; a crash
     * leaves neither half-applied. Items are upserted (so a re-issued page
     * after a transient error does not duplicate rows).
     *
     * The staged-row content is the *cloud identity* of each item — uuid,
     * parent uuid, plainname, isFolder, size, modified, hash — extracted
     * from [CloudItem]. Path is intentionally NOT stored: per-page-built
     * paths are partially resolved (folders that arrive in later pages
     * leave child files unanchored) and the provider re-resolves
     * everything from the rebuilt folder graph on resume.
     */
    fun persistScanPage(
        scanId: String,
        items: List<CloudItem>,
        marker: String,
    ) {
        scanStaging.persistPage(scanId, items, marker)
    }

    /**
     * Rehydrate the staged rows of an in-progress scan back into CloudItem
     * shape so the provider can feed them into its delta merge alongside the
     * freshly-fetched pages. Returns rows in stable id order so resumes are
     * deterministic. The returned items carry only the cloud-identity fields
     * (name, parentId, isFolder, size, modified, hash); the `path` field is
     * set to `"/" + plainName` as a placeholder — the provider re-resolves
     * the real path using the rebuilt folder graph before returning to the
     * engine.
     *
     * Returns BOTH STAGED (reconciled=0) and RECONCILED (reconciled=1) rows
     * — the provider needs the full folder graph on resume regardless of
     * reconciliation state. Use [loadStagedItemsByReconciled] when a caller
     * needs the slice that still must be reconciled vs. the slice already
     * dispatched.
     */
    fun loadStagedItems(scanId: String): List<CloudItem> = scanStaging.load(scanId, reconciled = null)

    /**
     * One page of the staged rows of [scanId], as [loadStagedItems] returns them but at most [limit] at a time: the rows
     * whose id sorts after [afterId] (null: from the first), in id order. A provider that stages every page of a long
     * listing reads its rows back through this, a page at a time, instead of holding the listing (see
     * [org.krost.unidrive.ScanContext.stagedPage]).
     */
    fun loadStagedPage(
        scanId: String,
        afterId: String?,
        limit: Int,
    ): List<CloudItem> = scanStaging.loadPage(scanId, afterId, limit)

    /**
     * Streaming-reconciliation per-row state machine. Returns only the
     * STAGED rows (reconciled=0) — the slice the post-restart reconciler
     * must re-process. RECONCILED rows (reconciled=1) were already
     * dispatched as safe-now actions and upserted into sync_entries by the
     * previous daemon, so re-reconciling them would either be a no-op
     * (UNCHANGED+UNCHANGED skip) or, worse, double-fire a download/upload.
     *
     * Ordering matches [loadStagedItems] so resumes are deterministic and
     * crash-resilient: the provider sees the same per-id sequence in both
     * "load all" and "load STAGED only" modes.
     */
    fun loadStagedItemsByReconciled(
        scanId: String,
        reconciled: Boolean,
    ): List<CloudItem> = scanStaging.load(scanId, reconciled)

    /**
     * Flip a set of staged rows from STAGED (reconciled=0) to RECONCILED
     * (reconciled=1). Called by the streaming reconciler after a page's
     * safe-now actions have been dispatched, so a daemon restart resuming
     * the scan will skip them in the per-page reconciler slice. Idempotent —
     * re-marking an already-RECONCILED row is a no-op (the UPDATE just
     * rewrites the same value).
     *
     * Single batched UPDATE rather than a per-row loop — the per-page set
     * is bounded by the provider's page size (Internxt 50, OneDrive 200)
     * so a single statement-with-IN-list is the simplest correct shape.
     */
    fun markStagedReconciled(
        scanId: String,
        remoteIds: Collection<String>,
    ) {
        scanStaging.markReconciled(scanId, remoteIds)
    }

    /**
     * Clear a completed scan's checkpoint and staged rows. Idempotent — calling
     * with an unknown scan id is a no-op. The live `sync_entries` rows written
     * via [upsertEntry] by the engine remain in place; only the per-scan
     * staging slice is removed (see [ScanStaging.clear]).
     */
    fun completeScan(scanId: String) {
        scanStaging.clear(scanId, SCAN_CLEAR_CHUNK_ROWS) { scanClearChunkGap() }
    }

    // archive#490: a path prefix is matched exactly, by code points. SQLite's LIKE folds ASCII case (so `/docs/%` also
    // matched every row under `/Docs/`: a case-only folder rename deleted the folder's whole subtree). Binds the two
    // parameters of [underPrefix] for the same [prefix].
    private fun java.sql.PreparedStatement.bindPrefix(
        index: Int,
        prefix: String,
    ) {
        setString(index, prefix)
        setString(index + 1, prefixRangeEnd(prefix) ?: prefix)
    }

    /**
     * `path` starts with [prefix]: the range `path >= prefix AND path < end` (see [prefixRangeEnd]), a seek of
     * `idx_sync_entries_path_alive`, where `substr(path, 1, length(?)) = ?` read every alive row (a 134,876-row subtree:
     * 1,007 ms as substr, 687 ms as range; archive#951). [UNDER_PREFIX] is left for a prefix whose last character has no
     * successor; the engine's prefixes end with '/'. Two parameters, bound by [bindPrefix].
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

    // gkrost/unidrive-cli#849: who last changed the row and when (SyncEntry.changedBy) rides on the row, so a writer that carries
    // it along through copy() keeps the stamp and only the writer that IS the change sets a new one. NULL both = unknown.
    private fun java.sql.PreparedStatement.bindChangeStamp(entry: SyncEntry) {
        setString(28, entry.changedBy)
        entry.changedAtMs?.let { setLong(29, it) } ?: setNull(29, java.sql.Types.BIGINT)
    }

    private fun ResultSet.toSyncEntry(): SyncEntry {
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
            // gkrost/unidrive-cli#414: the hint tuple reads as one stored object; a tuple without its fileId (the
            // pre-#414 shape) reads as none known. hint_size is nullable, so read it before testing it, and read it
            // as the 64-bit number it is written as (a 32-bit read flips a 2 GiB object's size negative).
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
     * Recovery namespace — the only path to TRASHED / DELETED rows from
     * outside this class. The split is enforced at the type level: nothing
     * on [StateDatabase] returns a non-EXISTS row, so the "did we leak a
     * tombstone into the sync loop?" question is answered by a single
     * grep-free Kotlin check: is the call site `db.something(...)` (alive
     * only) or `db.recovery.something(...)` (any status)?
     *
     * Its reads go through [read] like every other read, never through a monitor of this object's own: on the writer
     * connection they hold the database's monitor ([locked]), so they never run on it while another thread is inside a
     * batch or closing it; on a reader they need neither.
     */
    inner class Recovery {
        /** All TRASHED rows. The recovery scenario in the spec is one SELECT here + one batched PATCH. */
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

        /** Rows one transaction removes when the staged rows of a scan cannot be dropped as a whole table (see [ScanStaging.clear]). */
        internal const val SCAN_CLEAR_CHUNK_ROWS = 5_000

        /**
         * Rows one transaction of a [renamePrefix] clears or moves: 1,000 is the size archive#951 measured as the knee of hold
         * time against commits for the merge (a commit costs more than the rows of a smaller step).
         */
        internal const val RENAME_CHUNK_ROWS = 1_000

        /** Rows one chunk of [markDeletedChunked] flips: the merge's knee size (archive#147, archive#951). */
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

        // The alive file rows awaiting upload: the `pending_upload` column (gkrost/unidrive-cli#845), not a key like `local:`.
        internal const val PENDING_UPLOAD_ROWS = "status='EXISTS' AND pending_upload=1 AND is_folder=0 AND is_hydrated<>0"

        /**
         * The rows blocked by name, ordered by path. `ORDER BY path` alone lets SQLite walk the whole path index to
         * get the order for free, before it has any statistics of the table: on a drive of 372,000 rows each call
         * read every row under the monitor (about 0.3 s, asked every few seconds by the upload snapshot, with the
         * status request queued behind it). The unary plus is no change of order (the column has the default
         * collation) but it ends the use of that index, so the partial index of the few blocked rows answers and
         * only they are sorted.
         */
        internal const val BLOCKED_ROWS_SQL =
            "SELECT path, is_folder, name_block FROM alive_entries WHERE name_block IS NOT NULL ORDER BY +path"

        /** [StateDatabase.aliveCount] before the alive rows have been counted. */
        private const val ALIVE_COUNT_UNKNOWN = -1

        /** Most prepared statements kept (see [StatementCache]); the hot calls use about eight texts. */
        private const val STATEMENT_CACHE_LIMIT = 32

        /** Most read-only connections beside the writer (archive#951 Q5: 4 x 8 MiB of page cache beside the writer's 64 MiB). */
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

        // The same, with the refusal stamp and the name block of the row it replaces carried over (see upsertEntry).
        // pending_local is carried here too: a same-path merge must not drop a remote change the next delta will not send.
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

        /** The download hint's columns (gkrost/unidrive-cli#414), moved as one tuple wherever the row is written. */
        private val HINT_COLUMNS =
            listOf("hint_file_id", "hint_bucket", "hint_encrypt_version", "hint_size", "hint_modified", "hint_updated_at")

        /** `path` starts with the bound prefix, exactly (see [bindPrefix]): two parameters, both the prefix. A scan. */
        private const val UNDER_PREFIX = "substr(path, 1, length(?)) = ?"

        /** `path` starts with the bound prefix, as a range (see [underPrefix]): the prefix and its range end. */
        private const val PATH_IN_RANGE = "path >= ? AND path < ?"

        /**
         * The folder part of `path`, up to and including its last '/' (`/a/b.txt` -> `/a/`, `/x` -> `/`): rtrim strips
         * the trailing characters that occur in the path without its slashes, which is every character after the last
         * '/' and never the '/' itself. SQLite counts characters, not bytes, so names outside the BMP work too (archive#489).
         * The expression of `idx_sync_entries_dir_alive`; SQLite uses the index only for exactly this text.
         */
        private const val PARENT_DIR_OF_PATH = "rtrim(path, replace(path, '/', ''))"

        /** The direct children of a path: one parameter, the folder with its trailing '/' (the root: `/`). */
        private const val REMOTE_ANCESTOR_SQL =
            "SELECT path, remote_path FROM alive_entries WHERE remote_path IS NOT NULL AND is_folder=1 AND remote_path <> path " +
                "AND length(path) < length(?) AND substr(?, 1, length(path) + 1) = path || '/' " +
                "ORDER BY length(path) DESC LIMIT 1"
        internal const val DIRECT_CHILDREN_BY_PATH = "SELECT * FROM alive_entries WHERE $PARENT_DIR_OF_PATH = ?"

        /**
         * gkrost/unidrive-cli#202, [foldersWithoutContentIds]: the folder expression and the alive predicate are those of
         * `idx_sync_entries_dir_alive`, so the folders come in index order from the bound on, one seek per page.
         */
        private const val FOLDERS_WITHOUT_CONTENT_IDS =
            "SELECT DISTINCT $PARENT_DIR_OF_PATH AS dir FROM sync_entries " +
                "WHERE status='EXISTS' AND $PARENT_DIR_OF_PATH > ? AND is_folder=0 AND remote_content_id IS NULL " +
                "AND remote_id IS NOT NULL AND pending_upload=0 ORDER BY dir LIMIT ?"

        /**
         * The lookup by effective remote path (`COALESCE(remote_path, path) = ?`) as two seeks, both parameters the remote
         * path: the rows with a remote path of their own (`idx_sync_entries_remote_path_set`) and the rows without one at
         * that path (`idx_sync_entries_path_alive`). Two rows match one remote path only for duplicate remote items
         * (archive#403): the twin's row keeps the canonical path in `remote_path` under a longer, decorated local path, so
         * the shortest path is the row that holds the name.
         */
        internal const val BY_REMOTE_PATH =
            "SELECT * FROM (" +
                "SELECT * FROM alive_entries WHERE remote_path = ? " +
                "UNION ALL SELECT * FROM alive_entries WHERE path = ? AND remote_path IS NULL" +
                ") ORDER BY length(path) LIMIT 1"

        /** Extra room required beyond the source size before a snapshot is attempted. */
        private const val SNAPSHOT_SPACE_FACTOR = 1.2

        /**
         * A throwaway, initialized copy of the database at [source], for a run that must not change real
         * state (`--dry-run`). The copy is a consistent snapshot taken through a read-only connection with
         * `VACUUM INTO`, so it is safe while another connection (the daemon) holds writes. Migrations run on
         * the copy only. A missing source gives a blank disposable database. [StateDatabase.close] deletes
         * the copy; a shutdown hook covers a crash, and copies left by a killed process are swept after
         * [staleAfter].
         */
        fun snapshotOf(
            source: Path,
            tempRoot: Path = Path.of(System.getProperty("java.io.tmpdir")),
            staleAfter: Duration = Duration.ofHours(24),
            usableSpace: (Path) -> Long = { Files.getFileStore(it).usableSpace },
        ): StateDatabase {
            Files.createDirectories(tempRoot)
            sweepStaleSnapshots(tempRoot, staleAfter)
            // archive#1054 S4: the copy lists every path, so the folder is owner-only (on Windows it would inherit the temp folder's ACL).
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
         * Copies the database at [source] into the new file [target], the way [snapshotOf] does: `VACUUM INTO` through a
         * read-only connection, so it is a consistent copy while another connection (the daemon) holds writes, and one
         * file that holds what the WAL held (no sidecars). The copy is neither opened nor migrated. `sync --reset` and
         * `refresh --reset` keep the state they clear this way (#100).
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
                // A damaged file is not "no schema version" (#581): that would read as an older unidrive.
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

        // Bumped to 2 by the redesign: 1 == pre-redesign (path-PK, no
        // tombstones), 2 == remote_id-PK with status + parent_uuid + alive view.
        // The resumable-scan slice lives in a file of its own (see ScanStaging);
        // the table it had in this file is dropped at open, which needs no
        // version bump either.
        // 3 (gkrost/unidrive-cli#269): the eleven columns of sync_entries added at 2 (download_quarantined through
        // remote_content_id, see createTables). A build that knows 2 opened a file with them and each of its INSERT OR
        // REPLACE writes put back only the columns it knew, so an unsynced edit's edit_base, the remote_content_id, a
        // name_block or an upload_refused went back to NULL. Such a build refuses a file stamped 3 at open (the guard in
        // bootstrapSchema); a file at 2 gets the columns it lacks and is stamped 3, its rows kept. A column that an older
        // build's upsert would reset bumps this number; a table of its own (rename_intents and the like) does not.
        // 4 (gkrost/unidrive-cli#414): the download hint's six columns (hint_file_id through hint_updated_at,
        // see createTables), by the same rule: they carry meaning — the stored object a download after a daemon restart
        // seeds its hint from — and a build that knows 3 resets them on every upsert, so the row's download would pay the
        // metadata call again. A build that knows 3 refuses a file stamped 4; a file at 3 gets the columns it lacks and is
        // stamped 4, its rows kept.
        internal const val SCHEMA_VERSION: Int = 5 // 5 (#845): pending_upload, see PendingUploadMigration
        internal const val SCHEMA_VERSION_KEY: String = "schema_version"

        // The keys of the resumable-scan checkpoint, read and written through
        // getSyncState/setSyncState and stored in the staging file. Public so
        // tests can inject + assert directly without grepping the .kt source.
        const val SCAN_IN_PROGRESS_ID: String = "scan_in_progress_id"
        const val SCAN_IN_PROGRESS_MARKER: String = "scan_in_progress_marker"
        const val SCAN_IN_PROGRESS_STARTED_AT: String = "scan_in_progress_started_at"

        /** The instant of the last page the scan persisted; [getActiveScan] measures its staleness from it, falling back to the start. */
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

/**
 * Snapshot of an in-progress remote scan: enough to decide between resume
 * and start-from-scratch on the next sync pass. [marker] is opaque to the
 * engine — the provider parsed it into its native pagination cursor.
 */
/** The numbers of [StateDatabase.statusAggregates]. */
data class StatusAggregates(
    val sparseFiles: Int,
    val remoteBytes: Long,
    val pendingBytes: Long,
    val hydratedBytes: Long,
)

data class ActiveScan(
    val scanId: String,
    val marker: String?,
    val startedAt: Instant,
)
