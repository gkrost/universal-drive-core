package org.krost.unidrive.sync

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import org.krost.unidrive.sync.model.SyncEntry
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * The row write of a finished transfer, off the event loop and shared with its neighbours (group commit).
 *
 * A sync pass runs its transfers as coroutines on one thread, and a [StateDatabase.upsertEntry] there is a durable
 * commit (`synchronous=FULL`, an fsync) that would stall every other transfer. [upsertEntry] hands the row to a thread
 * of [dispatcher] and suspends until it is committed. One caller at a time, the leader, takes every row queued by then
 * into one transaction, and the next group forms while this one is on disk.
 *
 * On purpose, [upsertEntry] returns only after the commit: a row that says "uploaded" or "downloaded" is never written
 * before the transfer happened, and the caller never continues before the row is durable. A kill loses at most one row
 * per transfer in flight, which the next run finds through the row it still has (pending-upload, unhydrated or older).
 * A lone row is committed at once.
 *
 * Only the leader holds a thread; every other caller suspends on its own row's signal ([Pending.wake]). The leader
 * drains groups until its own row is answered, then hands the lead to the caller of the oldest queued row ([passOn]),
 * so no caller waits for more than the commits up to its own.
 *
 * Calls are not cancellable once made. A thread that owns an open manual batch ([StateDatabase.ownsOpenBatch]) writes
 * inline, the pair in a savepoint of its transaction, so a failure leaves neither in the batch its caller commits; a
 * disposable database writes inline too.
 */
class StateGroupCommit(
    private val db: StateDatabase,
    private val dispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val maxGroup: Int = MAX_GROUP,
    // How one row is written; a test replaces it to make a row fail or stall.
    private val write: (SyncEntry, Boolean) -> Unit = { entry, keepMarks -> db.upsertEntry(entry, keepMarks) },
) {
    private class Pending(
        val entry: SyncEntry,
        val keepMarks: Boolean,
        val alongside: (() -> Unit)?,
    ) {
        /** Set, before [wake] completes, once the row is answered: committed, or failed with [failure]. */
        @Volatile var done = false

        @Volatile var failure: Throwable? = null

        /** Completed when the row is answered, or when the lead is handed to this row's caller; the caller reads [done] then. */
        val wake = CompletableDeferred<Unit>()
    }

    private val queue = ConcurrentLinkedQueue<Pending>()

    private var inlineIsolations: Long = 0

    // True while a caller leads (drains) or the lead is on its way to the caller of the oldest queued row.
    private val leading = AtomicBoolean(false)
    private val commitCount = AtomicLong()
    private val rowCount = AtomicLong()
    private val inlineCount = AtomicLong()

    @Volatile private var largest = 0

    /** Test seam: called with the number of rows and the thread, after a group's commit (not after a row-by-row retry). */
    @Volatile var onGroupCommitted: ((rows: Int, thread: Thread) -> Unit)? = null

    /** Transactions that committed rows through this writer (a group is one; a retry row by row is one per row). */
    val commits: Long get() = commitCount.get()

    /** Rows committed through the queue (not the inline ones). */
    val rows: Long get() = rowCount.get()

    /** Rows written inline: the caller owned an open batch, or the database is disposable. */
    val inlineRows: Long get() = inlineCount.get()

    /** The most rows one transaction has held. */
    val largestGroup: Int get() = largest

    /** Rows waiting for a group (a test waits for this many to have queued behind a stalled commit). */
    internal val queued: Int get() = queue.size

    /**
     * Writes [entry] as [StateDatabase.upsertEntry] does, on another thread, and returns when it is committed, with what
     * [alongside] writes in the same transaction. A failure of the two (and only of these) is thrown here; neither is kept then.
     */
    suspend fun upsertEntry(
        entry: SyncEntry,
        keepMarks: Boolean = false,
        alongside: (() -> Unit)? = null,
    ) {
        if (db.isDisposable || db.ownsOpenBatch()) {
            inlineCount.incrementAndGet()
            inlineIsolated {
                db.upsertEntry(entry, keepMarks)
                alongside?.invoke()
            }
            return
        }
        val mine = Pending(entry, keepMarks, alongside)
        queue.add(mine)
        // NonCancellable: the transfer this row records has happened; a cancelled scope must not lose the row.
        withContext(NonCancellable + dispatcher) {
            if (leading.compareAndSet(false, true)) {
                lead(mine)
            } else {
                // The leader answers this row, or hands over the lead when this row is the oldest one still queued.
                mine.wake.await()
                if (!mine.done) lead(mine)
            }
        }
        mine.failure?.let { throw it }
    }

    @Suppress("TooGenericExceptionCaught")
    private fun <T> inlineIsolated(block: () -> T): T =
        synchronized(db) {
            db.beginWrite()
            if (db.conn.autoCommit) return db.batch(block)
            val countBefore = db.aliveCount
            val versionBefore = db.aliveCountVersion
            val savepoint = "group_commit_${inlineIsolations++}"
            db.conn.createStatement().use { it.execute("SAVEPOINT $savepoint") }
            try {
                val result = block()
                db.conn.createStatement().use { it.execute("RELEASE SAVEPOINT $savepoint") }
                result
            } catch (e: Throwable) {
                try {
                    db.conn.createStatement().use { it.execute("ROLLBACK TO SAVEPOINT $savepoint") }
                    db.conn.createStatement().use { it.execute("RELEASE SAVEPOINT $savepoint") }
                } catch (rollbackFailure: java.sql.SQLException) {
                    e.addSuppressed(rollbackFailure)
                }
                db.restoreAliveCount(countBefore, versionBefore)
                throw e
            }
        }

    // The caller of [mine] holds the lead: it drains groups until its own row is answered, then hands the lead on.
    // Whatever ends the loop, an Error included, the lead is passed on: the callers behind wait for it.
    @Suppress("TooGenericExceptionCaught") // an Error must still hand the lead on and fail this caller's own row
    private fun lead(mine: Pending) {
        try {
            var more = true
            while (!mine.done && more) more = drainOnce() // the next group, until this caller's own row is answered
            // Cannot happen: the row is in the queue until a drain takes it, and only the leader drains.
            if (!mine.done) abandon(mine, IllegalStateException("The state row was not in the queue of its writer"))
        } catch (t: Throwable) {
            // An Error out of a group (see writeGroup): that group's rows carry it. This caller's own row, when not in that
            // group, was never written and nobody else will, so it fails here with the same Error.
            if (!mine.done) abandon(mine, t)
            throw t
        } finally {
            passOn()
        }
    }

    // Takes the rows queued so far (up to maxGroup) into one transaction; false when there were none.
    private fun drainOnce(): Boolean {
        val group = ArrayList<Pending>()
        while (group.size < maxGroup) group.add(queue.poll() ?: break)
        if (group.isEmpty()) return false
        try {
            writeGroup(group)
        } finally {
            // Every taken row is answered, whatever happened: its caller is waiting for exactly this.
            for (p in group) answer(p)
        }
        return true
    }

    private fun answer(p: Pending) {
        p.done = true
        p.wake.complete(Unit)
    }

    private fun abandon(
        p: Pending,
        failure: Throwable,
    ) {
        queue.remove(p)
        p.failure = failure
        answer(p)
    }

    // Gives the lead to the caller of the oldest queued row, or lets it go when none is queued. A row queued between the
    // two is found by the second look: its caller either took the free lead or found it taken and relies on this look.
    private fun passOn() {
        while (true) {
            val next = queue.peek()
            if (next != null) {
                next.wake.complete(Unit)
                return
            }
            leading.set(false)
            if (queue.isEmpty() || !leading.compareAndSet(false, true)) return
        }
    }

    private fun writeOne(p: Pending) {
        write(p.entry, p.keepMarks)
        p.alongside?.invoke()
    }

    @Suppress("TooGenericExceptionCaught") // a row that fails must fail its own caller, whatever it throws
    private fun writeGroup(group: List<Pending>) {
        try {
            db.batch { for (p in group) writeOne(p) }
            commitCount.incrementAndGet()
            rowCount.addAndGet(group.size.toLong())
            if (group.size > largest) largest = group.size
            onGroupCommitted?.invoke(group.size, Thread.currentThread())
        } catch (_: Exception) {
            // The transaction was rolled back as a whole. Row by row, so that one bad row fails only its own caller.
            writeRowByRow(group)
        } catch (e: Throwable) {
            for (p in group) p.failure = e
            throw e
        }
    }

    @Suppress("TooGenericExceptionCaught") // a row that fails must fail its own caller, whatever it throws
    private fun writeRowByRow(group: List<Pending>) {
        for ((i, p) in group.withIndex()) {
            try {
                db.batch { writeOne(p) }
                commitCount.incrementAndGet()
                rowCount.incrementAndGet()
            } catch (rowFailure: Exception) {
                p.failure = rowFailure
            } catch (fatal: Throwable) {
                // An Error (realistically an OOM) is not one bad row: the rows behind it were not written and nobody retries
                // them, so they fail with it instead of being answered as done.
                for (rest in group.subList(i, group.size)) rest.failure = fatal
                break
            }
        }
    }

    companion object {
        /** The most rows one transaction takes; the callers behind it form the next group. */
        const val MAX_GROUP = 128
    }
}
