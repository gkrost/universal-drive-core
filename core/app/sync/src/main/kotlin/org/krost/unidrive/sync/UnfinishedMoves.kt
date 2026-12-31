package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.util.TreeSet

/** #1790: the local moves this pass could not finish. Until one is, nothing at or below its two ends is sent, deleted, created or fetched. */
internal class UnfinishedMoves(
    private val db: StateDatabase,
    private val keyOf: (String) -> String,
    private val maxAttempts: Int,
    private val warn: (String) -> Unit,
) {
    private val log = LoggerFactory.getLogger(UnfinishedMoves::class.java)
    private val ends = TreeSet<String>()
    private val fileTargets = HashSet<String>()
    private val tries = HashMap<String, Int>()
    private val strays = HashSet<String>()
    private var preview = false

    fun clear(preview: Boolean) {
        this.preview = preview
        ends.clear()
        fileTargets.clear()
        tries.clear()
    }

    val isEmpty get() = ends.isEmpty()

    fun holds(row: SyncEntry): Boolean = !preview && row.remoteId in tries

    fun keep(
        row: SyncEntry,
        at: String,
        mark: String,
    ) = hold(checkNotNull(row.remoteId), tries[row.remoteId] ?: PendingLocal.attempts(mark), row.isFolder, at, row.path)

    fun failed(
        row: SyncEntry,
        at: String,
        mark: String,
        problem: Exception?,
    ) {
        val attempt = PendingLocal.attempts(mark) + 1
        hold(checkNotNull(row.remoteId), attempt, row.isFolder, at, row.path)
        LogPath.info(log, "The move of {} to {} failed {} time(s) ({}: {}); the next pass tries it again", LogPath.hashed(at), LogPath.hashed(row.path), attempt, problem?.javaClass?.simpleName, LogPath.atDebug(problem?.message))
        warnAt(attempt, at, row.path)
    }

    fun failedInPlan(
        id: String,
        isFolder: Boolean,
        attempt: Int,
        from: String,
        to: String,
    ) {
        hold(id, attempt, isFolder, from, to)
        warnAt(attempt, from, to)
    }

    /** [parked] is what the scan left alone. A file no mark explains may hold an edit of the user's, so it is named once. */
    fun warnOfStrays(parked: Set<String>) {
        val fresh = parked - strays
        if (fresh.isEmpty()) return
        val known = db.pendingLocalMarks().mapNotNullTo(HashSet()) { (row, _) -> row.remoteId?.let(::parkingLeafOf) }
        for (path in fresh) {
            if (path.split('/').any { it in known }) continue
            strays += path
            warn("$path was put aside by an interrupted sync that is no longer known. It is not synced. Give it another name to keep it, or delete it.")
        }
    }

    private fun warnAt(
        attempt: Int,
        from: String,
        to: String,
    ) {
        if (attempt == maxAttempts) warn("$to: renamed in the cloud, but moving it here from $from failed $attempt times. Every sync tries again; until then changes to it wait. Is a program using it?")
    }

    private fun hold(
        id: String,
        attempt: Int,
        isFolder: Boolean,
        from: String,
        to: String,
    ) {
        tries[id] = attempt
        ends += listOf(keyOf(from), keyOf(to))
        if (!isFolder) fileTargets += keyOf(to)
    }

    fun markOf(
        id: String,
        mark: String,
        at: String,
    ): String = PendingLocal.placedAt(mark, at, tries[id] ?: PendingLocal.attempts(mark))

    /** [plan] without what waits. A later delivery may have renamed an item again: its row's new path is an end of the move too. */
    fun withoutWaiting(plan: List<SyncAction>): List<SyncAction> {
        if (isEmpty) return plan
        db.getEntriesByRemoteIds(tries.keys).values.mapTo(ends) { keyOf(it.path) }
        val (waiting, now) = plan.partition(::waits)
        db.batch { waiting.forEach(::remember) }
        return now
    }

    /** A folder that is deleted or moves would take what is below it along: it waits for an end below it. So does one that is created again for it. */
    fun waits(action: SyncAction): Boolean {
        if (isEmpty || (preview && action is SyncAction.MoveLocal)) return false
        val from = (action as? SyncAction.MoveRemote)?.fromPath ?: (action as? SyncAction.MoveLocal)?.fromPath
        // A file can take the name of a deleted folder only once that is empty: what is deleted below its target does not wait.
        val holdsBelow = { end: String -> end in ends && (action !is SyncAction.DeleteLocal || end !in fileTargets) }
        if (listOfNotNull(action.path, from).map(keyOf).any { key -> key in ends || ancestors(key).any(holdsBelow) }) return true
        val taken = if (action is SyncAction.DeleteLocal || action is SyncAction.DeleteRemote || action is SyncAction.CreateRemoteFolder) action.path else from ?: return false
        return keyOf(taken).let { ends.ceiling("$it/")?.startsWith("$it/") == true }
    }

    /** What is delivered once and is not planned again from the rows: a new folder and a rename. [WaitingConflicts] keeps the deletes. */
    fun remember(action: SyncAction) {
        when (action) {
            is SyncAction.CreatePlaceholder -> oweFolder(action.path, action.remoteItem)
            is SyncAction.Conflict -> action.remoteItem?.takeIf { !it.deleted }?.let { oweFolder(action.path, it) }
            is SyncAction.MoveLocal -> db.getEntryByRemoteId(action.remoteItem.id)?.let { if (it.path != action.fromPath && db.pendingLocalMarkAt(it.path) == null) db.setPendingLocal(it.path, PendingLocal.move(action.fromPath)) }
            else -> Unit
        }
    }

    private fun oweFolder(
        path: String,
        item: CloudItem,
    ) {
        if (item.isFolder && db.pendingLocalMarkAt(path) == null) db.setPendingLocal(path, PendingLocal.untried(PendingLocal.MKDIR))
    }
}

/** Where the bytes of the row still are, when its [mark] says so: a move, or a delete that waits for its item's move. */
internal fun PendingLocal.placeOf(mark: String): String? = moveFrom(mark) ?: base(mark).removePrefix("$DELETE\t").takeIf { isDelete(mark) && it.startsWith('/') }

internal fun PendingLocal.isDelete(mark: String): Boolean = base(mark).let { it == DELETE || it.startsWith("$DELETE\t/") || it == DELETE_OF_FOLDER_TO_CREATE }

private const val DELETE_OF_FOLDER_TO_CREATE = PendingLocal.DELETE + "\t" + PendingLocal.MKDIR

/** [mark] with another place and count. The count is always written, or a name that ends like one would be read as one. */
internal fun PendingLocal.placedAt(
    mark: String,
    place: String,
    attempts: Int,
): String = (if (isDelete(mark)) "$DELETE\t" else MOVE_PREFIX) + place + "\t#" + attempts

internal fun StateDatabase.oweDelete(row: SyncEntry) {
    val mark = pendingLocalMarkAt(row.path)
    val place = mark?.let(PendingLocal::placeOf)
    when {
        mark != null && PendingLocal.isDelete(mark) -> return
        place != null -> setPendingLocal(row.path, PendingLocal.placedAt(PendingLocal.DELETE, place, PendingLocal.attempts(mark)))
        else -> setPendingLocal(row.path, PendingLocal.untried(if (mark?.let(PendingLocal::base) == PendingLocal.MKDIR) DELETE_OF_FOLDER_TO_CREATE else PendingLocal.DELETE))
    }
}

/** The item is in the cloud: a delete that an earlier pass left must not be made up for. A move it waited for is still owed. */
internal fun StateDatabase.clearDeleteMark(path: String) {
    val mark = pendingLocalMarkAt(path)?.takeIf(PendingLocal::isDelete) ?: return
    val place = PendingLocal.placeOf(mark)
    when {
        place != null -> setPendingLocal(path, PendingLocal.placedAt(PendingLocal.MOVE_PREFIX, place, PendingLocal.attempts(mark)))
        PendingLocal.base(mark) == DELETE_OF_FOLDER_TO_CREATE -> setPendingLocal(path, PendingLocal.untried(PendingLocal.MKDIR))
        else -> clearPendingLocal(path)
    }
}

/** [leftOut]: no try failed, an exclude pattern or an ignore rule matches the new name. */
class UnfinishedLocalMove(
    val from: String,
    val to: String,
    val attempts: Int,
    val leftOut: Boolean = false,
)

fun StateDatabase.unfinishedLocalMoves(): List<UnfinishedLocalMove> {
    val leftOut = leftOutMoves()
    return openLocalMoves(leftOut).filter { it.attempts > 0 || it.leftOut }.sortedWith(compareBy({ -it.attempts }, { it.to }))
}

/** A renamed item that is at or below [path], or above it, and is not moved here yet: a command that goes by the path would meet another file there, or none. */
fun StateDatabase.openLocalMoveAt(path: String): UnfinishedLocalMove? {
    val at = path.trimEnd('/')
    val covers = { one: String -> one == at || one.startsWith("$at/") || at.startsWith("$one/") }
    return openLocalMoves(emptySet()).firstOrNull { covers(it.from) || covers(it.to) }
}

private fun StateDatabase.openLocalMoves(leftOut: Set<String>): List<UnfinishedLocalMove> =
    pendingLocalMarks().mapNotNull { (row, mark) -> PendingLocal.placeOf(mark)?.let { UnfinishedLocalMove(it, row.path, PendingLocal.attempts(mark), row.remoteId in leftOut) } }
