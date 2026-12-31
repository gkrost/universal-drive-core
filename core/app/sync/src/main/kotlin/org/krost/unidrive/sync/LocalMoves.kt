package org.krost.unidrive.sync

import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.DirectoryIteratorException

/** #1753: a row says where its item belongs, the mark on it where the bytes still are (its place). This moves the disk until no mark
 * is left: what is in the way of another item goes to a parking name first, and one commit names those places before a name is taken again. */
internal class LocalMoves(
    val rows: LocalMoveRows,
    val disk: LocalMoveDisk,
    private val places: MovePlaces,
    private val unfinished: UnfinishedMoves,
    private val leftOut: LeftOutMoves? = null,
) {
    enum class Mode(
        val holdsUntried: Boolean = false,
    ) { ALL, PARKED_ONLY, PREVIEW(holdsUntried = true), PREVIEW_UPLOAD }

    private val log = LoggerFactory.getLogger(LocalMoves::class.java)
    private var mode = Mode.ALL
    private var all = emptyList<OpenMove>()
    private var open = emptyList<OpenMove>()
    private var gone = emptyList<ReplacedFile>()
    var problems = emptyMap<String, Exception>()
        private set

    /** Before the scan: what an earlier pass left. */
    suspend fun run(
        mode: Mode,
        skip: (SyncEntry) -> Boolean,
    ) {
        if (mode == Mode.ALL) rows.bringAlong(skip)
        start(mode, skip)
        if (mode == Mode.ALL) makeWay()
        placeAll()
        for (one in open) if (one.done) LogPath.info(log, "Finished the move of {} to {} that an earlier pass left", LogPath.hashed(one.markedAt), LogPath.hashed(one.to))
        forget()
    }

    /** Nothing of this pass or an earlier one is open any more, as far as this object knows. */
    fun forget() {
        open = emptyList()
        gone = emptyList()
        problems = emptyMap()
        places.reset(emptyList())
    }

    val hasWork get() = open.isNotEmpty() || gone.isNotEmpty()

    /** After the merge: what this pass is about to move. */
    suspend fun begin(skip: (SyncEntry) -> Boolean) {
        rows.bringAlong(skip)
        start(Mode.ALL, skip)
        holdLeft()
    }

    private fun start(
        mode: Mode,
        skip: (SyncEntry) -> Boolean,
    ) {
        this.mode = mode
        problems = emptyMap()
        all = rows.open(skip)
        gone = if (mode == Mode.ALL) rows.replacedFiles(skip) else emptyList()
        places.reset(all, gone)
        if (mode == Mode.ALL || mode == Mode.PARKED_ONLY) leftOut?.remember(all.filter { it.leftOut && disk.isPresent(it.at) })
        for (one in all) if (!one.fixed) locate(one)
        open = all.filter { it.isOpen && (mode == Mode.ALL || (mode == Mode.PARKED_ONLY && it.isParked)) }
    }

    /** Nothing that stays is below a folder of [deletes] afterwards, and no name another item takes is in use. */
    fun makeWay(deletes: List<String> = emptyList()) {
        val doomed = deletes.mapNotNullTo(HashSet()) { places.placeOf(it)?.let { place -> places.key(place) } }
        for (one in open.filter { disk.isPresent(it.at) && places.isInTheWay(it, doomed) }.asReversed()) attempt(one) { park(one, doomed) }
        report()
        for (file in gone) if (!file.isFolder) file.discard(places, rows, disk)
        commit()
    }

    fun placeAll() {
        gone.discardFolders(places, rows, disk)
        for (one in open.sortedWith(compareBy({ depthOf(it.to) }, { it.to }))) if (one.isOpen && one.problem == null) attempt(one) { place(one) }
        gone.discardFolders(places, rows, disk)
        report()
        commit()
        holdLeft()
    }

    /** Where the bytes of [row] are; null when this computer has none, or another item's are at its path. */
    fun placeOf(row: SyncEntry): String? = places.placeOf(row.path)?.takeIf { hasBytes(row) || it == row.path }

    private fun holdLeft() {
        val tried = open.toHashSet()
        for (one in all) {
            if (one.done || one.gone) continue
            // The user took it away: nothing is left here that has to wait for a rule to go.
            if (one.leftOut && !disk.isPresent(one.at)) continue
            val isLeft = one !in tried && (mode.holdsUntried || one.isLeftHere)
            if (isLeft || one.problem != null) unfinished.keep(one.row, one.at, one.mark)
        }
    }

    private fun report() {
        val failed = open.filter { it.isOpen && it.problem != null && it.id !in problems }
        if (failed.isEmpty()) return
        problems = problems + failed.associate { it.id to checkNotNull(it.problem) }
        for (one in failed) unfinished.failed(one.row, one.at, one.mark, one.problem)
    }

    // A pass that died after a rename and before its commit: the bytes are at the parking name, or at the target already.
    private fun locate(one: OpenMove) {
        val here = disk.isPresent(one.at)
        if (here && disk.isUnchangedFile(one.row, one.at)) return
        val parked = places.parkingsOf(one).firstOrNull(disk::isPresent)
        if (parked != null) places.relocate(one, parked) else if (!here && places.carrierOf(one) == null) settleAbsent(one)
    }

    // Nothing at its place: moved already, or taken away by the user. After a failed try the plan fetches the item again.
    private fun settleAbsent(one: OpenMove) =
        if (PendingLocal.attempts(one.mark) == 0 || PendingLocal.isDelete(one.mark) || disk.isPresent(one.to)) places.finish(one) else places.giveUp(one)

    private fun park(
        one: OpenMove,
        doomed: Set<String>,
    ) {
        val parking = places.parkingFor(one, doomed)
        if (parking == one.at) return
        disk.rename(one.at, parking)
        places.relocate(one, parking)
    }

    private fun place(one: OpenMove) {
        if (!disk.isPresent(one.at)) places.carrierOf(one)?.let { if (it.isOpen && it.problem == null) attempt(it) { place(it) } }
        if (one.at == one.to) return places.finish(one)
        if (!disk.isPresent(one.at)) return settleAbsent(one)
        if (places.blocksTargetOf(one)) throw IOException("another item is still at ${one.to}")
        places.replacedAt(one.to)?.problem?.let { throw IOException("a file deleted in the cloud is still at ${one.to}", it) }
        disk.place(one.at, one.to, rows::isFile)
        places.finish(one)
    }

    // A place is written only once the renames that made it true are on disk, or a power loss leaves a mark that names nothing.
    private fun commit() {
        disk.forceChanged()
        rows.write(all, gone) { unfinished.markOf(it.id, it.mark, it.at) }
    }
}

private fun attempt(
    one: OpenMove,
    step: () -> Unit,
) {
    try {
        step()
    } catch (e: IOException) {
        one.problem = e
    } catch (e: DirectoryIteratorException) {
        one.problem = e
    }
}

private fun List<ReplacedFile>.discardFolders(
    places: MovePlaces,
    rows: LocalMoveRows,
    disk: LocalMoveDisk,
) = filter { it.isFolder }.sortedByDescending { depthOf(it.at) }.forEach { it.discard(places, rows, disk) }

// The row at its path is that of the item which took the name: once that one's file is here, the file is not the deleted item's any more.
private fun ReplacedFile.discard(
    places: MovePlaces,
    rows: LocalMoveRows,
    disk: LocalMoveDisk,
) {
    if (skipped || places.isHeld(at)) return
    try {
        val place = places.placeOf(at)
        val taken = place == null || (place == at && rows.describes(this))
        if (!taken) disk.discardUnchanged(this)
        done = !isFolder || !disk.isPresent(at) || !rows.awaitsFileAt(at)
    } catch (e: IOException) {
        problem = e
    }
}

/** When the moves of a pass run between its Pass 1 [actions]: way is made before the local deletes, and everything is placed after the last of them. */
internal class LocalMoveSteps(
    private val moves: LocalMoves,
    actions: List<SyncAction>,
) {
    private val deletes = actions.filterIsInstance<SyncAction.DeleteLocal>().map { it.path }
    private val placeAt = actions.indexOfLast { it is SyncAction.DeleteLocal || it is SyncAction.CreateRemoteFolder || it is SyncAction.MoveRemote } + 1
    private val makeWayAt = actions.indexOfFirst { it is SyncAction.DeleteLocal }.let { if (it < 0) placeAt else it }
    private var wayMade = !moves.hasWork
    private var placed = wayMade

    fun areDue(index: Int): Boolean = (!wayMade && index >= makeWayAt) || (!placed && index >= placeAt)

    fun runBefore(index: Int) {
        if (!wayMade) moves.makeWay(deletes)
        wayMade = true
        if (index < placeAt) return
        placed = true
        moves.placeAll()
    }
}
