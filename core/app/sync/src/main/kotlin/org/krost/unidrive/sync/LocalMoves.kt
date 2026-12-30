package org.krost.unidrive.sync

import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.DirectoryIteratorException

/**
 * #1753: a row says where its item belongs, the mark on it where the bytes still are (its place). This moves the disk until no mark
 * is left: what is in the way of another item goes to a parking name first, and one commit names those places before a name is taken again.
 */
internal class LocalMoves(
    val rows: LocalMoveRows,
    val disk: LocalMoveDisk,
    private val places: MovePlaces,
    private val unfinished: UnfinishedMoves,
) {
    enum class Mode(
        val holdsUntried: Boolean = false,
    ) { ALL, PARKED_ONLY, PREVIEW(holdsUntried = true), PREVIEW_UPLOAD }

    private val log = LoggerFactory.getLogger(LocalMoves::class.java)

    suspend fun run(
        mode: Mode,
        skip: (SyncEntry) -> Boolean,
    ) {
        if (mode == Mode.ALL) rows.bringAlong(skip)
        val all = rows.open(skip)
        places.reset(all)
        for (one in all) if (!one.fixed) locate(one)
        val open = all.filter { it.isOpen && (mode == Mode.ALL || (mode == Mode.PARKED_ONLY && it.isParked)) }
        move(open, all, mode)
        val left = (all - open.toSet()).filterNot { it.done || it.gone }
        for (one in left) if (mode.holdsUntried || one.isLeftHere) unfinished.keep(one.row, one.at, one.mark)
    }

    private fun move(
        open: List<OpenMove>,
        all: List<OpenMove>,
        mode: Mode,
    ) {
        if (mode == Mode.ALL) for (one in open.filter { disk.isPresent(it.at) && places.isInTheWay(it) }.asReversed()) attempt(one) { park(one) }
        commit(all)
        for (one in open.sortedWith(compareBy({ depthOf(it.to) }, { it.to }))) if (one.isOpen && one.problem == null) attempt(one) { place(one) }
        for (one in open) if (one.isOpen) unfinished.failed(one.row, one.at, one.mark, one.problem)
        commit(all)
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

    private fun park(one: OpenMove) {
        val parking = places.parkingFor(one)
        if (parking == one.at) return
        disk.rename(one.at, parking)
        places.relocate(one, parking)
    }

    private fun place(one: OpenMove) {
        if (!disk.isPresent(one.at)) places.carrierOf(one)?.let { if (it.isOpen && it.problem == null) attempt(it) { place(it) } }
        if (one.at == one.to) return places.finish(one)
        if (!disk.isPresent(one.at)) return settleAbsent(one)
        if (places.blocksTargetOf(one)) throw IOException("another item is still at ${one.to}")
        disk.place(one.at, one.to)
        places.finish(one)
        LogPath.info(log, "Finished the move of {} to {} that an earlier pass left", LogPath.hashed(one.markedAt), LogPath.hashed(one.to))
    }

    // A place is written only once the renames that made it true are on disk, or a power loss leaves a mark that names nothing.
    private fun commit(all: List<OpenMove>) {
        disk.forceChanged()
        rows.write(all) { unfinished.markOf(it.id, it.mark, it.at) }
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
}
