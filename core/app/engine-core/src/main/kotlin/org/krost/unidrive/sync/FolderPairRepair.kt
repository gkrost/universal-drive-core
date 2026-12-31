package org.krost.unidrive.sync

import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path

/**
 * #1835: what versions up to 0.0.12 left behind when two folders here stood for one cloud folder: rows below the wrong one of
 * the two, files without a row, and cloud files without a row, which a blind upload would replace.
 *
 * Rows below the wrong folder stay valid where they are ([FolderPairs.rowElsewhere]): nothing moves and nothing is sent.
 * Once per profile, and only where two folders of one user folder meet, the drive is listed in full and both sides of
 * every conflict in these folders are kept. [STAGE] says how far that is. It changes in the transaction of the step it
 * records, so a pass that is killed starts the step again.
 */
internal class FolderPairRepair(
    private val db: StateDatabase,
    private val syncRoot: Path,
) {
    class Result(
        val pairs: FolderPairs,
        val held: Set<String>,
    )

    private val log = LoggerFactory.getLogger(FolderPairRepair::class.java)

    /** The folders here in which a pass that repairs keeps both sides of a conflict. */
    @Volatile
    var keepsBoth: Set<String> = emptySet()
        private set

    @Volatile
    var held: Set<String> = emptySet()
        private set

    fun begin(
        rows: List<SyncEntry>,
        here: Set<String>,
        pass: FolderPairing.Pass,
    ): Result {
        keepsBoth = emptySet()
        held = emptySet()
        val byName = FolderPairs.of(rows, here)
        val stage = db.getSyncState(STAGE)
        if (stage == NOTHING) return Result(byName, held)
        var outside = rowsOutside(rows)
        val met = meeting(rows, here, outside)
        if (stage == null) {
            if (met.isEmpty()) {
                db.setSyncState(STAGE, NOTHING)
                return Result(byName, held)
            }
            outside = db.batch { startOver(outside, byName) }
        }
        if (db.getSyncState(STAGE) != REST) keepsBoth = met
        // Until the listing was read, a file here without a row may be one the cloud holds: a pass that lists nothing leaves it.
        if (!pass.gathers && db.getSyncState(STAGE) == LISTING) held = met
        if (stage == REST && outside.isEmpty()) db.setSyncState(STAGE, NOTHING)
        val elsewhere = outside.associate { it.cloudPath to it.path }
        return Result(FolderPairs(byName.cloudOf, elsewhere, outside.filter { it.isFolder && it.path != it.cloudPath }.mapTo(HashSet()) { it.cloudPath }), held)
    }

    /** In the transaction that ends a pass. A one-way or scoped pass, and one whose listing was incomplete, leave the repair open. */
    fun ended(pass: FolderPairing.Pass) {
        val stage = db.getSyncState(STAGE)
        if (stage != LISTING && stage != LISTED || !pass.gathers) return
        val listed = stage == LISTED || !pass.scoped && db.getSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY) != "true"
        if (!listed) return
        db.setSyncState(STAGE, if (pass.settles) REST else LISTED)
    }

    private fun startOver(
        outside: List<PlacedRow>,
        byName: FolderPairs,
    ): List<PlacedRow> {
        // Two files here want one cloud file: the one at its place has no row, the other has it. The listing pairs both anew.
        val (contested, rest) = outside.partition { !it.isFolder && isContested(it, byName) }
        contested.forEach { db.deleteEntry(it.path) }
        db.setSyncState(RemoteGather.INCOMPLETE_ENUMERATION_KEY, "true")
        db.setSyncState(STAGE, LISTING)
        log.info("#1835: two folders here stood for one cloud folder; the drive is listed once to sort them out ({} rows elsewhere, {} contested)", rest.size, contested.size)
        return rest
    }

    private fun isContested(
        row: PlacedRow,
        byName: FolderPairs,
    ): Boolean {
        val own = byName.toLocal(row.cloudPath)
        if (own == row.path || db.getEntry(own)?.isPendingUpload == false) return false
        return safeResolveLocalOrNull(syncRoot, own)?.let { Files.isRegularFile(it, LinkOption.NOFOLLOW_LINKS) } == true
    }

    // Every cloud name of the user folders that have a row, also one whose folder row is missing.
    private fun rowsOutside(rows: List<SyncEntry>): List<PlacedRow> {
        val placeOf = rows.filter { it.isFolder && it.remoteId != null }.associate { FolderPairs.topOf(it.remotePath ?: it.path) to FolderPairs.topOf(it.path) }
        val names = placeOf.flatMap { (cloud, local) -> listOfNotNull(userFolderOf(cloud), userFolderOf(local)).flatten() }.toSet()
        return names.flatMap { db.rowsOutside(it, placeOf[it] ?: it) }
    }

    // The folders of each user folder in which rows or folders of two names meet.
    private fun meeting(
        rows: List<SyncEntry>,
        here: Set<String>,
        outside: List<PlacedRow>,
    ): Set<String> {
        val known = rows.filter { it.isFolder && it.remoteId != null }.flatMap { listOf(FolderPairs.topOf(it.path), FolderPairs.topOf(it.remotePath ?: it.path)) }.toSet()
        val apart = outside.flatMapTo(HashSet()) { listOf(FolderPairs.topOf(it.path), FolderPairs.topOf(it.cloudPath)) }
        return XDG_ALIAS_GROUPS
            .filter { names -> known.any(names::holdsName) && (here.count(names::holdsName) > 1 || apart.any(names::holdsName)) }
            .flatMapTo(HashSet()) { names -> (here + known + apart).filter(names::holdsName) }
    }

    companion object {
        const val STAGE = "folder_pair_repair"
        const val LISTING = "listing"
        const val LISTED = "listed"
        const val REST = "rows_elsewhere"
        const val NOTHING = "done"
    }
}
