package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.DuplicateNames
import org.krost.unidrive.engine.PlacedNamespace
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path

internal class GoneProof(
    val gone: (Collection<SyncEntry>) -> Set<String>,
    val lost: (Collection<SyncEntry>) -> Set<String>,
)

/** #1751: the merge moves a renamed item's row and marks it with the old path. The next pass moves the file before it scans, or it would undo the rename in the cloud. */
internal class PlannedMoves(
    private val db: StateDatabase,
    private val syncRoot: Path,
) {
    /** This pass found the sync root empty, maybe a disk that is not mounted: what it finds or writes there settles no planned move. */
    @Volatile var held = false
    private val replacedFiles = ReplacedFiles(db)

    fun keeps(path: String): Boolean = held && db.pendingLocalMarkAt(path)?.let(PendingLocal::isPlanned) == true

    fun landed(path: String) {
        if (!keeps(path)) db.clearPendingLocal(path)
    }

    /** Rows of deleted items of this delivery that moves something, by the path the plan has for them. */
    val deleted = HashMap<String, String>()

    /** The paths whose file, as the scan saw it, belongs to an item that is not there any more. */
    val left = HashSet<String>()

    val goneWithFolder = HashSet<String>()
    var movedRows = false
        private set

    fun record(
        moving: Map<String, CloudItem>,
        delivered: Map<String, CloudItem>,
        plan: List<SyncAction>,
        proof: GoneProof?,
        merge: () -> Unit,
    ) {
        deleted.clear()
        left.clear()
        goneWithFolder.clear()
        val (turned, before) = db.getEntriesByRemoteIds(moving.values.map { it.id }).let { rows -> rows.values.filter { isTurned(it, moving) }.let { it to rows - it.mapTo(HashSet()) { row -> row.remoteId } } }
        val renames = moving.any { (key, item) -> !item.deleted && before[item.id]?.let { isRenamed(key, item, it) } == true }
        val new = moving.filterValues { !it.deleted && it.id !in before }
        movedRows = renames || turned.isNotEmpty() || db.hasFolderReplacedOrReplacing(new)
        if (!movedRows && db.pendingLocalMarks().isEmpty()) return merge()
        if (movedRows) deleted += db.rememberDeletes(plan, delivered)
        val marked = db.pendingLocalMarks()
        val marks = marked.associate { (row, mark) -> row.remoteId to mark }
        val places = marked.mapNotNull { (row, mark) -> PendingLocal.placeOf(mark)?.let { row.path to it } }.toMap()
        val overtaken = marked.filter { (row, _) -> row.isFolder }.mapNotNull { (row, mark) -> PendingLocal.placeOf(mark)?.takeIf { place -> moving[place]?.let { !it.deleted && it.id != row.remoteId } == true }?.let { row to it } }
        val alive = delivered.values.filterNot { it.deleted }.mapTo(HashSet()) { it.id }
        val replaced = db.getEntriesByPaths(moving.filterValues { !it.deleted }.keys).filter { (path, row) -> row.remoteId != moving.getValue(path).id }.values
        val undelivered =
            undeliveredBelow(before.values.filter { it.isFolder }, moving.values.associateBy { it.id }, delivered, alive, replaced.filter { it.isFolder }.mapTo(HashSet()) { it.path }) { it.path in places } +
                overtaken.flatMap { (_, place) -> db.getEntriesByPrefix("$place/").filter { it.remoteId != null && it.remoteId !in alive } }
        val below = replaced.filter { it.isFolder }.flatMap { db.getEntriesByPrefix(it.path + "/") }
        val affected = (before.values + undelivered + replaced + below + marked.map { it.first }).filter { it.remoteId != null }.associateBy { checkNotNull(it.remoteId) }
        val was = affected.mapValues { (_, row) -> placeOf(row.path, places) }
        val lost = proof?.lost(affected.values).orEmpty()
        val gone = proof?.gone(affected.values).orEmpty() + marked.filter { (_, mark) -> PendingLocal.isDelete(mark) }.mapNotNull { (row, _) -> row.remoteId }
        places.values.filter { moving[it]?.deleted == false }.forEach(db::dropScannedRowAt)
        merge()
        val merged = db.getEntriesByRemoteIds(affected.keys)
        val folders = newPlaces(affected, merged, alive) +
            overtaken.mapNotNull { (row, place) -> merged[row.remoteId]?.let { place to it.path } }
        follow(undelivered, folders, marks, alive)
        retire(affected, was, gone)
        turned.mapTo(left) { it.path }
        turned.forEach(db::oweOtherKind)
        replacedFiles.add(turned.map { it to it.path })
        val items = moving.values.associateBy { it.id }
        val (roots, now) = db.getEntriesByRemoteIds(affected.keys).entries.partition { PlacedNamespace.isRootId(it.key) }.let { (roots, others) -> roots.associate { was.getValue(it.key) to it.value.path } to others.associate { it.key to it.value } }
        for ((id, row) in now) {
            if (row.path == affected.getValue(id).path) continue
            // #1796: the bytes are the old ones, also when the plan fetches nothing because the item at the new name read the same.
            if (row.isHydrated && items[id]?.let { Reconciler.renamedContentChanged(it, affected.getValue(id)) } == true) db.upsertEntry(row.copy(isHydrated = false), keepMarks = true)
            marks[id]?.takeIf { PendingLocal.placeOf(it) == null }?.let { db.setPendingLocal(row.path, it) }
        }
        markPlaces(now, was, marks, roots)
        if (movedRows) disown(replaced, affected.keys + new.values.filterNot { it.isFolder }.map { it.id }, gone)
        oweLost(lost.intersect(gone).map(affected::getValue), plan)
    }

    private fun newPlaces(
        affected: Map<String, SyncEntry>,
        merged: Map<String, SyncEntry>,
        alive: Set<String>,
    ): Map<String, String> =
        affected.filter { (id, row) -> row.isFolder && !PlacedNamespace.isRootId(id) && merged[id].let { it != null && (it.path != row.path || id in alive) } }
            .entries.associate { (id, row) -> row.path to merged.getValue(id).path }

    private fun follow(
        left: List<SyncEntry>,
        folders: Map<String, String>,
        marks: Map<String?, String>,
        alive: Set<String>,
    ) {
        for (row in left) {
            val folder = ancestors(row.path).firstOrNull { it in folders } ?: continue
            val path = folders.getValue(folder) + row.path.removePrefix(folder)
            if (db.getEntry(path)?.remoteId in alive) {
                db.dropRowOf(row)
                continue
            }
            db.upsertEntry(row.copy(path = path), keepMarks = true)
            marks[row.remoteId]?.let { db.setPendingLocal(path, it) }
        }
    }

    private fun disown(
        replaced: Collection<SyncEntry>,
        known: Set<String>,
        gone: Set<String>,
    ) {
        for (folder in replaced) {
            if (!folder.isFolder || db.getEntry(folder.path)?.remoteId !in known || db.getEntryByRemoteId(checkNotNull(folder.remoteId)) != null) continue
            for (row in db.getEntriesByPrefix(folder.path + "/")) if (row.remoteId in gone) oweDelete(row)
        }
    }

    // The plan knows a delete by its path. That is another item's now, and the row went along with a renamed folder. One that holds something unsent is a new folder here.
    private fun oweLost(
        lost: List<SyncEntry>,
        plan: List<SyncAction>,
    ) {
        if (!movedRows) return
        for (was in lost) {
            val row = db.getEntryByRemoteId(checkNotNull(was.remoteId)) ?: continue
            val holdsUnsent = row.isFolder && plan.any { (it is SyncAction.Upload || it is SyncAction.Conflict) && it.path.startsWith(was.path + "/") }
            if (holdsUnsent) db.dropRowOf(row) else oweDelete(row)
        }
    }

    private fun oweDelete(row: SyncEntry) {
        if (db.pendingLocalMarkAt(row.path)?.let(PendingLocal::isDelete) == true) return
        goneWithFolder += checkNotNull(row.remoteId)
        db.oweDelete(row)
    }

    // #1792: only the file of an item that is proven [gone] is taken for a deleted one; a folder goes only when it is empty. A row can also go because a listing did not reach the item's new place.
    private fun retire(
        affected: Map<String, SyncEntry>,
        was: Map<String, String>,
        gone: Set<String>,
    ) {
        val alive = db.getEntriesByRemoteIds(affected.keys)
        val takers = db.getEntriesByPaths(affected.values.map { it.path }).filterValues { it.remoteId != null && it.remoteId !in affected }
        val replaced = mutableListOf<Pair<SyncEntry, String>>()
        for ((id, row) in affected) {
            if (alive[id]?.path == row.path) continue
            val place = was.getValue(id)
            val taker = takers[row.path]
            if (id !in alive && place == row.path && taker?.isFolder == row.isFolder) continue
            left += row.path
            if ((id in gone || row.isFolder) && id !in alive) replaced += row to place
            // What is here at the new item's path is this one's. The plan compared the two and may have found nothing to do.
            if (taker?.isFolder == false) db.upsertEntry(taker.copy(isHydrated = false, localMtime = null, localSize = null), keepMarks = true)
            if (taker?.isFolder == true && db.pendingLocalMarkAt(row.path) == null) db.setPendingLocal(row.path, PendingLocal.untried(PendingLocal.MKDIR))
        }
        replacedFiles.add(replaced)
    }

    // A row needs a mark when its bytes are not where its path and the marks of the folders above it say, or when a moving folder would take them along.
    private fun markPlaces(
        now: Map<String, SyncEntry>,
        was: Map<String, String>,
        marks: Map<String?, String>,
        roots: Map<String, String>,
    ) {
        val open = db.pendingLocalMarks().mapNotNull { (row, mark) -> PendingLocal.placeOf(mark)?.let { row to it } }
        val own = open.associateTo(HashMap()) { (row, place) -> row.path to place }
        val folderAt = open.filter { it.first.isFolder }.associateTo(HashMap()) { (row, place) -> row.path to place }
        for ((place, path) in roots) if (place != path) folderAt[path] = place // moves without a mark, see [LocalMoveRows]
        val goesTo = folderAt.entries.associateTo(HashMap()) { (path, place) -> place to path }
        val byDepth = now.entries.sortedBy { (_, row) -> depthOf(row.path) }
        val (folders, files) = byDepth.partition { (_, row) -> row.isFolder }
        // Twice for the folders: one that stays can be below the old place of one that goes deeper.
        for ((id, row) in folders + folders + files) {
            val place = was.getValue(id)
            if (own[row.path] == place || (placeBelow(row.path, folderAt) == place && placeBelow(place, goesTo) == row.path)) continue
            val mark = marks[id]
            val keep = held && mark?.let(PendingLocal::isPlanned) == true
            if (!keep && !(hasBytes(row) && isPresent(place))) continue
            db.setPendingLocal(row.path, if (mark != null && PendingLocal.isDelete(mark)) PendingLocal.placedAt(mark, place, PendingLocal.attempts(mark)) else PendingLocal.planned(place))
            own[row.path] = place
            if (row.isFolder) { folderAt[row.path] = place; goesTo[place] = row.path }
        }
    }

    private fun placeBelow(
        path: String,
        folders: Map<String, String>,
    ): String = ancestors(path).firstOrNull { it in folders }?.let { folders.getValue(it) + path.removePrefix(it) } ?: path

    // Only the merge can tell the rows of a folder that is renamed without them from those of a new item that takes its name. A row without its bytes follows the folder in any case: [LocalMoves] could not tell it later.
    private fun undeliveredBelow(
        folders: List<SyncEntry>,
        moving: Map<String, CloudItem>,
        delivered: Map<String, CloudItem>,
        alive: Set<String>,
        replaced: Set<String>,
        isElsewhere: (SyncEntry) -> Boolean,
    ): List<SyncEntry> {
        val renamed = folders.filter { row -> !moving.getValue(checkNotNull(row.remoteId)).deleted && (row.remotePath ?: row.path) != moving.getValue(checkNotNull(row.remoteId)).path }
        if (renamed.isEmpty()) return emptyList()
        return renamed.flatMap { folder ->
            val taken = isElsewhere(folder) || ancestors(folder.path).any { it in replaced } || delivered[folder.remotePath ?: folder.path]?.let { !it.deleted && it.id != folder.remoteId } == true
            db.getEntriesByPrefix(folder.path + "/").filter { (taken || isElsewhere(it) || !it.isHydrated || it.remoteId in deleted.values) && it.remoteId != null && it.remotePath == null && it.remoteId !in alive }
        }
    }

    // An item below a folder that could not move yet is where that folder is.
    private fun placeOf(
        path: String,
        places: Map<String, String>,
    ): String = if (places.isEmpty()) path else (sequenceOf(path) + ancestors(path)).firstOrNull { it in places }?.let { places.getValue(it) + path.removePrefix(it) } ?: path

    private fun isPresent(path: String): Boolean = safeResolveLocalOrNull(syncRoot, path)?.let { Files.exists(it, NOFOLLOW_LINKS) } == true
}

private fun StateDatabase.rememberDeletes(
    plan: List<SyncAction>,
    delivered: Map<String, CloudItem>,
): List<Pair<String, String>> = plan.filter(::isDelete).mapNotNull { action -> rememberDelete(action, delivered)?.let { action.path to it } }

private fun isDelete(action: SyncAction): Boolean = action is SyncAction.DeleteLocal || action is SyncAction.RemoveEntry || (action is SyncAction.Conflict && action.remoteItem?.deleted == true)

internal fun ancestors(path: String): Sequence<String> = generateSequence(path.substringBeforeLast('/', "")) { it.substringBeforeLast('/', "") }.takeWhile { it.isNotEmpty() }

/** As the merge drops a row whose path another item takes. A trashed one would come back as an item that is here already. */
internal fun StateDatabase.dropRowOf(row: SyncEntry) = getEntryByRemoteId(checkNotNull(row.remoteId))?.let { deleteEntry(it.path) }

private fun StateDatabase.hasFolderReplacedOrReplacing(new: Map<String, CloudItem>): Boolean =
    new.isNotEmpty() && getEntriesByPaths(new.keys).any { (path, row) -> row.remoteId != null && (row.isFolder || new[path]?.isFolder == true) }

private fun StateDatabase.dropScannedRowAt(place: String) {
    if (getEntry(place)?.let { it.remoteId == null } == true) deleteEntry(place)
}

/** Writes back the [rows] whose path a prefix rename left free, each with its mark. */
internal fun StateDatabase.putBack(rows: Map<SyncEntry, String?>) {
    for ((entry, mark) in rows) {
        if (getEntry(entry.path) != null) continue
        upsertEntry(entry)
        if (mark != null) setPendingLocal(entry.path, mark)
    }
}

private fun isRenamed(
    key: String,
    item: CloudItem,
    row: SyncEntry,
): Boolean =
    (row.remotePath ?: row.path) != PathNormalizer.nfc(item.path) ||
        (DuplicateNames.keyOf(row.path, row.remotePath) != null && DuplicateNames.keyOf(key, item.path) == null)
