package org.krost.unidrive.engine

import kotlinx.coroutines.withContext
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaCursorExpiredException
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.http.Priority
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.EnumerationTracker
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.setSyncStateIfChanged
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.stagedRowsSnapshot
import org.slf4j.Logger
import java.time.Instant
import java.util.HexFormat

/**
 * The remote gather of one profile: provider delta paging into a map of changes, the per-page staging in
 * `scan_staging` and the cursor in `sync_state`, the collision rule for same-named remote items, the absence sweep of a
 * full listing, the tracked-scope transition, and the commit of gathered items into `sync_entries`.
 *
 * The mirror engine's sync pass (`SyncEngine.syncOnce`; its streaming gather reuses the admission, path resolution,
 * collision report and absence sweep) and the mount's enumeration ([RemoteEnumeration]) both use it.
 *
 * State it carries for the lifetime of the engine: the recently uploaded paths ([markRecentlyUploaded]), the collided
 * paths of the last gather ([isCollided]) and whether the last first-sync adopted the remote cursor without listing
 * ([fastBootstrapActive]).
 */
class RemoteGather(
    private val provider: CloudProvider,
    private val db: StateDatabase,
    private val guard: RemoteOperationGuard,
    private val options: Options,
    private val listener: Listener,
    // Canonical top-level remote name -> the locale-aliased local folder that stands for it. The alias rule reads the
    // sync root and the XDG user dirs, so the mirror engine supplies it; no alias means identity paths.
    private val localTopAliases: (remoteChanges: Map<String, CloudItem>) -> Map<String, String> = { emptyMap() },
    // The engine's logger, so the log lines keep their logger name.
    private val log: Logger,
    // Whether the collision key folds case (NameKey.foldsCase): true when the provider or the local file system folds
    // case. The engine passes it; a test runs the case-twin rules on any host.
    private val foldGatherKeys: Boolean = NameKey.foldsCase(provider.caseSensitivity, NameKey.platformFoldsCase),
    // Whether the local sync root holds a folder at a remote path, for the scope roots the engine may create
    // ([creatableScopeRoots]). The mirror engine supplies it; none means no root is created.
    private val localFolderExists: (remotePath: String) -> Boolean = { false },
) {
    /** Public so the mount's enumeration can read this gather's cursor. */
    val cursorState = CursorState(db)
    val localMoves = LocalMoves(db, log) // what the mount's merge does not move back

    /** What the gather is asked to do, fixed per engine. */
    data class Options(
        // The provider type, for the log lines only.
        val providerId: String = "",
        // On a first sync, adopt the remote's current cursor without listing.
        val fastBootstrap: Boolean = false,
    )

    /**
     * Where the gather reports to. The mirror engine forwards to its progress reporter,
     * its skipped-ops log and its view-invalidation sink; every method defaults to a no-op.
     */
    interface Listener {
        /** The remote phase's running item count (the reporter's "remote" heartbeat). */
        fun onScanProgress(count: Int) {}

        /** An operator-facing warning. */
        fun onWarning(message: String) {}

        /** A skipped-ops.jsonl record; the listener drops it on a dry-run. */
        fun onSkippedOp(
            label: String,
            path: String,
            reason: String,
            dryRun: Boolean,
        ) {}

        /**
         * Rows changed in state.db: [changedPaths], or the whole view when [full]. [moved] carries the renames the merge
         * detected, so a consumer can move a placeholder instead of recreating it; [changedPaths] holds both paths.
         */
        fun onViewInvalidated(
            changedPaths: Set<String>,
            full: Boolean,
            moved: List<RemoteMerge.Move> = emptyList(),
        ) {}
    }

    // True when a gather took the fast-bootstrap branch (cursor adopted without enumeration). The mirror engine reads it
    // in its apply pass (adopt-on-name-match for top-level folders) and resets it at the start of every pass.
    @Volatile
    var fastBootstrapActive = false

    /** The trees below a folder outside the drive root that the last full listing found ([OutsideRoot]). */
    val outsideRoot = OutsideRoot(db)

    /** True when state.db tracks [remotePath] (see [RemoteOperationGuard.isTracked]). */
    fun isTracked(remotePath: String): Boolean = guard.isTracked(remotePath)

    /** Whether every delta of the provider is a full listing. */
    val deltaIsFullListing: Boolean get() = provider.deltaIsFullListing

    /**
     * Places the items a provider marks [CloudItem.trashed] under the trash's root and those it marks [CloudItem.backup]
     * under the backups' root, and adds the root folders. While the backups are off, a listed backup item is left out
     * and named unreachable, its row kept. Every path that gathers pages calls this on each page before it resolves
     * paths, admits items and counts the unreachable ones.
     */
    fun placeTrashed(page: DeltaPage): DeltaPage {
        val from = if (guard.backups.enabled) page else withoutBackups(page)
        val trackedIdAt: (String) -> String? = { db.getEntry(it)?.remoteId }
        val trash = guard.trash
        val inTrash = trash.place(from.items, trackedIdAt) { liveTopLevelNames(TrashNamespace.ROOT_ID, BackupsNamespace.ROOT_ID) }
        // The backups yield to the trash: its root, placed on this page or kept from an earlier one, holds its name first.
        val placed =
            guard.backups.place(inTrash, trackedIdAt, { listOfNotNull(trash.rootPath()?.removePrefix("/")) }) {
                liveTopLevelNames(BackupsNamespace.ROOT_ID)
            }
        return if (placed === page.items) page else from.copy(items = placed)
    }

    // The page without its backup items, which are named unreachable instead: the engine neither shows nor reaps them.
    private fun withoutBackups(page: DeltaPage): DeltaPage {
        if (page.items.none { it.backup }) return page
        val (backups, rest) = page.items.partition { it.backup }
        val ids = backups.map { it.id }
        // The top-level folders: the devices, which have no parent (a page may carry an item without its device).
        val tops = backups.filter { it.isFolder && it.parentId == null }.map { it.id }
        return page.copy(
            items = rest,
            unreachableIds = page.unreachableIds + ids,
            outsideRootIds = page.outsideRootIds + ids,
            outsideRootFolders = page.outsideRootFolders + tops,
        )
    }

    // The names of the alive top-level items in state.db, except the roots of [except]: a collision is decided against
    // what the page does not carry too.
    private fun liveTopLevelNames(vararg except: String): List<String> =
        db.listDirectChildren("").filter { it.remoteId !in except }.map { it.path.removePrefix("/") }

    /**
     * What state.db tracks for [remoteId], for a provider that would otherwise ask the remote for a folder this pass did
     * not change (ScanContext.trackedRow). The parent is the row at the folder above's path, not the `parent_uuid`
     * column: the gather does not write it, and a rename moves the path. Null parentId: the top of the drive. Null when
     * the engine cannot vouch: the folder above is not tracked, or the row is a root of the trash or backups namespace,
     * which has no counterpart at the provider (the provider must learn from a backup device's meta that it is the top
     * of a tree of its own).
     */
    internal fun trackedRow(remoteId: String): CloudItem? {
        if (PlacedNamespace.isAnyOwnKey(remoteId)) return null
        val entry = db.getEntryByRemoteId(remoteId) ?: return null
        // The gather's key space is NFC; a row may keep its item's own spelling in remote_path.
        val path = PathNormalizer.nfc(entry.remotePath ?: entry.path)
        val parentPath = path.substringBeforeLast('/')
        val parentId =
            if (parentPath.isEmpty()) {
                null
            } else {
                val parent = db.getEntryByRemotePath(parentPath)?.takeIf { it.isFolder } ?: return null
                parent.remoteId?.takeIf { !PlacedNamespace.isAnyOwnKey(it) } ?: return null
            }
        return CloudItem(
            id = remoteId,
            name = path.substringAfterLast('/'),
            path = path,
            size = entry.remoteSize,
            isFolder = entry.isFolder,
            modified = entry.remoteModified,
            created = null,
            hash = null,
            mimeType = null,
            parentId = parentId,
            trashed = guard.trash.contains(entry.path),
        )
    }

    /**
     * The scope roots the provider may find missing (ScanContext.creatableRoots): a folder in the local sync root with no
     * row at or below it that a remote item backs. Such a root is an empty remote folder the sync creates. A root that
     * state.db knows from the remote, or that neither side has, still fails the listing.
     */
    fun creatableScopeRoots(): Set<String> =
        guard.trackScope.filterTo(LinkedHashSet()) { root -> localFolderExists(root) && !db.hasRemoteRowAtOrBelow(root) }

    /** Reads the place of the trash and the backups roots from state.db again: a row has appeared, moved or been reaped. */
    fun refreshTrash() = guard.placedNamespaces.forEach { it.refresh(db) }

    /** See the constructor's `localTopAliases`. */
    fun canonicalToLocalTop(remoteChanges: Map<String, CloudItem>): Map<String, String> = localTopAliases(remoteChanges)

    /** Tell the view consumer which rows changed. */
    fun invalidateView(
        changedPaths: Set<String>,
        full: Boolean,
        moved: List<RemoteMerge.Move> = emptyList(),
    ) = listener.onViewInvalidated(changedPaths, full, moved)

    /** True when the last gather found two live remote items at [path]. */
    fun isCollided(path: String): Boolean = path in collidedPaths

    // Paths the engine uploaded, with the instant. [detectMissingAfterFullSync] and [provenGone] defer the
    // absence-implies-deletion verdict for them while the eventually-consistent delta feed lags (else a re-upload
    // churn). Pruned past RECENT_UPLOAD_REAP_GRACE, so a genuinely deleted path is reaped later.
    internal val recentlyUploaded = java.util.concurrent.ConcurrentHashMap<String, Instant>()

    fun markRecentlyUploaded(path: String) {
        recentlyUploaded[path] = Instant.now()
    }

    private fun pruneRecentlyUploaded() {
        val cutoff = Instant.now().minus(RECENT_UPLOAD_REAP_GRACE)
        recentlyUploaded.entries.removeIf { it.value.isBefore(cutoff) }
    }

    // Paths where the last gather found two live remote items under one path key. A path-addressed delete or move could
    // hit either twin, so apply refuses it unless the action carries a real remote id. Rebuilt by every gather.
    private val collidedPaths: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

    // The cloud ids a restore-suspected warning has already named (see [ownDeletesRemoved]). Each mount-side merge drops
    // those whose delete receipt is no longer fresh, so a re-delete warns again; a restart warns once more.
    private val restoreSuspectedWarned: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

    // Remote id -> the item's path as the provider spells it, for the spellings that are not NFC ([resolveItemPath] keys
    // them in NFC). Two such items can meet at one NFC key (an NFC/NFD pair, U+212B next to U+00C5); the rows of a
    // collision keep their item's own spelling as remote path, so a drive that addresses by path reaches that item and
    // never its twin. Replaced on every delivery.
    private val cloudSpellings = java.util.concurrent.ConcurrentHashMap<String, String>()

    // The remote ids [resolveItemPath] refused for their path (remotePathIssue). The provider still holds them: the
    // absence sweep keeps their rows alive. Replaced on every delivery.
    internal val refusedPathIds: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

    /**
     * [item]'s path as the provider spells it ([CloudItem.path] is the NFC key): the spelling of its last delivery, while
     * it still spells that path.
     */
    fun cloudPathOf(item: CloudItem): String =
        cloudSpellings[item.id]?.takeIf { it == item.path || PathNormalizer.nfc(it) == item.path } ?: item.path

    // Whether the provider spells [item]'s path in NFC, so the NFC key is its own name.
    private fun spelledInNfc(item: CloudItem): Boolean = !cloudSpellings.containsKey(item.id)

    // The collision key folds case when the provider or the local file system does (foldGatherKeys), so case-only twins
    // are reported instead of writing two rows that are one item at the provider or one file on disk. The function is
    // NameKey's, which virtual folders, view names and the mirror's planner compare by too.
    fun gatherKey(path: String): String = NameKey.of(path, foldGatherKeys)

    // One collision path's winner and the twins it displaced. A later item can still take the key, so the winner moves
    // with it. A tombstone that lost to a live item is kept apart: it is no twin, but it may delete a twin state.db holds
    // under its decorated name, which placeTwins puts back there.
    class CollisionRecord(
        var winner: CloudItem,
    ) {
        val losers = mutableListOf<CloudItem>()
        val tombstones = mutableListOf<CloudItem>()

        // Loser id -> the decorated key placeTwins gave it.
        val placedAs = mutableMapOf<String, String>()

        // Every loser was already kept under its decorated name: counted, not warned about again on every pass.
        var quiet = false
    }

    // A row state.db keeps under a decorated twin name: its key in the gather (DuplicateNames.keyOf) and its canonical
    // remote path, in NFC like every gather key (remote_path keeps the provider's spelling).
    private class TwinRow(
        val key: String,
        val canonical: String,
    )

    // The twin rows by remote id, read once per gather (loadTwins), and the same rows by key.
    @Volatile
    private var twins: Map<String, TwinRow> = emptyMap()

    @Volatile
    private var twinIdByKey: Map<String, String> = emptyMap()

    /** Reads the rows state.db keeps under a decorated twin name; every gather calls it before it admits. */
    fun loadTwins() {
        val byId = HashMap<String, TwinRow>()
        for ((path, remotePath, id) in db.rowsWithRemotePath()) {
            val key = DuplicateNames.keyOf(path, remotePath) ?: continue
            byId[id] = TwinRow(key, PathNormalizer.nfc(remotePath))
        }
        twins = byId
        twinIdByKey = byId.entries.associate { (id, row) -> row.key to id }
    }

    // The id of the row that holds [key] as its own name: a twin row by its decorated key, else the row whose effective
    // remote path it is, unless that is a twin's (its name is the decorated one).
    private fun trackedIdAt(key: String): String? {
        twinIdByKey[key]?.let { return it }
        val row = runCatching { db.getEntryByRemotePath(key) }.getOrNull() ?: return null
        return row.remoteId?.takeIf { row.remoteId !in twins }
    }

    /**
     * Admission of a remote delta item into the gather map: keys are injective and nothing the provider emits is dropped
     * unreported (plain `changes[path] = item` would let the emit order decide which same-named item survives). A taken
     * key goes to the winner of [collisionWinner], independent of emission order; the loser is recorded (reported by
     * [reportCollisions]).
     *
     * [key] is where the item goes: its path, or ([placeTwins]) its place below a twin folder's decorated name.
     * Returns the item now holding the key, so callers can tell whether [item] survived.
     */
    fun admit(
        changes: MutableMap<String, CloudItem>,
        keyToPath: MutableMap<String, String>,
        collisions: MutableMap<String, CollisionRecord>,
        item: CloudItem,
        key: String = item.path,
    ): CloudItem {
        val fold = gatherKey(key)
        val incumbentPath = keyToPath[fold]
        if (incumbentPath == null) {
            changes[key] = item
            keyToPath[fold] = key
            return item
        }
        val incumbent = changes.getValue(incumbentPath)
        if (incumbent.id == item.id) {
            // The same remote item re-reported on a later page (an edit mid-gather): the newer data wins, no collision.
            changes[incumbentPath] = item
            return item
        }
        val winner = collisionWinner(incumbent, incumbentPath, item, key)
        val loser = if (winner === incumbent) item else incumbent
        val winnerKey = if (winner === incumbent) incumbentPath else key
        if (winner !== incumbent) {
            changes.remove(incumbentPath)
            changes[winnerKey] = winner
            keyToPath[fold] = winnerKey
            collisions.remove(incumbentPath)?.let { moved ->
                moved.winner = winner
                collisions[winnerKey] = moved
            }
        }
        // A tombstone losing to the live replacement at its path is a create-after-delete, not a twin.
        val record = collisions.getOrPut(winnerKey) { CollisionRecord(winner) }
        if (loser.deleted) record.tombstones.add(loser) else record.losers.add(loser)
        return winner
    }

    // The winner, in order: a live item beats a tombstone; a folder beats a file (it owns the path space); an item
    // state.db keeps under a decorated twin name loses, so the twin keeps it; the id state.db tracks at the path
    // (stability across runs); the NFC spelling; the smallest id.
    //
    // The two items can sit at keys that differ only in case ([aKey], [bKey]) with the tracked row at either one, so the
    // state.db lookups look at both and the verdict never depends on which came first.
    private fun collisionWinner(
        a: CloudItem,
        aKey: String,
        b: CloudItem,
        bKey: String,
    ): CloudItem {
        val keys = listOf(aKey, bKey).distinct()
        val aDecorated = keys.any { isKeptDecorated(a, it) }
        val bDecorated = keys.any { isKeptDecorated(b, it) }
        val tracked = keys.mapNotNullTo(HashSet()) { trackedIdAt(it) }
        return when {
            a.deleted != b.deleted -> if (b.deleted) a else b
            a.isFolder != b.isFolder -> if (a.isFolder) a else b
            aDecorated != bDecorated -> if (aDecorated) b else a
            (a.id in tracked) != (b.id in tracked) -> if (a.id in tracked) a else b
            // Of two names that differ only in normalisation, the one the provider spells in NFC holds the key.
            spelledInNfc(a) != spelledInNfc(b) -> if (spelledInNfc(a)) a else b
            a.id <= b.id -> a
            else -> b
        }
    }

    // state.db keeps [item] as the twin of whatever holds [key], under the decorated name.
    private fun isKeptDecorated(
        item: CloudItem,
        key: String,
    ): Boolean {
        val row = twins[item.id] ?: return false
        return row.key == DuplicateNames.decorate(key, item.id) || row.key == DuplicateNames.decorate(key, item.id, DuplicateNames.longTag(item.id))
    }

    /**
     * Gives every twin [admit] found a local key of its own once the last page is in: the winner keeps the path, every
     * live loser goes to its decorated name ([DuplicateNames]), and what lies below a twin folder follows it by parent
     * id. Two more twins are found here: an item state.db already keeps under its decorated name stays there while its
     * canonical path is the same (no auto-heal: deleting the winner leaves the twin where it is, a remote rename moves
     * it), and on a drive that keeps duplicates ([CloudProvider.allowsDuplicateNames]) an incremental delta carrying
     * only a new item at the path of another live tracked item makes the new item the twin instead of re-keying the row.
     *
     * Rebuilds [changes] and [collisions] level by level, so a folder's key is final before its children are placed. The
     * keys depend on the items, their ids and state.db only.
     */
    fun placeTwins(
        changes: MutableMap<String, CloudItem>,
        collisions: MutableMap<String, CollisionRecord>,
        fullListing: Boolean,
    ) {
        val anyTwin = collisions.values.any { it.losers.isNotEmpty() || it.tombstones.isNotEmpty() }
        if (!anyTwin && twins.isEmpty() && fullListing) return
        val items = ArrayList<CloudItem>(changes.size)
        items.addAll(changes.values)
        for (record in collisions.values) {
            items.addAll(record.losers)
            items.addAll(record.tombstones)
        }
        val gatheredIds = items.mapTo(HashSet()) { it.id }
        changes.clear()
        collisions.clear()
        val placement = TwinPlacement(changes, collisions, gatheredIds, fullListing)
        for (level in items.groupBy { depthOf(it.path) }.toSortedMap().values) placement.place(level)
    }

    // One placeTwins pass: what is placed so far, by key and by id (the parents of the next level).
    private inner class TwinPlacement(
        private val changes: MutableMap<String, CloudItem>,
        private val collisions: MutableMap<String, CollisionRecord>,
        private val gatheredIds: Set<String>,
        private val fullListing: Boolean,
    ) {
        private val keyToPath = HashMap<String, String>()

        // remote id -> (key, canonical path)
        private val placed = HashMap<String, Pair<String, String>>()

        // Only an incremental delta of a drive that keeps duplicates can bring a twin without the item it shares the name
        // with; elsewhere a new id at a tracked path is a replacement.
        private val looksForNewTwins = !fullListing && provider.allowsDuplicateNames

        fun place(level: List<CloudItem>) {
            val levelKeys = LinkedHashSet<String>()
            for (item in level.sortedWith(compareBy<CloudItem>({ it.path }, { it.id }))) {
                val key = baseKey(item, placed)
                admit(changes, keyToPath, collisions, item, key)
                levelKeys.add(gatherKey(key))
            }
            for (fold in levelKeys) settle(fold)
        }

        // The item that holds [fold] after the level: a collision's losers go to their decorated names, items state.db keeps
        // there go back; then the name is the tracked item's, whose tombstone (it lost to them in [admit]) takes the key again.
        private fun settle(fold: String) {
            val key = keyToPath[fold] ?: return
            val holder = changes[key] ?: return
            placed[holder.id] = key to holder.path
            val record = collisions[key]
            val losers = record?.losers.orEmpty().sortedBy { it.id }
            val allKept = !holder.deleted && isKeptDecorated(holder, key) && losers.all { isKeptDecorated(it, key) }
            if (record != null && losers.isNotEmpty() && !allKept) {
                record.quiet = losers.all { isKeptDecorated(it, key) }
                for (loser in losers) record.placedAs[loser.id] = putDecorated(loser, freeTwinKey(key, loser.id, keyToPath))
                return
            }
            if (holder.deleted) return
            val tracked = if (!allKept && looksForNewTwins && key == holder.path) newTwinOf(holder, gatheredIds) else null
            if (!allKept && tracked == null) return
            changes.remove(key)
            keyToPath.remove(fold)
            val winner = tracked ?: trackedIdAt(key)?.let(::trackedRow) ?: holder
            collisions[key] =
                CollisionRecord(winner).also {
                    for (twin in losers + holder) {
                        it.losers.add(twin)
                        it.placedAs[twin.id] = putDecorated(twin, twins[twin.id]?.key?.takeIf { allKept } ?: freeTwinKey(key, twin.id, keyToPath))
                    }
                    it.quiet = allKept
                }
            val gone = record?.tombstones?.firstOrNull { trackedIdAt(baseKey(it, placed)) == it.id } ?: return
            changes[baseKey(gone, placed)] = gone
            keyToPath[fold] = baseKey(gone, placed)
        }

        private fun putDecorated(
            item: CloudItem,
            decorated: String,
        ): String {
            changes[decorated] = item
            keyToPath[gatherKey(decorated)] = decorated
            placed[item.id] = decorated to item.path
            return decorated
        }
    }

    // The key [item] goes to before the collision rule: a tombstone of a twin goes where state.db keeps the twin; an item
    // below a folder with a decorated key goes below that key; everything else to its own path.
    private fun baseKey(
        item: CloudItem,
        placed: Map<String, Pair<String, String>>,
    ): String {
        if (item.deleted) return twins[item.id]?.key ?: item.path
        val parentId = item.parentId ?: return item.path
        val slash = item.path.lastIndexOf('/')
        if (slash <= 0) return item.path
        val parentCanonical = item.path.substring(0, slash)
        val parentKey =
            placed[parentId]?.takeIf { it.second == parentCanonical }?.first
                ?: twins[parentId]?.takeIf { it.canonical == parentCanonical }?.key
                ?: return item.path
        return if (parentKey == parentCanonical) item.path else parentKey + item.path.substring(slash)
    }

    // The decorated key of the twin [id] at [key]; the longer tag when another twin of the name has the short one.
    private fun freeTwinKey(
        key: String,
        id: String,
        keyToPath: Map<String, String>,
    ): String {
        val short = DuplicateNames.decorate(key, id)
        return if (gatherKey(short) in keyToPath) DuplicateNames.decorate(key, id, DuplicateNames.longTag(id)) else short
    }

    // An incremental delta brought [item] at the path state.db tracks for another live item the delta does not mention:
    // that item, which keeps the path, or null. A folder that would take the path from a tracked file is left to the
    // winner rule.
    private fun newTwinOf(
        item: CloudItem,
        gatheredIds: Set<String>,
    ): CloudItem? {
        val row = runCatching { db.getEntryByRemotePath(item.path) }.getOrNull() ?: return null
        val id = row.remoteId ?: return null
        if (id == item.id) return null
        if (id in gatheredIds || id in twins) return null
        if (item.isFolder && !row.isFolder) return null
        return trackedRow(id)
            ?: CloudItem(
                id = id,
                name = item.path.substringAfterLast('/'),
                path = item.path,
                size = row.remoteSize,
                isFolder = row.isFolder,
                modified = row.remoteModified,
                created = null,
                hash = row.remoteHash,
                mimeType = null,
                version = row.remoteVersion,
            )
    }

    private fun depthOf(path: String): Int = path.count { it == '/' }

    /**
     * Report what the gather suppressed: per collision a WARN with both ids, sizes and mtimes, a warning and a
     * skipped-ops.jsonl entry, then the `sync_state` counters `status` renders. Returns the loser ids so the absence
     * sweep keeps treating them as seen: a suppressed twin must never be reaped by a path-addressed delete. Does NOT
     * mark the gather incomplete, which would suspend reaping and new uploads for as long as one twin exists.
     */
    fun reportCollisions(
        collisions: Map<String, CollisionRecord>,
        dryRun: Boolean,
    ): Set<String> {
        @Suppress("NAME_SHADOWING")
        val collisions = collisions.filterValues { it.losers.isNotEmpty() }
        collidedPaths.clear()
        collidedPaths.addAll(collisions.keys)
        if (collisions.isEmpty()) {
            db.setSyncState(REMOTE_COLLISIONS_KEY, "0")
            // An empty value reads the same as absent ("0 collisions", no paths) through getSyncState.
            db.setSyncState(REMOTE_COLLISION_PATHS_KEY, "")
            return emptySet()
        }
        val losers = mutableSetOf<String>()
        for ((path, record) in collisions) {
            val w = record.winner
            for (l in record.losers) {
                losers.add(l.id)
                if (record.quiet) continue
                val placed = record.placedAs[l.id]
                // The log line names the paths by their hash; the console surface keeps the clear text.
                fun collisionMessage(shownPath: String, shownPlaced: String?): String =
                    "Remote path collision at $shownPath: keeping id=${w.id} (size=${w.size}, mtime=${w.modified}) at the path; " +
                        if (placed != null) {
                            "id=${l.id} (size=${l.size}, mtime=${l.modified}) is kept locally as $shownPlaced. " +
                                "Rename or remove the duplicate in the cloud to resolve it."
                        } else {
                            "suppressing id=${l.id} (size=${l.size}, mtime=${l.modified}). The twin stays cloud-only — " +
                                "resolve or remove the duplicate in the cloud to sync it."
                        }
                val msg = collisionMessage(path, placed)
                log.warn(collisionMessage(LogPath.of(path), placed?.let { LogPath.of(it) }))
                log.debug(msg)
                listener.onWarning(msg)
                listener.onSkippedOp("remote-collision", path, "duplicate remote item; winner=${w.id} loser=${l.id}", dryRun)
            }
        }
        db.setSyncState(REMOTE_COLLISIONS_KEY, collisions.size.toString())
        db.setSyncState(REMOTE_COLLISION_PATHS_KEY, collisions.keys.take(COLLISION_PATHS_STATUS_LIMIT).joinToString("\t"))
        return losers
    }

    // [readOnly]: a dry-run preview, told to the provider through ScanContext.readOnly so it persists nothing.
    // [progress]: the tracker an enumeration reports to, fed by the page callbacks and the provider.
    // [changes]: the map it admits into and returns (the mount's is on disk, SpilledChanges).
    suspend fun gather(
        readOnly: Boolean = false,
        progress: EnumerationTracker? = null,
        changes: MutableMap<String, CloudItem> = mutableMapOf(),
    ): Map<String, CloudItem> = withContext(Priority.Background) {
        // After an incomplete gather its cursor cannot prove that absent paths are absent: retry from the provider's
        // full listing instead of trusting an incremental delta.
        val retryIncompleteEnumeration =
            db.getSyncState(INCOMPLETE_ENUMERATION_KEY)?.equals("true", ignoreCase = true) == true
        // The checkpoint of an incomplete incremental delta has another offset meaning than a full listing's: drop it.
        if (retryIncompleteEnumeration && cursorState.lastGatherFull.strict == false) {
            db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_ID)?.let(db::completeScan)
        }
        // When the remote walk began: the absence sweep defers the verdict for any row written after it, which the pages
        // that follow cannot have seen.
        val gatherStartedAt = Instant.now().also(localMoves::listingBegan)
        val storedCursor = if (retryIncompleteEnumeration) null else cursorState.deltaCursor
        val cursor = storedCursor?.ifEmpty { null }
        var isFullSync = cursor == null || provider.deltaIsFullListing
        // Every item goes through admit(), so same-named remote items cannot silently drop a twin.
        val keyToPath = HashMap<String, String>()
        // The twin rows of state.db, for the winner rule and placeTwins.
        loadTwins()
        val collisions = HashMap<String, CollisionRecord>()
        // Of an id delivered more than once, the gather keeps the last occurrence (GatherIdIndex).
        val ids = idIndex(changes, keyToPath, collisions)
        fun admitChange(item: CloudItem) {
            val resolved = resolveItemPath(item)
            if (resolved != null) ids.admitLatest(resolved) else ids.unplacedTombstone(item)
        }
        // After every page the gather holds: the reporter's heartbeat and the enumeration's item count.
        fun reportGathered() {
            listener.onScanProgress(changes.size)
            progress?.onItems(changes.size)
        }
        val providerProgress: ((org.krost.unidrive.ScanProgress) -> Unit)? = progress?.let { it::onProgress }

        // Fast bootstrap (first sync only): adopt the remote's current cursor without enumerating, if the provider
        // declares FastBootstrap. The absence sweep is then skipped: without an enumeration there is nothing
        // authoritative to diff against, so absence must NOT read as deletion.
        if (options.fastBootstrap && cursor == null && !retryIncompleteEnumeration) {
            if (Capability.FastBootstrap in provider.capabilities()) {
                // A dry run's bootstrap carries readOnly, so it stamps nothing in the provider's own storage.
                when (
                    val result =
                        provider.deltaFromLatest(
                            org.krost.unidrive.ScanContext(
                                resumeMarker = null,
                                resumedItems = emptyList(),
                                persistPage = { _, _ -> },
                                readOnly = readOnly,
                            ),
                        )
                ) {
                    is CapabilityResult.Success -> {
                        val page = result.value
                        for (item in page.items) admitChange(item)
                        placeTwins(changes, collisions, fullListing = false)
                        reportCollisions(collisions, readOnly)
                        // Promote the cursor directly: a bootstrap run has no actions, so syncOnce returns before the
                        // usual pending-to-delta promotion and the next run would bootstrap again, forever.
                        cursorState.adoptBootstrapCursor(page.cursor)
                        // Invalidate any scan checkpoint: its offsets index into the previous cursor's result set, and
                        // resuming them would silently skip items. No live `sync_entries` rows are touched.
                        db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_ID)?.let { staleScanId ->
                            LogPath.info(log, 
                                "UD-223 fast-bootstrap: invalidating stale scan checkpoint scan={} marker={}",
                                staleScanId,
                                LogPath.atDebug(db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_MARKER)),
                            )
                            db.completeScan(staleScanId)
                        }
                        val stamp = Instant.now().toString()
                        val msg =
                            "UD-223 fast-bootstrap: adopted remote cursor as of $stamp. " +
                                "Items that already exist on the remote will stay invisible until they next mutate. " +
                                "Upload-direction sync is unaffected."
                        // The log line only: onWarning would print it twice on a CLI run.
                        log.warn(msg)
                        // Arm adopt-on-name-match for this run's apply pass.
                        fastBootstrapActive = true
                        return@withContext changes
                    }
                    is CapabilityResult.Unsupported -> {
                        log.warn(
                            "UD-223 fast-bootstrap requested but provider '{}' does not support it ({}). " +
                                "Falling back to full first-sync enumeration.",
                            options.providerId,
                            result.reason,
                        )
                    }
                }
            } else {
                log.warn(
                    "UD-223 fast-bootstrap requested but provider '{}' does not declare the capability. " +
                        "Falling back to full first-sync enumeration.",
                    options.providerId,
                )
            }
        }

        // Fans the provider's per-page progress out, so the heartbeat fires inside the gather loop. All-at-once providers
        // never call it.
        val onPageProgress: (Int) -> Unit = { itemsSoFar ->
            listener.onScanProgress(itemsSoFar)
            progress?.onItems(itemsSoFar)
        }

        // A provider signals a partial gather with DeltaPage.complete=false. The absence sweep is then skipped, or a
        // transient subtree error would synthesize deletes for every file under that subtree.
        var allComplete = true

        // The ids listed but not placed because a folder above them is permanently gone (DeltaPage.unreachableIds). The
        // pass is complete without them; the sweep must not read their silence as a deletion.
        val unreachable = GatheredUnreachable()

        // The entries the provider could not read (DeltaPage.skippedPaths), persisted so the status can name the folder.
        val skippedPaths = LinkedHashSet<String>()

        // A non-null activeScan resumes an interrupted scan. The staging slice is cleared after a successful gather; a
        // throw mid-scan leaves slice and checkpoint for the next launch.
        val activeScan = db.getActiveScan(staleThreshold = java.time.Duration.ofHours(SCAN_CHECKPOINT_STALE_HOURS)).also { scan -> unreachable.startedAt = listingStartedAt(gatherStartedAt, scan).also(localMoves::listingBegan) }
        val scanId =
            activeScan?.scanId
                ?: db.beginScan(initialMarker = null)
        val resumedItems: Iterable<CloudItem> =
            if (activeScan != null) db.stagedRowsSnapshot(scanId) else emptyList()
        if (activeScan != null) {
            LogPath.info(log, "Resuming Internxt-style scan id={} marker={}", scanId, LogPath.atDebug(activeScan.marker))
        }
        val scanContext =
            org.krost.unidrive.ScanContext(
                resumeMarker = activeScan?.marker,
                resumedItems = resumedItems,
                persistPage = { items, marker -> db.persistScanPage(scanId, items, marker) },
                scopeRoots = guard.trackScope,
                creatableRoots = creatableScopeRoots(),
                readOnly = readOnly,
                onProgress = providerProgress,
                trackedRow = ::trackedRow,
                stagedPage = { after, limit -> db.loadStagedPage(scanId, after, limit) },
                backups = guard.backups.enabled,
            )

        // The completeness flag is persisted with the pending cursor, so the doctor and warnings can say the last scan
        // was incomplete. The cursor is promoted either way: pinning it forced a full re-scan at every launch of a busy
        // account whose subtrees sometimes fail. Keeping the cursor from regressing is each provider's delta(): only it
        // knows whether its cursor is comparable.
        fun persistPendingCursor(cursor: String) {
            cursorState.setPendingCursor(cursor)
            cursorState.setPendingComplete(allComplete)
            // The entries the listing could not read, capped; a pass that ends complete leaves the key empty.
            cursorState.setSkippedPaths(
                if (allComplete) "" else skippedPaths.take(SKIPPED_PATHS_KEPT).joinToString("\n"),
            )
        }

        // A persisted delta cursor can expire (OneDrive Graph 410 Gone): DeltaCursorExpiredException is caught, not the
        // generic ProviderException. The cursor is cleared, partial results are discarded and a full enumeration runs
        // from cursor=null, so genuine deletes of the stale window are reaped and unchanged paths spared. A
        // ProviderException from that pass propagates (an enumeration failure, deletes suppressed), never recovering
        // recursively. Main and recovery pass share [pageAll].
        suspend fun pageAll(start: String?, context: org.krost.unidrive.ScanContext, label: String) {
            suspend fun nextPage(c: String?): DeltaPage {
                val page = provider.delta(c, onPageProgress, context)
                // The one "Delta: N items, hasMore=X" line for all providers.
                log.debug("Delta{}: {} items, hasMore={}", label, page.items.size, page.hasMore)
                if (!page.complete) {
                    allComplete = false
                }
                val placed = placeTrashed(page)
                unreachable.add(placed)
                skippedPaths.addAll(page.skippedPaths)
                return placed
            }
            var page = nextPage(start)
            for (item in page.items) admitChange(item)
            persistPendingCursor(page.cursor)
            // A heartbeat per remote page; the reporter throttles the display.
            reportGathered()

            while (page.hasMore) {
                page = nextPage(page.cursor)
                for (item in page.items) admitChange(item)
                persistPendingCursor(page.cursor)
                reportGathered()
            }
        }

        try {
            pageAll(cursor, scanContext, label = "")
        } catch (e: DeltaCursorExpiredException) {
            // Re-enumerate the full inventory from a null cursor, so genuine deletes of the stale window are reaped and
            // unchanged paths are not.
            LogPath.warn(
                log,
                "#110: delta cursor expired ({}: {}); clearing it and re-enumerating the full inventory.",
                e.nameAndStatus(),
                LogPath.atDebug(e.message),
            )
            cursorState.setDeltaCursor("")
            // Abandon the stale scan context and start a fresh one.
            db.completeScan(scanId)
            val recoveryScanId = db.beginScan(initialMarker = null)
            val recoveryScanContext =
                org.krost.unidrive.ScanContext(
                    resumeMarker = null,
                    resumedItems = emptyList(),
                    persistPage = { items, marker -> db.persistScanPage(recoveryScanId, items, marker) },
                    scopeRoots = guard.trackScope,
                    creatableRoots = creatableScopeRoots(),
                    readOnly = readOnly,
                    onProgress = providerProgress,
                    trackedRow = ::trackedRow,
                    stagedPage = { after, limit -> db.loadStagedPage(recoveryScanId, after, limit) },
                    backups = guard.backups.enabled,
                )
            // Reset all mutable accumulation state for the recovery pass.
            changes.clear()
            keyToPath.clear()
            collisions.clear()
            ids.clear()
            unreachable.clear()
            skippedPaths.clear()
            allComplete = true
            isFullSync = true
            // The same paging loop as the main pass. A ProviderException propagates to the caller.
            pageAll(null, recoveryScanContext, label = " (recovery)")
            if (allComplete) {
                db.completeScan(recoveryScanId)
            }
        }

        // The gather consumed the staged inventory (the sync_entries write follows in updateRemoteEntries), so the slice
        // is cleared. An incomplete gather keeps marker and staged rows, so the next launch resumes at that offset and a
        // throttled account makes progress across restarts; getActiveScan's staleness threshold keeps a marker from
        // drifting past the provider's change-detection window.
        if (allComplete) {
            db.completeScan(scanId)
        }

        // Suppressed twins are reported BEFORE the absence sweep, which excludes their ids.
        placeTwins(changes, collisions, isFullSync)
        val collisionLoserIds = reportCollisions(collisions, readOnly).also { unreachable.twins = it }

        if (isFullSync && allComplete) {
            detectMissingAfterFullSync(changes, collisionLoserIds, listingStartedAt(gatherStartedAt, activeScan), unreachable.held)
        } else if (isFullSync) {
            val msg =
                "UD-360: at least one delta page returned complete=false; " +
                    "skipping detectMissingAfterFullSync to avoid spurious del-local actions. " +
                    "The missing inventory will be picked up on the next sync run."
            log.warn(msg)
            listener.onWarning(msg)
        }
        recordUnreachable(unreachable, isFullSync)
        // The gather's ACTUAL verdict (a 410 recovery can upgrade an incremental pass to full), for the remote-shrink
        // guard.
        cursorState.setLastGatherFull(isFullSync)
        if (!allComplete) {
            db.setSyncState(INCOMPLETE_ENUMERATION_KEY, "true")
        }
        changes
    }

    // Reconcile what state.db tracks with the standing scope (ScopeTransition): narrowing untracks rows, widening clears
    // the delta cursor. A dry-run runs this on its disposable copy, so the preview shows what the real run will do.
    fun applyScopeTransition() {
        val change = ScopeTransition.apply(db, guard.trackScope) ?: return
        // Silent when nothing was untracked: a new profile's first run narrows an empty db, and "stopped tracking 0
        // row(s)" reads as lost state.
        if (change.untracked > 0) {
            LogPath.info(log, "Sync scope narrowed to {}: stopped tracking {} row(s); local files left in place", LogPath.hashedList(guard.trackScope), change.untracked)
        }
        if (change.widened) {
            val msg = "Sync scope widened to ${guard.trackScope.ifEmpty { listOf("whole drive") }}: re-enumerating the drive."
            LogPath.warn(log, "Sync scope widened to {}: re-enumerating the drive.", if (guard.trackScope.isEmpty()) "[whole drive]" else LogPath.hashedList(guard.trackScope))
            listener.onWarning(msg)
        }
        // Untracked rows the mount may still cache (no reap event fires for them) and a re-enumeration are not
        // expressible as per-path changes: invalidate the whole view.
        listener.onViewInvalidated(emptySet(), true)
    }

    fun promotePendingCursor() = cursorState.promote()

    /**
     * The one decision about the recovery latch ([INCOMPLETE_ENUMERATION_KEY]), for every caller that has just gathered
     * (the mirror's sync pass and the mount's enumeration; a mount daemon never runs the sync pass). While it is set,
     * each gather lists the whole drive from zero, because the cursor of an incomplete pass cannot prove an absent path
     * absent. Only a trusted inventory ends it:
     * - the gather was a full listing (`last_gather_full`, or [fullListingFallback] when it recorded none);
     * - it was not [scoped] to a part of the drive;
     * - it ended complete (`pending_cursor_complete`);
     * - the remote-shrink guard did not fire ([shrinkWarning], see [remoteShrinkWarningOrNull]);
     * - [reapsDeferred] is false: a pass whose deletions were held back (the bulk-disappearance corroboration) is no
     *   trusted inventory yet, and the corroboration needs the NEXT pass to be a full listing too.
     * Returns whether the inventory was trusted; the latch is written "false" then.
     */
    fun settleRecoveryLatch(
        scoped: Boolean,
        shrinkWarning: String?,
        reapsDeferred: Boolean = false,
        fullListingFallback: Boolean = false,
    ): Boolean {
        val fullListing = cursorState.lastGatherFull.strict ?: fullListingFallback
        val trusted =
            fullListing && !scoped && !reapsDeferred && shrinkWarning == null &&
                cursorState.pendingComplete.strict == true
        if (trusted) {
            val current = db.getSyncState(INCOMPLETE_ENUMERATION_KEY)
            if (current != "false") {
                db.setSyncState(INCOMPLETE_ENUMERATION_KEY, "false")
                if (current?.equals("true", ignoreCase = true) == true) {
                    log.info("A complete full listing ended the recovery: later gathers continue from the delta cursor")
                }
            }
        }
        return trusted
    }

    /**
     * Bounds the recovery ([INCOMPLETE_ENUMERATION_KEY]) when it cannot succeed: a full listing that ends incomplete
     * with the same items missing would list the drive from zero for ever. When two consecutive full listings end
     * incomplete with the same, non-empty set of tracked rows not returned, the set is accepted and the latch written
     * "false". Those rows stay (an incomplete pass reaps nothing), and their count stays in `daemon.status` as
     * `dropped_items` until a complete full listing; a reset lists the drive again.
     *
     * Call it after the cursor was promoted and [settleRecoveryLatch] ran, with the live items of the gather. A row
     * written at or after [gatherStartedAt] is not judged: the listing predates it. A complete full listing forgets the
     * figures; an incremental pass leaves them alone. Returns whether this call accepted the dropped set.
     */
    fun boundIncompleteRecovery(
        remoteChanges: Map<String, CloudItem>,
        gatherStartedAt: Instant,
    ): Boolean {
        if (cursorState.lastGatherFull.strict != true) return false
        if (cursorState.pendingComplete.strict == true) {
            forgetDropped()
            return false
        }
        val seen = remoteChanges.values.asSequence().filterNot { it.deleted }.mapTo(HashSet()) { it.id }
        val dropped = ArrayList<String>()
        db.scanAliveRows { alive ->
            val id = alive.remoteId ?: return@scanAliveRows
            if (id in seen) return@scanAliveRows
            val row = alive.entry()
            if (!guard.isTracked(row.remotePath ?: row.path)) return@scanAliveRows
            if (!row.lastSynced.isBefore(gatherStartedAt)) return@scanAliveRows
            dropped.add(id)
        }
        if (db.getSyncState(DROPPED_ITEMS_KEY) != dropped.size.toString()) db.setSyncState(DROPPED_ITEMS_KEY, dropped.size.toString())
        if (dropped.isEmpty()) {
            // Nothing tracked is missing: there is nothing to compare, and nothing a repeat would show.
            clearDroppedFingerprint()
            return false
        }
        val fingerprint = droppedFingerprint(dropped)
        if (db.getSyncState(DROPPED_FINGERPRINT_KEY) != fingerprint) {
            db.setSyncState(DROPPED_FINGERPRINT_KEY, fingerprint)
            log.warn("The full listing is incomplete: {} tracked item(s) were not returned; a second listing with the same result ends the recovery", dropped.size)
            return false
        }
        clearDroppedFingerprint()
        db.setSyncState(INCOMPLETE_ENUMERATION_KEY, "false")
        // The staged slice of the incomplete scan would be resumed by the next gather: its listing ends here.
        db.getSyncState(StateDatabase.SCAN_IN_PROGRESS_ID)?.let(db::completeScan)
        log.warn(
            "Two consecutive full listings ended incomplete with the same {} tracked item(s) missing: accepting that set. " +
                "Later gathers continue from the delta cursor, the rows of those items stay as they are (a reset lists the drive again)",
            dropped.size,
        )
        return true
    }

    // An empty value is "none": the state table has no delete.
    private fun clearDroppedFingerprint() {
        if (!db.getSyncState(DROPPED_FINGERPRINT_KEY).isNullOrEmpty()) db.setSyncState(DROPPED_FINGERPRINT_KEY, "")
    }

    private fun forgetDropped() {
        clearDroppedFingerprint()
        if (db.getSyncState(DROPPED_ITEMS_KEY).let { it != null && it != "0" }) db.setSyncState(DROPPED_ITEMS_KEY, "0")
    }

    // Order-independent: the same set of remote ids gives the same text, whatever order the rows came in.
    private fun droppedFingerprint(ids: List<String>): String {
        val digest = java.security.MessageDigest.getInstance("SHA-256")
        for (id in ids.sorted()) {
            digest.update(id.toByteArray(Charsets.UTF_8))
            digest.update(0)
        }
        return ids.size.toString() + ":" + HexFormat.of().formatHex(digest.digest())
    }

    /**
     * Records for `daemon.status` how many items the last FULL listing could not place because a folder above them is
     * permanently gone ([DeltaPage.unreachableIds]), and how many hang below a folder outside the drive root
     * ([OutsideRoot]). An incremental pass leaves the figures alone.
     */
    fun recordUnreachable(
        unreachable: GatheredUnreachable,
        fullListing: Boolean,
    ) = outsideRoot.record(unreachable, fullListing)

    // Adds the folders above [path] to [into], so the sweep neither orphans the held (unreachable) rows nor takes a local
    // folder with their files from under them, even if the provider reports that folder as gone. Once nothing is listed
    // below it, it is swept as usual.
    private fun addFoldersAbove(
        path: String,
        into: MutableSet<String>,
    ) {
        var parent = path.substringBeforeLast('/', "")
        while (parent.isNotEmpty() && into.add(parent)) parent = parent.substringBeforeLast('/', "")
    }

    fun resolveItemPath(item: CloudItem): CloudItem? {
        // A provider path (an S3 key, a name the server sends) that resolves to another file than its text says
        // (`/a/../victim.txt`) or holds a control character never reaches the state, the scope or the ignore rules. A
        // live item with one is refused; a tombstone with one reaps only the row of its own id.
        val refusal = remotePathIssue(item.path)
        if (refusal != null && !item.deleted) {
            refusedPathIds.add(item.id)
            log.warn("Refusing remote item id={} path='{}': {}; it is skipped until the provider names it otherwise", item.id, LogPath.of(item.path), refusal)
            log.debug("Refusing remote item id={} path='{}': {}; it is skipped until the provider names it otherwise", item.id, item.path, refusal)
            return null
        }
        if (item.deleted) refusedPathIds.remove(item.id)
        // NFC, so it matches the NFC local key in the reconciler (copied only when the form changes).
        if (item.path != "/" && item.path.isNotEmpty() && refusal == null) {
            if (refusedPathIds.isNotEmpty()) refusedPathIds.remove(item.id)
            val n = PathNormalizer.nfc(item.path)
            if (n == item.path) {
                if (cloudSpellings.isNotEmpty()) cloudSpellings.remove(item.id)
                return item
            }
            // The provider's own spelling, for the rows of a collision (see cloudSpellings).
            cloudSpellings[item.id] = item.path
            return item.copy(path = n)
        }
        // Access-revoked tombstone (Graph `@microsoft.graph.removed`, state="removed", no parentReference, so the path
        // is "/"). The item still exists on the remote and the local file MUST be kept: retire the row (TRASHED, out of
        // the alive view) and keep the item away from the reconciler.
        if (!item.deleted && item.accessRevoked) {
            val retired = db.setStatusTrashed(item.id)
            if (retired) {
                log.info(
                    "#183: access-revoked tombstone id={}: DB row retired (TRASHED), local file preserved",
                    item.id,
                )
            } else {
                log.debug(
                    "#183: access-revoked tombstone id={}: no alive row found (already retired or never tracked)",
                    item.id,
                )
            }
            return null
        }
        if (!item.deleted) return null // non-deleted root item without a known path, skip
        val entry = db.getEntryByRemoteId(item.id) ?: return null
        log.debug("Resolved deleted item id={} to path={}", item.id, entry.path)
        return item.copy(path = entry.path, name = entry.path.substringAfterLast("/"))
    }

    private fun remotePathIssue(path: String): String? =
        aliasingSegmentIssue(path) ?: if (path.any { it < ' ' }) "path contains a control character" else null

    // A resumed scan carries the staged pages of an earlier gather, so its listing began when that scan did: a row written
    // since can be missing from those pages, and the sweep must defer it like a mid-gather write.
    fun listingStartedAt(
        gatherStartedAt: Instant,
        activeScan: org.krost.unidrive.sync.ActiveScan?,
    ): Instant = activeScan?.startedAt?.takeIf { it.isBefore(gatherStartedAt) } ?: gatherStartedAt

    fun detectMissingAfterFullSync(
        remoteChanges: MutableMap<String, CloudItem>,
        admittedLoserIds: Set<String> = emptySet(),
        gatherStartedAt: Instant,
        unreachableIds: Set<String> = emptySet(),
    ) {
        val seenRemoteIds = localMoves.withRekeyed(remoteChanges.values.mapTo(mutableSetOf()) { it.id })
        // A twin suppressed by the collision rule keeps its row but holds no key in remoteChanges; without this the sweep
        // would synthesize a path-addressed DeleteRemote that hits the wrong twin. Suppressed ≠ deleted.
        seenRemoteIds.addAll(admittedLoserIds)
        // Unreachable ≠ deleted: the server still holds an item below a permanently gone folder. Its row is not reaped or
        // turned into a local delete, and a hydrated file or edit below it is not touched.
        seenRemoteIds.addAll(unreachableIds)
        // The same for an item refused for its path: refused ≠ deleted.
        seenRemoteIds.addAll(refusedPathIds)
        pruneRecentlyUploaded()
        // One boundary for the whole sweep: a stamp past this instant is a write after the sweep began, which the walk
        // cannot have seen; the next full gather judges it.
        val sweptAt = Instant.now()

        // The table is read in steps and only unseen rows become objects; rows of unreachable items are read for their
        // paths alone.
        val unseen = ArrayList<SyncEntry>()
        val heldAbove = HashSet<String>()
        db.scanAliveRows { row ->
            val id = row.remoteId ?: return@scanAliveRows
            if (id in unreachableIds) addFoldersAbove(row.path, heldAbove)
            if (id !in seenRemoteIds && id !in unreachableIds) unseen += row.entry()
        }
        for (entry in unseen) {
            if (entry.remoteId == null) continue
            if (entry.remoteId in seenRemoteIds) continue
            if (entry.path in heldAbove) {
                log.debug("Full sync: DB entry {} (remoteId={}) not in delta but unreachable rows hang below it; keeping it", entry.path, entry.remoteId)
                continue
            }
            // The delta and the recently-uploaded marks use the REMOTE namespace: the row's effective remote path.
            val effectiveRemote = PathNormalizer.nfc(entry.remotePath ?: entry.path)
            if (!guard.isTracked(effectiveRemote)) continue
            // A twin's row shares its remote path with the item that holds the name; its key is the decorated one.
            val sweepKey = DuplicateNames.keyOf(entry.path, entry.remotePath) ?: effectiveRemote
            if (sweepKey in remoteChanges) continue

            // A write-back that landed while this gather walked (a mount upload during a long enumeration) is recorded on
            // the row. The listing pages predate it, so their silence proves nothing: defer to the next full gather (a
            // tie of a coarse clock defers too). Unlike the wall-clock grace below, this survives restarts and does not
            // expire under a long gather. A stamp in the future is clock noise, not a mid-gather write; that row is left
            // to the watermark guard, which compares the stamp with the cache file.
            val lastSynced = entry.lastSynced
            if (!lastSynced.isAfter(sweptAt) && !lastSynced.isBefore(gatherStartedAt)) {
                log.debug(
                    "Full sync: DB entry {} (remoteId={}) not in delta but its row was written after the gather started; deferring the deletion verdict",
                    entry.path,
                    entry.remoteId,
                )
                continue
            }

            val uploadedAt = recentlyUploaded[effectiveRemote]
            if (uploadedAt != null) {
                log.debug(
                    "Full sync: DB entry {} (remoteId={}) not in delta but uploaded {}s ago; " +
                        "within the recent-upload grace window, deferring the deletion verdict",
                    entry.path,
                    entry.remoteId,
                    java.time.Duration.between(uploadedAt, Instant.now()).seconds,
                )
                continue
            }

            log.debug("Full sync: DB entry {} (remoteId={}) not in delta, marking deleted", entry.path, entry.remoteId)
            // Keyed at the effective remote path, so it goes through the reconciler's canonical-to-local reverse map
            // like a genuine delete.
            remoteChanges[sweepKey] =
                CloudItem(
                    id = entry.remoteId,
                    name = sweepKey.substringAfterLast("/"),
                    path = sweepKey,
                    size = 0,
                    isFolder = entry.isFolder,
                    modified = null,
                    created = null,
                    hash = null,
                    mimeType = null,
                    deleted = true,
                )
        }
    }

    /**
     * A FOLDER tombstone in an incremental delta stands for everything below it, but a provider may report the folder
     * alone (Dropbox, OneDrive) while the reap flips only the rows it is given. Each alive row below a deleted folder
     * that the delta does not mention gets its own tombstone, so the reap judges it like any other (unsent-edit guard,
     * cache eviction, bulk-disappearance guard). A row whose item is delivered alive elsewhere is left to the merge. A
     * full listing needs none: the absence sweep tombstones what it does not see. For the mount's enumeration only: the
     * mirror plans a local delete of the folder and its rows go with it.
     */
    fun expandDeletedFolders(changes: MutableMap<String, CloudItem>) {
        if (cursorState.lastGatherFull.strict == true) return
        expandFolderTombstones(changes)
        expandReplacedFolders(db, changes)
    }

    /**
     * [expandDeletedFolders] whatever the last gather was, for the folder tombstones of [changes]: the mount's tombstone
     * of a folder the provider confirmed gone by id ([GoneFolderTombstone]) has no listing behind it.
     */
    fun expandFolderTombstones(changes: MutableMap<String, CloudItem>) =
        addTombstonesBelow(db, changes, changes.entries.filter { it.value.deleted && it.value.isFolder }.mapNotNull { (key, tombstone) ->
            (db.getEntry(key) ?: db.getEntryByRemotePath(key))?.takeIf { it.isFolder && (tombstone.id.isEmpty() || it.remoteId == tombstone.id) } // no id: a delete of the path (an id-less folder tombstone with isFolder=true; Dropbox's carries no kind, so its rows wait for a full listing)
        })

    /**
     * What one [updateRemoteEntries] pass changed for the view consumers: [changedPaths] holds exactly the paths whose
     * row is new or whose view-relevant content (remote id, hash, size, modified time, path) changed, as a delta that
     * re-delivers unchanged items must not invalidate the view. [moved] holds the renames: an item delivered under a new
     * path replaces its own row, and the old path would otherwise vanish unannounced.
     */
    class RemoteMerge(
        val changedPaths: Set<String>,
        val moved: List<Move>,
        // The rows an item of the other kind replaced at its path: the enumeration clears their cache copies.
        val replaced: List<SyncEntry> = emptyList(),
        val deferredPendingPaths: Set<String> = emptySet(),
    ) {
        data class Move(
            val from: String,
            val to: String,
            val parked: Boolean = false,
        )
    }

    fun updateRemoteEntries(remoteChanges: Map<String, CloudItem>): RemoteMerge =
        updateRemoteEntries(remoteChanges, localTopAliases(remoteChanges))

    /**
     * [remoteToLocalTop] is derived once from the FULL change set and passed in: the aliases come from its top-level
     * names, which a chunk may not contain, and an aliased path keyed at its canonical name is never found on disk.
     *
     * [guardContext] likewise: the parent guard asks whether the parent was delivered (alive or deleted) in this
     * enumeration, and a parent deleted in an earlier chunk would read as absent and fall back to its still-present
     * row, letting the dead folder's stale child through. Defaults to the chunk itself.
     *
     * [keepPendingUploads]: the mount's enumeration leaves a pending-upload row alone when an item arrives at its path
     * ([keepsPendingUpload]); a tracked item RENAMED onto it moves the pending row aside under a keep-both name first
     * ([MergeDisplacement.movePendingUploadAside]). The mirror merges it: its reconciler sees the file new on both sides
     * and keeps both.
     *
     * [cacheIsPlainCopy]: the mount says whether a row's cache copy holds nothing but the recorded bytes. A hydrated row
     * whose item arrives with other content is then marked not hydrated ([outlivedByContent]): with the SAME size the
     * read compares sizes only and would serve the old bytes for ever; with ANOTHER size the client's placeholder would
     * never learn the new one. The mirror (null) compares hashes itself.
     */
    fun updateRemoteEntries(
        remoteChanges: Map<String, CloudItem>,
        remoteToLocalTop: Map<String, String>,
        guardContext: Map<String, CloudItem> = remoteChanges,
        keepPendingUploads: Boolean = false,
        cacheIsPlainCopy: ((SyncEntry) -> Boolean)? = null,
    ): RemoteMerge {
        // The remoteChanges keys are canonical remote paths. An aliased item is persisted at its local path (canonical in
        // remote_path), and existing rows are matched by effective remote path, so the merge keeps both.
        val folderOverrides = serverNamedFolders()
        val changed = java.util.LinkedHashSet<String>()
        val moved = mutableListOf<RemoteMerge.Move>()
        val replaced = mutableListOf<SyncEntry>()
        val deferredPending = java.util.LinkedHashSet<String>()
        for (move in moveNamespaceRoots(guardContext)) {
            moved += move
            changed += move.from
            changed += move.to
        }
        // A row on a path an item of this delivery takes, whose own item the delivery moves away, moves first.
        val displacement =
            MergeDisplacement(
                db = db,
                delivery = guardContext,
                localPathOf = { p -> applyReverseFolders(p, folderOverrides).takeIf { it != p } ?: applyReverseTop(p, remoteToLocalTop) },
                moved = moved,
                changed = changed,
                keepPendingUploads = keepPendingUploads,
            )
        for ((path, item) in ownDeletesRemoved(remoteChanges, keepPendingUploads)) {
            if (item.deleted) continue // skip deleted items
            if (staleDeltaItem(path, item, guardContext)) continue
            val realLocalPath = applyReverseFolders(path, folderOverrides).takeIf { it != path } ?: applyReverseTop(path, remoteToLocalTop)
            // A twin is keyed at its decorated name (placeTwins) and carries the canonical path.
            val twinKey = path != item.path && DuplicateNames.keyOf(path, item.path) != null
            val ownSpelling = ownSpellingOf(path, item, twinKey)
            val remoteOf = ownSpelling ?: if (twinKey) item.path else path
            val isAliased = realLocalPath != remoteOf
            val (existing, renamedFrom) = rowToMerge(path, item, realLocalPath, twinKey, displacement, replaced, changed)
            if (leavesRow(path, keepPendingUploads, existing, renamedFrom)) {
                deferredPending.addIfPendingKept(path, keepPendingUploads, existing, renamedFrom)
                continue
            }
            val merged =
                if (existing == null) {
                    SyncEntry(
                        // An aliased item is keyed at its local path, with the canonical in remotePath, so LocalScanner
                        // finds the row and the next delta matches by effective remote path.
                        path = realLocalPath,
                        remotePath = if (isAliased) remoteOf else null,
                        remoteId = item.id,
                        remoteHash = item.hash,
                        remoteVersion = item.version,
                        remoteSize = item.size,
                        remoteModified = item.modified,
                        localMtime = null,
                        localSize = null,
                        isFolder = item.isFolder,
                        isPinned = false,
                        isHydrated = false,
                        lastSynced = Instant.now(),
                        remoteContentId = item.contentId,
                        // The stored object rides onto the row, so a download after a restart skips the metadata call.
                        storedObject = item.storedObject,
                    )
                } else {
                    existing.copy(
                        remoteId = item.id,
                        remoteHash = item.hash,
                        isHydrated = existing.isHydrated && !outlivedByContent(existing, item, cacheIsPlainCopy),
                        // The write token moves with the delivered version (null from a provider without one).
                        remoteVersion = item.version,
                        remoteContentId = mergedContentId(existing, item),
                        // The hint follows the version too; an item that names none keeps the row's.
                        storedObject = item.storedObject ?: existing.storedObject,
                        remoteSize = item.size,
                        remoteModified = item.modified,
                        // lastSynced stays (a delivery syncs nothing, and the reap guard reads an edit as a cache copy
                        // newer than it). The failure marks move only when the delivery itself ends them: an unchanged
                        // item (localfs lists what it always held, a rewound cursor re-names) keeps the quarantine, or
                        // the row no longer says why its file is missing. See deliveryEndsQuarantine.
                        downloadQuarantined =
                            existing.downloadQuarantined && !deliveryEndsQuarantine(existing, item, renamedFrom != null),
                        lastErrorAt =
                            existing.lastErrorAt.takeUnless {
                                existing.downloadQuarantined && deliveryEndsQuarantine(existing, item, renamedFrom != null)
                            },
                        // A rename moves the row to the new path, keeping localMtime, localSize, isHydrated and isPinned
                        // (the client can move the placeholder instead of redownloading). A path-matched merge keeps path
                        // and remote_path: the row was found BY that remote path, and only a rename may re-key it.
                        path = if (renamedFrom != null) realLocalPath else existing.path,
                        remotePath = mergedRemotePath(existing, item, renamedFrom != null, remoteOf.takeIf { isAliased }, ownSpelling, twinKey),
                    )
                }
            // A root's row never moves alone (see moveNamespaceRoots): before the upsert, whose row the rename's clean-up
            // at the destination would otherwise take.
            if (renamedFrom != null && PlacedNamespace.isRootId(item.id)) db.renamePrefix(renamedFrom, realLocalPath)
            if (!mergeLeavesRowAsStored(existing, merged, renamedFrom)) db.upsertEntry(stampedByDelivery(existing, merged, renamedFrom), keepMarks = true)
            if (existing != null && existing.downloadQuarantined && !merged.downloadQuarantined) {
                // The delivery ended the quarantine: the SQL clear, as second writer beside the merged row's copy.
                db.clearDownloadQuarantine(item.id)
            }
            reconcileNameBlockOf(merged.path, item)
            if (isNewsForTheView(existing, item, merged)) changed += realLocalPath
            if (renamedFrom != null) {
                moved += RemoteMerge.Move(from = renamedFrom, to = realLocalPath)
                // Both ends of the move leave and enter the view, even when the
                // content fields read equal (a pure rename changes nothing else).
                changed += renamedFrom
                changed += realLocalPath
            }
        }
        refreshTrash()
        return RemoteMerge(changedPaths = changed, moved = moved, replaced = replaced, deferredPendingPaths = deferredPending)
    }

    private fun MutableSet<String>.addIfPendingKept(
        path: String,
        keepPendingUploads: Boolean,
        existing: SyncEntry?,
        renamedFrom: String?,
    ) {
        if (keepPendingUploads && renamedFrom == null && existing?.isPendingUpload == true) add(path)
    }

    internal fun savedDeferredPendingPaths(): Set<String> =
        db.getSyncState(DEFERRED_PENDING_KEY)
            ?.split('\n')
            ?.filter { it.isNotEmpty() }
            ?.mapTo(java.util.LinkedHashSet()) { java.net.URLDecoder.decode(it, Charsets.UTF_8) }
            ?: emptySet()

    internal fun saveDeferredPendingPaths(paths: Set<String>) {
        db.setSyncStateIfChanged(DEFERRED_PENDING_KEY, paths.joinToString("\n") { java.net.URLEncoder.encode(it, Charsets.UTF_8) })
    }

    @Suppress("TooGenericExceptionCaught")
    internal suspend fun rereadDeferredPending(changes: SpilledChanges): Set<String> {
        val saved = savedDeferredPendingPaths()
        if (saved.isEmpty()) return emptySet()
        val stillDeferred = java.util.LinkedHashSet<String>()
        for (path in saved) {
            if (changes.containsKey(path) || !isTracked(path)) continue
            val row = db.getEntry(path) ?: db.getEntryByRemotePath(path)
            if (row != null && row.isPendingUpload) {
                stillDeferred += path
                continue
            }
            val item =
                try {
                    provider.getMetadata(path)
                } catch (e: kotlinx.coroutines.CancellationException) {
                    throw e
                } catch (_: org.krost.unidrive.RemoteItemNotFoundException) {
                    null
                } catch (_: java.io.FileNotFoundException) {
                    null
                } catch (e: org.krost.unidrive.ProviderException) {
                    if (e.httpStatus == 404) {
                        null
                    } else {
                        log.debug("rereadDeferredPending: {} failed ({}); keeping for next poll", path, e.message)
                        stillDeferred += path
                        null
                    }
                } catch (e: Exception) {
                    log.debug("rereadDeferredPending: {} failed ({}); keeping for next poll", path, e.message)
                    stillDeferred += path
                    null
                }
            if (item != null && !item.deleted && isTracked(item.path)) {
                changes[path] = item
            }
        }
        return stillDeferred
    }

    // The view only learns what changed: a re-delivered unchanged item must not invalidate it. [merged] is the row the
    // delivery left.
    private fun isNewsForTheView(
        existing: SyncEntry?,
        item: CloudItem,
        merged: SyncEntry,
    ): Boolean =
        existing == null ||
            existing.remoteId != item.id ||
            existing.remoteHash != item.hash ||
            // A new write token is news too: a client's edit is based on the token it listed.
            existing.remoteVersion != item.version ||
            existing.remoteSize != item.size ||
            existing.remoteModified != item.modified ||
            // Other bytes under the same token (an upload that kept the time); learning the name of the bytes is no news.
            (existing.remoteContentId != null && existing.remoteContentId != merged.remoteContentId) ||
            // A quarantine that this delivery ended is news; one it kept is not.
            existing.downloadQuarantined && !merged.downloadQuarantined

    // The content of a hydrated file changed in the cloud, so the cache copy is a version the cloud no longer has. Judged
    // by size, then the provider's content id where both sides carry one, else the content hash, then the version token,
    // and only for a cache copy that is no edit (an edit is guarded by the mount's own rules).
    private fun outlivedByContent(
        existing: SyncEntry,
        item: CloudItem,
        cacheIsPlainCopy: ((SyncEntry) -> Boolean)?,
    ): Boolean =
        cacheIsPlainCopy != null &&
            existing.isHydrated &&
            !existing.isFolder &&
            existing.remoteId == item.id &&
            // Another size is another content whatever hash and version say: a hydrated row reports its local size, so
            // the client's placeholder kept the old one and reads of the new bytes would fail.
            (existing.remoteSize != item.size || contentDiffers(existing, item)) &&
            cacheIsPlainCopy(existing)

    // Where both sides carry [CloudItem.contentId] it decides alone: the provider's hash may be no content hash
    // (Internxt's token moves with a rename). For a row without one the hash decides, and a moved token cannot tell a
    // rename from another upload of the same size, so the copy goes (keeping it could serve the old bytes for ever).
    private fun contentDiffers(
        existing: SyncEntry,
        item: CloudItem,
    ): Boolean {
        val recorded = existing.remoteContentId
        val delivered = item.contentId
        if (recorded != null && delivered != null) return recorded != delivered
        return (!existing.remoteHash.isNullOrEmpty() && !item.hash.isNullOrEmpty() && existing.remoteHash != item.hash) ||
            ((existing.remoteHash.isNullOrEmpty() || item.hash.isNullOrEmpty()) &&
                !existing.remoteVersion.isNullOrEmpty() && !item.version.isNullOrEmpty() && existing.remoteVersion != item.version) ||
            (!existing.remoteHash.isNullOrEmpty() && existing.remoteVersion == null && item.hash == null && item.version != null)
    }

    // The content id a merged row records: the delivered item's; for an item that names none (Internxt: a listing resumed
    // from staged rows), the row's own while the item is the version the row records.
    private fun mergedContentId(
        existing: SyncEntry,
        item: CloudItem,
    ): String? =
        item.contentId
            ?: existing.remoteContentId?.takeIf { existing.remoteHash == item.hash && existing.remoteVersion == item.version && existing.remoteSize == item.size }

    // The remote path of a row the merge keeps: on a rename the new one ([aliasedRemote], null when it is the path); else
    // the row's own, where a collision row learns its item's spelling and a spelling the item left goes.
    private fun mergedRemotePath(
        existing: SyncEntry,
        item: CloudItem,
        renamed: Boolean,
        aliasedRemote: String?,
        ownSpelling: String?,
        twinKey: Boolean,
    ): String? {
        if (renamed) return aliasedRemote
        return ownSpelling ?: existing.remotePath?.let { r -> staleSpellingCleared(r, item, twinKey) }
    }

    // A collision's rows, and every file spelled apart from its NFC key, address their item under its own spelling.
    // Null otherwise.
    private fun ownSpellingOf(
        path: String,
        item: CloudItem,
        twinKey: Boolean,
    ): String? = if (twinKey || isCollided(path) || !item.isFolder) cloudPathOf(item).takeIf { it != item.path } else null

    // A row's remote path spelled as the provider no longer spells it (renamed to the NFC form in the cloud) goes: a
    // twin's back to the canonical path, any other row's to its path.
    private fun staleSpellingCleared(
        remotePath: String,
        item: CloudItem,
        twinKey: Boolean,
    ): String? {
        if (!spelledInNfc(item) || PathNormalizer.nfc(remotePath) == remotePath) return remotePath
        return if (twinKey) item.path else null
    }

    // Folders the drive holds under another name than their local one (a refused name, landed under a server name),
    // longest remote path first: an item beneath arrives at the server path and is keyed at the local path. A twin
    // folder's row is excluded: its remote_path is the canonical path of the folder that keeps the name, and read as a
    // server name it would re-root everything below that folder under the twin.
    private fun serverNamedFolders(): List<Pair<String, String>> =
        db
            .foldersWithRemotePath()
            .filter { DuplicateNames.keyOf(it.first, it.second) == null }
            .sortedByDescending { it.second.length }

    // A delivery ends a row's download quarantine only when the item changed (a rewrite, a replacement or a rename, a new
    // name may be representable): the refusal's reason may be gone. An unchanged re-delivery keeps the flag.
    private fun deliveryEndsQuarantine(
        existing: SyncEntry,
        item: CloudItem,
        renamed: Boolean,
    ): Boolean =
        renamed ||
            existing.remoteId != item.id ||
            existing.remoteHash != item.hash ||
            existing.remoteVersion != item.version ||
            existing.remoteSize != item.size ||
            existing.remoteModified != item.modified ||
            (existing.remoteContentId != null && item.contentId != null && existing.remoteContentId != item.contentId) ||
            strictNameRefusalEnded(existing, item)

    // Turning strict mode off lifts its own refusal without a cloud rewrite. Other quarantines stay intact.
    private fun strictNameRefusalEnded(existing: SyncEntry, item: CloudItem): Boolean =
        provider.strictNameMode != null &&
            db.nameBlock(existing.path)?.reason?.startsWith(org.krost.unidrive.NameRefusedException.NAME_INCOMPATIBLE) == true &&
            provider.existingNameIssue(item.path) == null

    // The strict-name block follows the provider's live answer: a delivered item the official clients accept takes a
    // stale `name_incompatible` block off the row, one whose name they refuse puts it on, so its uploads stay held.
    private fun reconcileNameBlockOf(
        rowPath: String,
        item: CloudItem,
    ) {
        // A provider without a strict-name mode never writes such a block, and a full gather delivers every item: skip the
        // row read.
        if (provider.strictNameMode == null) return
        val issue = provider.existingNameIssue(item.path)
        val current = db.nameBlock(rowPath)?.reason
        val ours = current == null || current.startsWith(org.krost.unidrive.NameRefusedException.NAME_INCOMPATIBLE)
        when {
            issue == null && current != null && ours -> db.clearNameBlock(rowPath)
            // A block of another kind (a too-similar sibling, with the sibling's name) is not ours to overwrite or to lift.
            issue != null && ours && issue != current -> db.markNameBlocked(rowPath, issue, null)
        }
    }

    private fun leavesRow(path: String, enabled: Boolean, existing: SyncEntry?, renamedFrom: String?): Boolean = keepsPendingUpload(enabled, existing, renamedFrom) || localMoves.keptBack(path)

    // The mount: another device created an item at the path of a pending upload whose cache copy is the only copy of its
    // bytes. Merging would give the pending row that item's id, hash and size, so the replay and the reap guard would no
    // longer see the bytes as owed and no conflict would be raised. The row stays pending; its upload meets the item as a
    // create collision, which the provider settles (keep-both after a content compare). A copy of this device's own
    // upload that landed without the row learning it is adopted there, not duplicated.
    private fun keepsPendingUpload(
        enabled: Boolean,
        existing: SyncEntry?,
        renamedFrom: String?,
    ): Boolean {
        if (!enabled || renamedFrom != null) return false
        if (existing == null || !existing.isPendingUpload) return false
        log.info("remote merge: the cloud lists an item at the path of a pending upload; the row stays as it is until the upload has ended")
        return true
    }

    // The row an item merges into, and the path it moves from when the merge is a rename. The item's remote id owns its
    // row: it merges into that row whichever row sits at the new path, and another item's row that the delivery moves
    // away is moved first ([MergeDisplacement]). Only an item with no row of its own merges into the row at its path (a
    // replacement under a new id keeps the baseline). A twin's row is found by id, never by the canonical path, which is
    // the winner's name.
    private fun rowToMerge(
        path: String,
        item: CloudItem,
        realLocalPath: String,
        twinKey: Boolean,
        displacement: MergeDisplacement,
        replaced: MutableList<SyncEntry>,
        changed: MutableSet<String>,
    ): Pair<SyncEntry?, String?> {
        val (found, renamedFrom) = findRowToMerge(path, item, realLocalPath, twinKey, displacement)
        // A file where a folder was (or the reverse) is another item that took the name: its row starts over, as the old
        // kind, hydration, baseline and pin describe an item that is gone. Not for a pending upload (the local file's row).
        if (found != null && found.remoteId != null && found.isFolder != item.isFolder) {
            replaced += found
            changed += found.path
            return null to null
        }
        return found to renamedFrom
    }

    private fun findRowToMerge(
        path: String,
        item: CloudItem,
        realLocalPath: String,
        twinKey: Boolean,
        displacement: MergeDisplacement,
    ): Pair<SyncEntry?, String?> {
        if (twinKey) {
            val byId = db.getEntryByRemoteId(item.id) ?: return null to null
            return byId to byId.path.takeIf { it != realLocalPath }
        }
        val byId = db.getEntryByRemoteId(item.id) ?: if (displacement.keepPendingUploads && localMoves.keepsBackRetired(item.id, path)) return null to null else null
        if (byId != null && DuplicateNames.keyOf(byId.path, byId.remotePath) == null) {
            if ((byId.remotePath ?: byId.path) == PathNormalizer.nfc(path)) return byId to null // A re-delivery never re-keys the row; only a rename does.
            if (displacement.keepPendingUploads && localMoves.keepsBack(byId, path)) return null to null // the listing predates the engine's own move
            // A renamed item moves its row. The row on the new path (another item) is moved out of the way first when the
            // delivery says where it goes.
            displacement.makeRoomFor(path, item)
            // A pending upload on the new path (the mount) has no cloud identity to move to: it moves aside under a
            // keep-both name instead of being evicted by the upsert with its unsent bytes.
            displacement.movePendingUploadAside(realLocalPath)?.let { aside ->
                LogPath.info(log, "remote merge: a renamed item took the path of a pending upload; the upload goes on under {}", LogPath.hashed(aside))
            }
            val own = db.getEntryByRemoteId(item.id) ?: byId
            return own to own.path.takeIf { it != realLocalPath }
        }
        val atPath = db.getEntryByRemotePath(path)?.takeIf { DuplicateNames.keyOf(it.path, it.remotePath) == null }
        if (atPath != null) {
            // An item with no row of its own: the row at its path is merged into, unless it leaves for a path of its own.
            return if (displacement.makeRoomFor(path, item, known = atPath)) null to null else atPath to null
        }
        return if (byId != null && byId.path != realLocalPath) byId to byId.path else null to null
    }

    // A namespace root (trash, backups) moved aside because a live item took its name. Its row and the rows below move
    // first, as one rename, whichever chunk carries the root: no page carries all of them, and a live item at the old
    // path must not merge into the root's row.
    private fun moveNamespaceRoots(changes: Map<String, CloudItem>): List<RemoteMerge.Move> =
        guard.placedNamespaces.mapNotNull { namespace ->
            val to = namespace.rootPath() ?: return@mapNotNull null
            if (changes[to]?.id != namespace.rootId) return@mapNotNull null
            val from = db.getEntryByRemoteId(namespace.rootId)?.path ?: return@mapNotNull null
            if (from == to) return@mapNotNull null
            db.renamePrefix(from, to)
            RemoteMerge.Move(from = from, to = to)
        }

    /**
     * Folders the cloud renamed or moved take the rows below them along, before the merge: a delta may name the folder
     * alone (Internxt), and the merge re-keys only that row, so the folder would list as empty until a full listing. Runs
     * outside a batch, so each step of [StateDatabase.renamePrefix] is its own transaction and a big subtree does not
     * hold the monitor. For the mount's enumeration only: the mirror moves files and rows itself (SyncEngine.applyMoveLocal).
     *
     * Two renames in one delta are not one prefix rewrite: a folder is applied only once the tree it lands in has left,
     * and a tree already moved is not rewritten again. A namespace root is one of them ([moveNamespaceRoots] finds it
     * already gone).
     */
    fun moveRenamedFolders(
        remoteChanges: Map<String, CloudItem>,
        remoteToLocalTop: Map<String, String>,
    ): List<RemoteMerge.Move> {
        val pending = collectRenames(remoteChanges, remoteToLocalTop)
        val moved = mutableListOf<RemoteMerge.Move>()
        val landed = mutableListOf<String>()
        val held = mutableListOf<String>()
        // Each rename lands, or is parked once so the folder blocking it can leave. Past that, stop.
        var stepsLeft = pending.size * 3 + 1
        while (pending.isNotEmpty() && stepsLeft-- > 0) {
            val sourceOf = sourcesOf(pending)
            if (pending.isEmpty()) break
            // The blocking trees are built once per step (RenameBlockers), not once per rename.
            val blockers = RenameBlockers(sourceOf.values, held)
            val ready = pending.filter { rename -> !blockers.blocks(rename.to, sourceOf.getValue(rename)) }
            if (ready.isEmpty()) {
                parkOne(pending, sourceOf, moved, landed, held)
                continue
            }
            val order = compareBy<PendingFolder>({ sourceOf.getValue(it).length }, { it.to.length }, { it.to })
            val chosen = ready.minWith(order)
            // A ready rename that shares no tree with any other (RenameOverlaps) lands in this step too, but only a plain
            // one: its cloud path is its path, its row has no remote path of its own, it is no namespace root.
            val overlaps = RenameOverlaps(pending.associateWith { listOfNotNull(sourceOf[it], it.to, it.reportedAt, it.cloudPath, it.remoteAt) }, landed + held)
            fun plain(it: PendingFolder) = it.cloudPath == it.to && it.remoteAt == null && !PlacedNamespace.isRootId(it.remoteId)
            val step = listOf(chosen) + ready.filter { it !== chosen && plain(it) && overlaps.isolated(it) }.sortedWith(order)
            for (rename in step) landOrHold(rename, sourceOf.getValue(rename), pending, moved, landed, held)
        }
        for (rename in pending) {
            val from = db.getEntryByRemoteId(rename.remoteId)?.path ?: rename.reportedAt
            log.warn("A folder renamed in the cloud keeps its rows at {}: {} is still a folder this delta renames", LogPath.of(from), LogPath.of(rename.to))
            log.debug("A folder renamed in the cloud keeps its rows at {}: {} is still a folder this delta renames", from, rename.to)
        }
        return moved
    }

    // reportedAt is where the row's cache copy still is: a parent rename reports a move that carries it, a park its own.
    private class PendingFolder(
        val remoteId: String,
        val to: String,
        val cloudPath: String,
        var reportedAt: String,
        // The row's own remote path when it has one (an alias, a twin): such a rename is never batched (RenameOverlaps).
        val remoteAt: String?,
    )

    private fun landOrHold(
        chosen: PendingFolder,
        from: String,
        pending: MutableList<PendingFolder>,
        moved: MutableList<RemoteMerge.Move>,
        landed: MutableList<String>,
        held: MutableList<String>,
    ) {
        pending.remove(chosen)
        // An occupant that is not itself leaving stays: renamePrefix would delete it and the rows below it.
        if (db.getEntry(chosen.to) != null) {
            log.warn("A folder renamed in the cloud keeps its rows at {}: another row is at {}", LogPath.of(from), LogPath.of(chosen.to))
            log.debug("A folder renamed in the cloud keeps its rows at {}: another row is at {}", from, chosen.to)
            return
        }
        val cacheFrom = chosen.reportedAt
        if (landRename(chosen, from, skipsFor(from, chosen.to, landed, held))) {
            moved += RemoteMerge.Move(cacheFrom, chosen.to)
            retargetReported(pending, cacheFrom, chosen.to)
            landed += chosen.to
        } else {
            log.warn("A folder renamed in the cloud keeps its rows at {}: {} is still occupied", LogPath.of(from), LogPath.of(chosen.to))
            log.debug("A folder renamed in the cloud keeps its rows at {}: {} is still occupied", from, chosen.to)
            held += from
        }
    }

    private fun collectRenames(
        remoteChanges: Map<String, CloudItem>,
        remoteToLocalTop: Map<String, String>,
    ): MutableList<PendingFolder> {
        val folderOverrides = serverNamedFolders()
        val pending = mutableListOf<PendingFolder>()
        for ((path, item) in remoteChanges) {
            // A namespace root is added below from its own path (moveNamespaceRoots), not from this map's aliasing.
            if (!item.isFolder || item.deleted || PlacedNamespace.isRootId(item.id)) continue
            if (staleDeltaItem(path, item, remoteChanges)) continue
            // A row already at this remote path is this item, already placed. A different row there is an occupant (it
            // may be leaving in this same delta).
            val atDest = db.getEntryByRemotePath(path)
            if (atDest != null && atDest.remoteId == item.id) continue
            val row = db.getEntryByRemoteId(item.id) ?: continue
            val to = applyReverseFolders(path, folderOverrides).takeIf { it != path } ?: applyReverseTop(path, remoteToLocalTop)
            if (!row.isFolder || row.path == to || localMoves.keepsBack(row, path)) continue // not back over the engine's own move
            // Below a twin folder the key is the decorated path; the cloud path is the item's canonical one.
            val cloudPath = if (path != item.path && DuplicateNames.keyOf(path, item.path) != null) item.path else path
            pending += PendingFolder(item.id, to, cloudPath, row.path, row.remotePath)
        }
        for (namespace in guard.placedNamespaces) rootLeaving(namespace, remoteChanges)?.let { pending += it }
        return pending
    }

    // A root moves aside for a live item in this delta: moveNamespaceRoots' condition, so the merge finds it done.
    private fun rootLeaving(
        namespace: PlacedNamespace,
        remoteChanges: Map<String, CloudItem>,
    ): PendingFolder? {
        val to = namespace.rootPath() ?: return null
        val item = remoteChanges[to] ?: return null
        if (item.id != namespace.rootId || item.deleted || !item.isFolder) return null
        val row = db.getEntryByRemoteId(namespace.rootId) ?: return null
        if (!row.isFolder || row.path == to) return null
        return PendingFolder(namespace.rootId, to, to, row.path, row.remotePath)
    }

    // Drops renames whose row is already at the destination (a parent's move put it there) or is gone.
    private fun sourcesOf(pending: MutableList<PendingFolder>): Map<PendingFolder, String> {
        val sourceOf = HashMap<PendingFolder, String>(pending.size)
        val drop = ArrayList<PendingFolder>()
        for (move in pending) {
            val row = db.getEntryByRemoteId(move.remoteId)
            if (row == null || !row.isFolder || row.path == move.to) drop += move else sourceOf[move] = row.path
        }
        pending.removeAll(drop)
        return sourceOf
    }

    private fun pathCovers(
        prefix: String,
        path: String,
    ): Boolean = path == prefix || path.startsWith("$prefix/")

    // Trees already at [landed], and trees we refused to move ([held]), when this rewrite would delete or carry them.
    private fun skipsFor(
        from: String,
        to: String,
        landed: List<String>,
        held: List<String>,
    ): List<String> = (landed + held).filter { rewriteWouldTouch(from, to, it) }

    private fun rewriteWouldTouch(
        from: String,
        to: String,
        skip: String,
    ): Boolean {
        if (skip == from || skip == to) return false
        return pathCovers(from, skip) || pathCovers(to, skip)
    }

    private fun landRename(
        move: PendingFolder,
        from: String,
        skips: List<String>,
    ): Boolean {
        val row = db.getEntryByRemoteId(move.remoteId) ?: return false
        // Any alive row under the destination, not only a direct child: a nested row can exist with no folder between.
        val kept = db.getEntriesByPrefix("${move.to}/").filter { it.remoteId != null }
        db.renamePrefix(from, move.to, skips)
        if (!PlacedNamespace.isRootId(move.remoteId)) {
            db.rebaseRemotePaths(row.remotePath ?: row.path, move.cloudPath)
            if (move.to != move.cloudPath) db.assignRemotePaths(move.to, move.cloudPath)
        }
        for (entry in kept) if (db.getEntry(entry.path) == null) db.upsertEntry(entry)
        return db.getEntryByRemoteId(move.remoteId)?.path == move.to
    }

    // No order frees this destination: park our own tree outside every prefix this pass still rewrites, so the other
    // move can leave without its rows being deleted.
    private fun parkOne(
        pending: MutableList<PendingFolder>,
        sourceOf: Map<PendingFolder, String>,
        moved: MutableList<RemoteMerge.Move>,
        landed: MutableList<String>,
        held: MutableList<String>,
    ) {
        val move = pending.minWith(compareBy({ it.to }, { sourceOf.getValue(it) }))
        val from = sourceOf.getValue(move)
        val forbidden = ArrayList<String>(landed.size + held.size + pending.size * 2)
        forbidden.addAll(landed)
        forbidden.addAll(held)
        for (other in pending) {
            forbidden += sourceOf.getValue(other)
            forbidden += other.to
        }
        val park = freeParkPath(from, forbidden)
        if (park == null || !relocateAside(move, from, park)) {
            log.warn("A folder renamed in the cloud keeps its rows at {}: {} is still a folder this delta renames", LogPath.of(from), LogPath.of(move.to))
            log.debug("A folder renamed in the cloud keeps its rows at {}: {} is still a folder this delta renames", from, move.to)
            held += from
            pending.remove(move)
            return
        }
        val cacheFrom = move.reportedAt
        moved += RemoteMerge.Move(cacheFrom, park, parked = true)
        retargetReported(pending, cacheFrom, park)
        landed += park
    }

    private fun relocateAside(
        move: PendingFolder,
        from: String,
        park: String,
    ): Boolean {
        if (db.getEntryByRemoteId(move.remoteId) == null) return false
        db.renamePrefix(from, park)
        return db.getEntryByRemoteId(move.remoteId)?.path == park
    }

    private fun freeParkPath(
        from: String,
        forbidden: List<String>,
    ): String? {
        var n = 0
        while (n < 100) {
            val candidate = if (n == 0) "$from${org.krost.unidrive.FrozenNames.RENAME_PARK_SUFFIX}" else "$from${org.krost.unidrive.FrozenNames.RENAME_PARK_SUFFIX}.$n"
            n++
            if (forbidden.any { pathCovers(it, candidate) || pathCovers(candidate, it) }) continue
            if (db.getEntry(candidate) != null) continue
            if (db.getEntriesByPrefix("$candidate/").isNotEmpty()) continue
            return candidate
        }
        return null
    }

    private fun retargetReported(
        pending: List<PendingFolder>,
        from: String,
        to: String,
    ) {
        for (move in pending) {
            if (move.reportedAt == from || move.reportedAt.startsWith("$from/")) {
                move.reportedAt = to + move.reportedAt.removePrefix(from)
            }
        }
    }

    // For the mount's merge ([mount]), the delivery without the items its own delete just removed: a provider whose
    // listing lags a trash still returns them. A live item is held back when its id belongs to a row tombstoned within
    // [LAGGING_LISTING_WINDOW] and no alive row has it. A restore in the provider's trash looks the same, so an id is
    // warned once when first held back; it appears after the window.
    private fun ownDeletesRemoved(
        delivery: Map<String, CloudItem>,
        mount: Boolean,
    ): Map<String, CloudItem> {
        if (!mount) return delivery
        val recentlyDeleted = db.recovery.recentlyDeletedRemoteIds(Instant.now().minus(LAGGING_LISTING_WINDOW))
        restoreSuspectedWarned.removeIf { it !in recentlyDeleted }
        if (recentlyDeleted.isEmpty()) return delivery
        val heldBack = mutableListOf<Pair<String, CloudItem>>()
        val kept =
            delivery.filter { (path, item) ->
                val lagging = !item.deleted && item.id in recentlyDeleted && db.getEntryByRemoteId(item.id) == null
                if (lagging) {
                    log.debug("#1199: skipped {}: the mount deleted this item (id {}) a moment ago and the listing still shows it", path, item.id)
                    heldBack += path to item
                }
                !lagging
            }
        val newlySuspected = heldBack.filter { restoreSuspectedWarned.add(it.second.id) }
        if (newlySuspected.isNotEmpty()) {
            val shown = newlySuspected.take(RESTORE_SUSPECTED_PATHS_SHOWN)
            log.warn(
                "#1220: restore suspected for {} item(s) the mount recently deleted and the provider still lists; " +
                    "they reappear after the listing-lag window ({}) unless the provider deleted them again: {}",
                newlySuspected.size,
                "${LAGGING_LISTING_WINDOW.toHours()}h",
                shown.joinToString(", ") { LogPath.of(it.first) },
            )
            log.debug("#1220: restore suspected for {} item(s) the mount recently deleted and the provider still lists; they reappear after the listing-lag window ({}) unless the provider deleted them again: {}", newlySuspected.size, "${LAGGING_LISTING_WINDOW.toHours()}h", shown.joinToString(", ") { it.first })
        }
        return kept
    }

    // A provider may not cascade a folder's deletion to its children (Internxt flags the folder alone), so a child keeps
    // reporting EXISTS under the dead folder's id, and after the folder is re-created under the same name the path-keyed
    // upsert would resurrect the dead file in it. So an item is upserted only when its parent id matches the live row at
    // its parent path. An unknown parent passes (a first enumeration may deliver a child first; the next complete one
    // settles it), and so does an item without a parent id (OneDrive). True when [item] is that stale case.
    private fun staleDeltaItem(
        path: String,
        item: CloudItem,
        remoteChanges: Map<String, CloudItem>,
    ): Boolean {
        val parentPath = path.substringBeforeLast('/', missingDelimiterValue = "/")
        if (item.parentId == null || parentPath == "/") return false
        val incomingParent = remoteChanges[parentPath]
        val liveParentId =
            when {
                incomingParent?.deleted == true -> null
                incomingParent != null -> incomingParent.id
                else -> db.getEntryByRemotePath(parentPath)?.remoteId
            }
        if (incomingParent?.deleted == true || (liveParentId != null && liveParentId != item.parentId)) {
            log.debug(
                "#601: skipped stale delta item {}: parent id {} does not match the live row at {} ({})",
                path,
                item.parentId,
                parentPath,
                liveParentId,
            )
            return true
        }
        return false
    }

    companion object {
        /**
         * How long after the mount's own delete a listing that still returns the item is a lagging one, not a restore.
         * Internxt's /files status lags a trash by 60 minutes or more.
         */
        val LAGGING_LISTING_WINDOW: java.time.Duration = java.time.Duration.ofHours(2)

        /** The paths one restore-suspected warning names at most; the count is exact whatever the cap. */
        const val RESTORE_SUSPECTED_PATHS_SHOWN: Int = 5

        /** A provider gather was incomplete; the next run must recover from a full listing. */
        const val INCOMPLETE_ENUMERATION_KEY = "incomplete_enumeration_recovery_required"

        /** sync_state key: items of the last full listing that sit below a permanently gone folder ([recordUnreachable]). */
        const val UNREACHABLE_ITEMS_KEY = "unreachable_items"

        /**
         * sync_state key: the entries the last gather could not read (DeltaPage.skippedPaths), newline-joined, capped at
         * [SKIPPED_PATHS_KEPT]; empty once a gather ends complete. `daemon.status` `skipped_paths`.
         */
        const val PENDING_SKIPPED_PATHS_KEY = "pending_cursor_skipped_paths"

        const val DEFERRED_PENDING_KEY = "pending_collision_paths"

        /** The most skipped paths kept for the status; a hostile tree must not grow the list without bound. */
        const val SKIPPED_PATHS_KEPT = 20

        /** sync_state key: tracked items the last FULL listing did not return ([boundIncompleteRecovery]); `daemon.status` `dropped_items`. */
        const val DROPPED_ITEMS_KEY = "dropped_items"

        /** sync_state key: size and digest of the dropped set of the last full listing that ended incomplete. */
        const val DROPPED_FINGERPRINT_KEY = "recovery_dropped_fingerprint"

        // Remote-shrink trust gate: a full enumeration is trusted as complete only if it observed at least
        // ENUM_TRUST_MIN_FRACTION of the tracked baseline. A silently partial walk (errors swallowed upstream, short
        // pages) can report complete=true with whole subtrees missing, and the absence sweep would then mass-delete.
        // Baselines below ENUM_TRUST_MIN_BASELINE are exempt, so a small drive is never pinned incomplete.
        const val ENUM_TRUST_MIN_FRACTION: Double = 0.5
        const val ENUM_TRUST_MIN_BASELINE: Int = 50

        /**
         * Remote-shrink trust gate: an operator-facing warning when a full enumeration observed implausibly few live items
         * ([observedAlive]) against the tracked [baseline], else null.
         */
        fun remoteShrinkWarningOrNull(observedAlive: Int, baseline: Int): String? = remoteShrinkOrNull(observedAlive, baseline)?.message

        /** [remoteShrinkWarningOrNull] as the typed outcome. */
        fun remoteShrinkOrNull(
            observedAlive: Int,
            baseline: Int,
        ): RemoteShrinkTripped? {
            if (baseline < ENUM_TRUST_MIN_BASELINE) return null
            if (observedAlive >= baseline * ENUM_TRUST_MIN_FRACTION) return null
            return RemoteShrinkTripped(observedAlive, baseline, (ENUM_TRUST_MIN_FRACTION * 100).toInt())
        }

        @JvmField
        val RECENT_UPLOAD_REAP_GRACE: java.time.Duration = java.time.Duration.ofSeconds(120)

        const val SCAN_CHECKPOINT_STALE_HOURS: Long = 6L

        // sync_state keys behind the `status` collision surface. The paths value is TAB-joined and capped.
        const val REMOTE_COLLISIONS_KEY: String = "remote_collisions"
        const val REMOTE_COLLISION_PATHS_KEY: String = "remote_collisions_paths"
        const val COLLISION_PATHS_STATUS_LIMIT: Int = 50

        /**
         * [path] with the longest remote folder path of [overrides] (local path to remote path, longest remote path first)
         * that is its ancestor replaced by that folder's local path. [path] itself when none is.
         */
        fun applyReverseFolders(
            path: String,
            overrides: List<Pair<String, String>>,
        ): String {
            for ((local, remote) in overrides) {
                if (path.startsWith("$remote/")) return local + path.substring(remote.length)
            }
            return path
        }

        /** [path] with its canonical top-level folder replaced by the local alias, if any. */
        fun applyReverseTop(
            path: String,
            canonicalToLocalTop: Map<String, String>,
        ): String {
            if (canonicalToLocalTop.isEmpty()) return path
            val noSlash = path.removePrefix("/")
            val slash = noSlash.indexOf('/')
            val top = if (slash < 0) noSlash else noSlash.substring(0, slash)
            val localTop = canonicalToLocalTop[top] ?: return path
            val rest = if (slash < 0) "" else noSlash.substring(slash)
            return "/$localTop$rest"
        }
    }
}
