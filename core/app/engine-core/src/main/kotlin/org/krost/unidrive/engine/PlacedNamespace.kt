package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.slf4j.Logger
import java.util.concurrent.ConcurrentHashMap

/**
 * A read-only virtual top-level folder whose items the provider marks and the engine places below it: the trash
 * ([TrashNamespace]) and the account's backups ([BackupsNamespace]). Unlike a view ([ViewNamespaces]) its items are rows
 * of state.db, under the root's path.
 *
 * **What goes in.** Items the namespace [holds] (a provider flag). [place] gives one the path `/<root><its path>` and
 * adds the root folder. The item keeps its id, so one stored at the provider's path arrives under the new path with the
 * same id, which becomes a move of the row, never a delete and a create.
 *
 * **The way down.** Where a namespace [addsWayDown], an item held below folders it does not hold (`/Inbox/2026/Drafts`)
 * keeps that place below the root, and [place] adds a folder of the namespace for each level above it, keyed [rootId]
 * followed by the provider's path, so the root does not list empty. Like the root it exists while a held item lies below.
 *
 * **The root.** Its row's remote id is the stable key [rootId]; its name is the profile's setting, else the default. It
 * exists only while something is in it. A live top-level item with that name keeps it, also one that arrives later: the
 * root takes the first free `<name> (2)`, `(3)`, ..., its rows go with it, and the engine says so once. The same for a
 * name another namespace takes first (`yieldTo` of [place]).
 *
 * **Read-only.** The guarantee rests on [contains]: the root or below it. The engine never sends an upload, delete, move
 * or rename to the cloud for such a path ([ReadOnlyTrashProvider], and the planner's and mount verbs' checks before it)
 * and ignores local changes there; reading, hydrating and copying out stay allowed.
 */
@Suppress("TooManyFunctions")
abstract class PlacedNamespace protected constructor(
    configuredName: String?,
    defaultName: String,
    settingKey: String,
    // How the log names the folder: "the trash", "the backups".
    private val shownAs: String,
    /** The remote id of the root's row: the stable internal key, whatever the root is called. */
    val rootId: String,
    private val ignoreCase: Boolean,
    private val log: Logger,
) {
    /** The name the profile asks for: its setting, or the default name when that is unset or not a usable name. */
    val configuredName: String =
        if (configuredName == null) {
            defaultName
        } else {
            RootNames.usable(configuredName)
                ?: defaultName.also {
                    log.warn("{} '{}' is not a usable folder name; using '{}'", settingKey, LogPath.of(configuredName), it)
                    log.debug("{} '{}' is not a usable folder name; using '{}'", settingKey, configuredName, it)
                }
        }

    /** True when the provider marks [item] as one of this namespace's. */
    protected abstract fun holds(item: CloudItem): Boolean

    /** [item], a folder of the namespace's own (the root, one on the way down), with the mark of the namespace. */
    protected abstract fun marked(item: CloudItem): CloudItem

    /** Whether the folders between the root and the topmost held items are added (see the class comment). */
    protected open val addsWayDown: Boolean = true

    /** Whether the root exists while nothing is in it ([BackupsNamespace]). */
    protected open val keepsRootWhenEmpty: Boolean = false

    // The path of the root while the namespace exists ("/Papierkorb"), null while nothing is in it.
    @Volatile
    private var root: String? = null

    // Where the root was before a page moved it, until state.db has the move: the rows below are still there.
    @Volatile
    private var previousRoot: String? = null

    // The remote ids placed under the root in this process, with their provider paths. A provider call naming one by id is
    // refused whatever path it carries: a row not moved yet still addresses the item by its old place. An id is let go
    // when a page carries the item without the mark, or when a folder above it left and its row has left the namespace
    // (the folder's page need not carry what is below it; its move takes those rows along).
    private val heldIds: MutableMap<String, String> = ConcurrentHashMap()

    // The ids below a folder that left, let go by [refresh] once their rows are out.
    private val leftBelow: MutableSet<String> = ConcurrentHashMap.newKeySet()

    @Volatile
    private var warnedCollision: String? = null

    /** The path of the root folder, or null while the namespace does not exist. */
    fun rootPath(): String? = root

    /** True when [path] is the root or lies below it. */
    fun contains(path: String): Boolean = within(path, root) || within(path, previousRoot)

    private fun within(
        path: String,
        r: String?,
    ): Boolean {
        if (r == null || path.length < r.length) return false
        if (!path.regionMatches(0, r, 0, r.length, ignoreCase)) return false
        return path.length == r.length || path[r.length] == '/'
    }

    /** True when [path] is the root folder itself. */
    fun isRoot(path: String): Boolean = root?.equals(path, ignoreCase) == true

    /** True when [remoteId] is a key of the namespace's own folders: the root's, or one on the way down. */
    fun isOwnKey(remoteId: String): Boolean = ownKey(rootId, remoteId)

    /** True when [remoteId] belongs to an item this process has placed in the namespace. */
    fun holdsId(remoteId: String?): Boolean = remoteId != null && (isOwnKey(remoteId) || remoteId in heldIds)

    /**
     * Reads the root's place from state.db (the row keyed [rootId], else null), and lets go of an id below a folder that
     * left whose row is out of the namespace now.
     */
    fun refresh(db: StateDatabase) {
        root = db.getEntryByRemoteId(rootId)?.path
        previousRoot = null
        for (id in leftBelow) {
            val path = db.getEntryByRemoteId(id)?.path
            if (path == null || !contains(path)) {
                heldIds.remove(id)
                leftBelow.remove(id)
            }
        }
    }

    /**
     * The page's items with the held ones placed under the root, and the root folder added first, so its row has moved
     * before a live item takes its old place. A page with no held item comes back as is, unless a live top-level item or
     * a name in [yieldTo] has the root's name, which moves the root. [topLevelNames]: the live top-level names state.db
     * has, so a collision is seen on an incremental page too. [yieldTo]: the names other namespaces hold first.
     * [trackedIdAt]: the remote id state.db keeps at a path of the namespace; a folder on the way down is not added where
     * a held folder already has its row.
     */
    fun place(
        items: List<CloudItem>,
        trackedIdAt: (String) -> String? = { null },
        yieldTo: () -> Collection<String> = { emptyList() },
        topLevelNames: () -> Collection<String>,
    ): List<CloudItem> {
        val held = items.filter(::holds)
        if (heldIds.isNotEmpty()) release(items)
        if (held.isEmpty() && !takesRootName(items, yieldTo) && !keepsRootWhenEmpty) return items
        val name = rootName(items, topLevelNames, yieldTo)
        val rootPath = "/$name"
        val before = root
        if (before != null && !before.equals(rootPath, ignoreCase)) previousRoot = before
        root = rootPath
        val way = if (addsWayDown) wayDown(held, rootPath, trackedIdAt) else emptyList()
        val wayIds = way.mapTo(HashSet()) { it.id }
        val placed = items.map { item -> if (holds(item)) relocate(item, rootPath, wayIds) else item }
        for (item in held) {
            heldIds[item.id] = item.path
            leftBelow.remove(item.id)
        }
        val rootItem =
            marked(
                CloudItem(
                    id = rootId,
                    name = name,
                    path = rootPath,
                    size = 0,
                    isFolder = true,
                    modified = null,
                    created = null,
                    hash = null,
                    mimeType = null,
                ),
            )
        return listOf(rootItem) + way + placed
    }

    // The folders above the held items, at their place under the root, top down; a place a held item or a held folder's
    // row already has is not added.
    private fun wayDown(
        held: List<CloudItem>,
        rootPath: String,
        trackedIdAt: (String) -> String?,
    ): List<CloudItem> {
        val heldPaths = held.mapTo(HashSet()) { fold(it.path) }
        val added = LinkedHashMap<String, String>()
        for (item in held) {
            var above = item.path.substringBeforeLast('/', "")
            while (above.isNotEmpty()) {
                val key = fold(above)
                if (key in heldPaths || key in added) break
                added[key] = above
                above = above.substringBeforeLast('/', "")
            }
        }
        return added.values
            .sortedBy { path -> path.count { it == '/' } }
            .filter { path -> trackedIdAt(rootPath + path)?.let(::isOwnKey) != false }
            .map { path ->
                val parent = path.substringBeforeLast('/', "")
                marked(
                    CloudItem(
                        id = rootId + path,
                        name = path.substringAfterLast('/'),
                        path = rootPath + path,
                        size = 0,
                        isFolder = true,
                        modified = null,
                        created = null,
                        hash = null,
                        mimeType = null,
                        parentId = if (parent.isEmpty()) rootId else rootId + parent,
                    ),
                )
            }
    }

    // Held items the page carries without the mark are let go; ids below a folder among them wait for their rows to leave.
    private fun release(items: List<CloudItem>) {
        val left = HashSet<String>()
        for (item in items) {
            if (holds(item) || item.deleted) continue
            leftBelow.remove(item.id)
            val was = heldIds.remove(item.id) ?: continue
            if (item.isFolder) left.add(fold(was))
        }
        if (left.isEmpty()) return
        for ((id, path) in heldIds) {
            var above = path.substringBeforeLast('/', "")
            while (above.isNotEmpty()) {
                if (fold(above) in left) {
                    leftBelow.add(id)
                    break
                }
                above = above.substringBeforeLast('/', "")
            }
        }
    }

    // True when the root exists and a live top-level item of the page, or a name held first, has its name.
    private fun takesRootName(
        items: List<CloudItem>,
        yieldTo: () -> Collection<String>,
    ): Boolean {
        val r = root ?: return false
        if (items.any { live(it) && it.path.count { c -> c == '/' } == 1 && it.path.equals(r, ignoreCase) }) return true
        val name = r.substring(1)
        return yieldTo().any { it.equals(name, ignoreCase) }
    }

    // An item right below the root or a way-down folder hangs below that folder: the gather skips an item whose parent id
    // is not the id of the row at its parent path.
    private fun relocate(
        item: CloudItem,
        rootPath: String,
        wayIds: Set<String>,
    ): CloudItem {
        val parentPath = item.path.substringBeforeLast('/', "")
        val parentId =
            when {
                parentPath.isEmpty() -> rootId
                rootId + parentPath in wayIds -> rootId + parentPath
                else -> item.parentId
            }
        return item.copy(path = rootPath + item.path, parentId = parentId)
    }

    // The first of <name>, <name> (2), ... that no live top-level item and no yielded-to namespace has. Held items are
    // below a root and never compete; no root's row is a live item either.
    private fun rootName(
        items: List<CloudItem>,
        topLevelNames: () -> Collection<String>,
        yieldTo: () -> Collection<String>,
    ): String {
        val taken = HashSet<String>()
        for (item in items) {
            if (live(item) && item.path.count { it == '/' } == 1) taken.add(fold(item.path.substring(1)))
        }
        topLevelNames().mapTo(taken) { fold(it) }
        yieldTo().mapTo(taken) { fold(it) }
        val candidate = RootNames.firstFree(configuredName, taken, ignoreCase)
        if (candidate != configuredName && warnedCollision != candidate) {
            warnedCollision = candidate
            log.warn("A top-level item is already named '{}': {} is shown as '{}'", LogPath.of(configuredName), shownAs, LogPath.of(candidate))
            log.debug("A top-level item is already named '{}': {} is shown as '{}'", configuredName, shownAs, candidate)
        }
        return candidate
    }

    private fun fold(name: String): String = NameKey.of(name, ignoreCase)

    companion object {
        // True when [remoteId] is [rootId] or [rootId] followed by a path.
        internal fun ownKey(
            rootId: String,
            remoteId: String,
        ): Boolean = remoteId == rootId || (remoteId.startsWith(rootId) && remoteId.length > rootId.length && remoteId[rootId.length] == '/')

        /** True when [remoteId] is the key of a placed namespace's root (trash or backups). */
        fun isRootId(remoteId: String?): Boolean = remoteId == TrashNamespace.ROOT_ID || remoteId == BackupsNamespace.ROOT_ID

        /** True when [remoteId] is a key of a placed namespace's own folders: a root's, or one on a way down. */
        fun isAnyOwnKey(remoteId: String): Boolean = ownKey(TrashNamespace.ROOT_ID, remoteId) || ownKey(BackupsNamespace.ROOT_ID, remoteId)

        // Neither marked nor deleted, and no folder of a namespace's own: an item of the live tree.
        private fun live(item: CloudItem): Boolean = !item.trashed && !item.backup && !item.deleted && !isAnyOwnKey(item.id)
    }
}
