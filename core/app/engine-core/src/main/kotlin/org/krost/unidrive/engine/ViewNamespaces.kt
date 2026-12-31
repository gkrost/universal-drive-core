package org.krost.unidrive.engine

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.ViewKind
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.PathNormalizer
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * One view a profile shows: its [kind], the folder name it asks for ([folderName], null = the kind's default) and how
 * many references to fetch for the folder ([limit]). [pageCap] is how far a front-end's own list may page
 * (`view.page`): the most the provider's route answers.
 */
data class ViewSpec(
    val kind: ViewKind,
    val folderName: String? = null,
    val limit: Int,
    val pageCap: Int = limit,
) {
    init {
        require(limit >= 1) { "a view fetches at least one reference, not $limit" }
        require(pageCap >= limit) { "a view pages at least as far as its folder lists, not $pageCap < $limit" }
    }
}

/** Where a path lies in the views: the [kind], the view's root path, and [rest] below the root ("" = the root itself). */
data class ViewLocation(
    val kind: ViewKind,
    val rootPath: String,
    val rest: String,
) {
    val isRoot: Boolean get() = rest.isEmpty()
}

/**
 * The views of one profile: read-only virtual top-level folders (`Recents`, ...) listing items that live elsewhere in the
 * drive. Like [TrashNamespace] the one place that says which paths are read-only; unlike it, a view is never written to
 * state.db. It joins the provider's ordered references with the rows the engine holds ([ViewDirectory]), so no row, byte
 * or id is duplicated.
 *
 * **The root.** Each active kind has a stable key ([rootKey], `unidrive:view:<kind>`) and a name: the profile's, else the
 * kind's default. It exists while the kind is active, even empty. A live top-level item with that name keeps it and the
 * root takes the first free `<name> (2)`, ... ([RootNames]), as does another view's root taken earlier in kind order.
 * The roots are worked out from [topLevelNames] on the first question and after each [invalidate], never on a timer.
 *
 * **Read-only.** The guarantee rests on [locate]: a root or below one. [RemoteOperationGuard.isReadOnlyPath] asks it, the
 * mount verbs refuse such a path with `read_only`, and [ReadOnlyTrashProvider] keeps it from the provider. Reading,
 * hydrating and copying out stay allowed (they resolve to the real item). With no view active every question answers no
 * without asking [topLevelNames].
 */
// Every question about the views is a method here, their one place.
@Suppress("TooManyFunctions")
class ViewNamespaces(
    specs: List<ViewSpec> = emptyList(),
    private val topLevelNames: () -> Collection<String> = { emptyList() },
    private val ignoreCase: Boolean = NameKey.platformFoldsCase,
    private val log: Logger = LoggerFactory.getLogger(ViewNamespaces::class.java),
) {
    private class Active(
        val spec: ViewSpec,
        val configuredName: String,
    )

    // One per kind (the first spec wins), in ViewKind order: the order in which names are taken.
    private val active: List<Active> =
        specs
            .distinctBy { it.kind }
            .sortedBy { it.kind.ordinal }
            .map { Active(it, configuredNameOf(it, log)) }

    private val byKind: Map<ViewKind, Active> = active.associateBy { it.spec.kind }

    // The roots worked out from the top-level names, with the generation of the names. A reader that finds an older
    // generation than [generation] waits for the lock, so no question is answered from the empty initial map or from
    // replaced names. [previous]: the root a kind had before its last move.
    private class Resolved(
        val generation: Long,
        val roots: Map<ViewKind, String>,
        val previous: Map<ViewKind, String> = emptyMap(),
    )

    @Volatile
    private var resolved: Resolved = Resolved(0, emptyMap())

    private val generation = AtomicLong(1)

    private val lock = Any()
    private val said: MutableSet<String> = ConcurrentHashMap.newKeySet()

    /** True when no view is active: nothing here then ever asks state.db. */
    fun isEmpty(): Boolean = active.isEmpty()

    /** The active kinds, in kind order. */
    fun kinds(): List<ViewKind> = active.map { it.spec.kind }

    /** The spec of the active [kind], or null when the profile does not show it. */
    fun spec(kind: ViewKind): ViewSpec? = byKind[kind]?.spec

    /** The name the profile asks for, or the kind's default when unset or not usable. */
    fun configuredName(kind: ViewKind): String? = byKind[kind]?.configuredName

    /**
     * The path of the root of [kind] ("/Recents"), null when the kind is not active. With [fresh] false the answer is the
     * root as last worked out (the configured name before that) without reading state.db, for a reply that must not wait
     * behind it (`daemon.status`).
     */
    fun rootPath(
        kind: ViewKind,
        fresh: Boolean = true,
    ): String? {
        val view = byKind[kind] ?: return null
        return if (fresh) currentRoots()[kind] else resolved.roots[kind] ?: "/${view.configuredName}"
    }

    /**
     * [kind]'s root before the move that put it where it is, null while it never moved in this daemon's lifetime:
     * `daemon.status` `previous_root_path`, so a client that was away pairs the view with its old placeholder. Read from
     * the roots as last worked out, without lock or state.db.
     */
    fun previousRootPath(kind: ViewKind): String? = resolved.previous[kind]

    /** The roots the profile shows, in kind order. */
    fun rootPaths(): List<Pair<ViewKind, String>> = currentRoots().entries.map { it.key to it.value }

    /** Where [path] lies in the views, or null when it is in none. The path is compared in NFC. */
    fun locate(path: String): ViewLocation? {
        if (active.isEmpty()) return null
        val p = PathNormalizer.nfc(path).trimEnd('/')
        if (p.isEmpty()) return null
        for ((kind, root) in currentRoots()) {
            if (p.length < root.length || !p.regionMatches(0, root, 0, root.length, ignoreCase)) continue
            if (p.length == root.length) return ViewLocation(kind, root, "")
            if (p[root.length] == '/') return ViewLocation(kind, root, p.substring(root.length + 1))
        }
        return null
    }

    /** True when [path] is a view's root or lies below one. */
    fun contains(path: String): Boolean = locate(path) != null

    /** True when [path] is the root of a view. */
    fun isRoot(path: String): Boolean = locate(path)?.isRoot == true

    /** The kind of the view [path] is in (a root or below), or null. */
    fun kindOf(path: String): ViewKind? = locate(path)?.kind

    /** True when [remoteId] is the key of a view root or of an entry in a view: no such id names a provider item. */
    fun holdsId(remoteId: String?): Boolean = remoteId != null && remoteId.startsWith(ROOT_KEY_PREFIX)

    /** The top-level names may have changed: the roots are worked out again on the next question. */
    fun invalidate() {
        generation.incrementAndGet()
    }

    private fun currentRoots(): Map<ViewKind, String> {
        if (active.isEmpty()) return emptyMap()
        val seen = resolved
        if (seen.generation == generation.get()) return seen.roots
        synchronized(lock) {
            // Read before the names are: a change that arrives meanwhile bumps it and is seen by the next question.
            val wanted = generation.get()
            val current = resolved
            if (current.generation == wanted) return current.roots
            val roots = resolveRoots()
            // A moved root records the path it had; a root that did not move keeps what an earlier move recorded.
            val previous =
                HashMap(current.previous).also { moved ->
                    for ((kind, root) in roots) current.roots[kind]?.takeIf { it != root }?.let { moved[kind] = it }
                }
            val worked = Resolved(wanted, roots, previous)
            resolved = worked
            return worked.roots
        }
    }

    // The first free name per active kind: live top-level items (the trash root's row among them) keep theirs, and a name
    // taken by an earlier view counts as taken.
    private fun resolveRoots(): Map<ViewKind, String> {
        val taken = HashSet<String>()
        topLevelNames().mapTo(taken) { NameKey.of(PathNormalizer.nfc(it), ignoreCase) }
        val resolved = LinkedHashMap<ViewKind, String>()
        for (view in active) {
            val name = RootNames.firstFree(view.configuredName, taken, ignoreCase)
            if (name != view.configuredName && said.add("${view.spec.kind}/$name")) {
                log.warn("A top-level item is already named '{}': the {} view is shown as '{}'", LogPath.of(view.configuredName), wireName(view.spec.kind), LogPath.of(name))
                log.debug("A top-level item is already named '{}': the {} view is shown as '{}'", view.configuredName, wireName(view.spec.kind), name)
            }
            taken.add(NameKey.of(name, ignoreCase))
            resolved[view.spec.kind] = "/$name"
        }
        return resolved
    }

    companion object {
        /** What every key of a view root and of an entry in a view starts with. */
        const val ROOT_KEY_PREFIX: String = FrozenNames.VIEW_NAMESPACE_PREFIX

        /** The views of a profile that shows none. */
        val NONE: ViewNamespaces = ViewNamespaces()

        /** The name of [kind] on the wire (`view`, the part of a root key, the stem of the profile keys). */
        fun wireName(kind: ViewKind): String =
            when (kind) {
                ViewKind.RECENTS -> "recents"
                ViewKind.FAVORITES -> "favorites"
                ViewKind.SHARED_BY_ME -> "shared"
                ViewKind.SHARED_WITH_ME -> "shared_with_me"
            }

        /** The kind named [wire] on the wire, or null. */
        fun kindOfWireName(wire: String): ViewKind? = ViewKind.entries.firstOrNull { wireName(it) == wire }

        /** The stable internal key of the root of [kind]: whatever the root is called. */
        fun rootKey(kind: ViewKind): String = ROOT_KEY_PREFIX + wireName(kind)

        /** The key of [realId]'s entry in the view [kind], never the bare id: a client must not see one id at two paths. */
        fun entryKey(
            kind: ViewKind,
            realId: String,
        ): String = rootKey(kind) + ":" + realId

        private fun configuredNameOf(
            spec: ViewSpec,
            log: Logger,
        ): String {
            val asked = spec.folderName ?: return defaultName(spec.kind)
            return RootNames.usable(asked)
                ?: defaultName(spec.kind).also {
                    log.warn("{}_folder_name '{}' is not a usable folder name; using '{}'", wireName(spec.kind), LogPath.of(asked), it)
                    log.debug("{}_folder_name '{}' is not a usable folder name; using '{}'", wireName(spec.kind), asked, it)
                }
        }

        /** The root's name when the profile sets none: the official English name. A client sets a localised one. */
        fun defaultName(kind: ViewKind): String =
            when (kind) {
                ViewKind.RECENTS -> "Recents"
                ViewKind.FAVORITES -> "Favorites"
                ViewKind.SHARED_BY_ME -> "Shared"
                ViewKind.SHARED_WITH_ME -> "Shared with me"
            }
    }
}
