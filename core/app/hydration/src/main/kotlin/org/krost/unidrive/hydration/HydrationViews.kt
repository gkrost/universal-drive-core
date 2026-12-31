package org.krost.unidrive.hydration

import org.krost.unidrive.engine.ViewEntry
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.engine.ViewResolution
import org.krost.unidrive.engine.ViewStatus
import org.krost.unidrive.sync.model.SyncEntry

/**
 * The hydration verbs' side of the read-only views (virtual top-level folders such as `Recents`): listing them and
 * resolving a view path to the real item. Write verbs need nothing here, since [MountEngine.isReadOnlyPath] refuses a
 * view path first. A read of a view entry runs on the real path, so cache, budget, pause and events are the real
 * item's. Nothing is written.
 */
internal class HydrationViews(
    private val mount: MountEngine,
    // Stable for the daemon's life, so listings do not flicker.
    private val rootMtimeMs: Long = System.currentTimeMillis(),
) {
    /** What a read verb's path stands for. */
    sealed interface ReadTarget {
        /** The path itself, or the real item behind a view entry. */
        data class Real(
            val path: String,
        ) : ReadTarget

        /** A view's root, or a name it does not list. */
        data object Missing : ReadTarget
    }

    private val namespaces: ViewNamespaces get() = mount.viewNamespaces

    /** As a read verb runs it. */
    suspend fun readTarget(path: String): ReadTarget {
        if (namespaces.locate(path) == null) return ReadTarget.Real(path)
        val directory = mount.views ?: return ReadTarget.Missing
        return when (val resolved = directory.resolve(path)) {
            is ViewResolution.Entry -> ReadTarget.Real(resolved.entry.realPath)
            is ViewResolution.Below -> ReadTarget.Real(resolved.realPath)
            is ViewResolution.Root, ViewResolution.NotFound -> ReadTarget.Missing
        }
    }

    /**
     * The entries of [prefix] when it lies in a view, else null. The view's root may wait for the first fill; below it
     * a folder alias lists the real folder's children under the alias prefix. [entryOf] makes a real row's wire entry.
     */
    suspend fun listing(
        prefix: String,
        entryOf: (SyncEntry) -> ListResult.Entry,
    ): List<ListResult.Entry>? {
        val at = namespaces.locate(prefix) ?: return null
        val directory = mount.views ?: return emptyList()
        if (at.isRoot) return directory.list(at.kind).entries.map { it.listed(entryOf) }
        val children = directory.childrenBelow(directory.resolve(prefix)) ?: return emptyList()
        val kind = at.kind
        return children.map { (aliasPath, row) ->
            entryOf(row).copy(
                path = aliasPath,
                remoteId = ViewNamespaces.entryKey(kind, row.remoteId ?: row.path),
                readOnly = true,
                trashRoot = false,
                view = ViewNamespaces.wireName(kind),
                viewTarget = row.path,
            )
        }
    }

    /**
     * The entry of [path] as the view lists it, or null when the views hold no row for it (then answered from the rows).
     * Reads only the cache: no provider call, fill or refresh. [rowOf] reads a row below a folder alias.
     */
    suspend fun stat(
        path: String,
        entryOf: (SyncEntry) -> ListResult.Entry,
        rowOf: suspend (String) -> SyncEntry?,
    ): ListResult.Entry? {
        val at = namespaces.locate(path) ?: return null
        val directory = mount.views ?: return null
        return when (val resolved = directory.resolveCached(path) ?: return null) {
            is ViewResolution.Entry -> resolved.entry.listed(entryOf)
            is ViewResolution.Below ->
                rowOf(resolved.realPath)?.let { row ->
                    entryOf(row).copy(
                        path = resolved.aliasPath,
                        remoteId = ViewNamespaces.entryKey(at.kind, row.remoteId ?: row.path),
                        readOnly = true,
                        trashRoot = false,
                        view = ViewNamespaces.wireName(at.kind),
                        viewTarget = row.path,
                    )
                }
            is ViewResolution.Root, ViewResolution.NotFound -> null
        }
    }

    /**
     * Every view's root, for the top-level listing, recomputed from the current top-level rows so a real folder of the
     * same name is seen. Never waits for the provider.
     */
    fun rootEntries(): List<ListResult.Entry> {
        if (namespaces.isEmpty()) return emptyList()
        namespaces.invalidate()
        return namespaces.rootPaths().map { (kind, root) ->
            ListResult.Entry(
                path = root,
                size = 0,
                mtimeEpochMillis = rootMtimeMs,
                isHydrated = false,
                isFolder = true,
                remoteId = ViewNamespaces.rootKey(kind),
                readOnly = true,
                view = ViewNamespaces.wireName(kind),
            )
        }
    }

    /**
     * One page of view [kind], or null without such a view. Entries are real rows with their own paths, since a page may
     * reach past the folder's list.
     */
    suspend fun page(
        kind: String,
        offset: Int,
        limit: Int,
        entryOf: (SyncEntry) -> ListResult.Entry,
    ): ViewPageResult.Ok? {
        val viewKind = ViewNamespaces.kindOfWireName(kind)?.takeIf { it in namespaces.kinds() } ?: return null
        val directory = mount.views ?: return null
        val listed = directory.page(viewKind, offset, limit)
        val page = listed.page
        return ViewPageResult.Ok(
            kind = kind,
            offset = offset,
            entries = listed.rows.map(entryOf),
            skipped = listed.skipped,
            nextOffset = if (page.end) null else offset + limit,
            state = page.state.wire,
            asOfMs = page.asOfMs,
        )
    }

    /** For `daemon.status`. */
    fun status(): List<ViewStatus> = mount.views?.status() ?: emptyList()

    // The view's path and key, the real item's attributes and location.
    private fun ViewEntry.listed(entryOf: (SyncEntry) -> ListResult.Entry): ListResult.Entry {
        val real = entryOf(row)
        val root = mount.viewNamespaces.rootPath(kind) ?: return real
        return real.copy(
            path = "$root/$name",
            remoteId = ViewNamespaces.entryKey(kind, ref.id),
            readOnly = true,
            view = ViewNamespaces.wireName(kind),
            viewTarget = row.path,
        )
    }
}
