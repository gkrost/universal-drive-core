package org.krost.unidrive.cli

import org.krost.unidrive.engine.EnumerationEntryPoint
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.ignore.UploadIgnore
import java.nio.file.Path

// #265 E4: what a daemon hangs its verbs off: an EngineCoreHost on a mount profile, a SyncEngine on a mirror profile.
internal class DaemonHost(
    val mountHost: MountHost,
    val enumeration: EnumerationEntryPoint,
    val uploadIgnore: UploadIgnore?,
    val mirror: MirrorRefresh?, // null on a mount
)

// What refresh.run needs of a mirror profile: its reconcile, and the cache layout a reset asks for unsynced edits.
class MirrorRefresh(
    val cachePathOf: (path: String) -> Path,
    val syncOnce: suspend (skipTransfers: Boolean, skipRemoteGather: Boolean) -> Unit,
)

internal fun SyncEngine.mirrorRefresh(): MirrorRefresh =
    MirrorRefresh(this::resolveCachePath) { skipTransfers, skipRemoteGather ->
        syncOnce(skipTransfers = skipTransfers, skipRemoteGather = skipRemoteGather)
    }

// Not through the HydrationImpl flow, on purpose: the event originates outside the per-path hydration lifecycle.
internal fun viewInvalidationSink(
    viewNamespaces: ViewNamespaces,
    link: DaemonHydrationLink,
): (changedPaths: Set<String>, full: Boolean, moved: List<RemoteGather.RemoteMerge.Move>) -> Unit =
    { changedPaths, full, moved ->
        // A pass changed rows: the top level may hold a folder with the name of a view's root now.
        viewNamespaces.invalidate()
        val event =
            if (full || changedPaths.size > HydrationEvent.VIEW_INVALIDATED_PATH_CAP) {
                HydrationEvent.ViewInvalidated(paths = emptyList(), full = true)
            } else {
                // archive#595: the renames ride along as an additive hint; a consumer
                // that ignores them still sees both ends in `paths`.
                HydrationEvent.ViewInvalidated(
                    paths = changedPaths.toList(),
                    moved = moved.map { HydrationEvent.ViewInvalidated.Moved(it.from, it.to) },
                    // A folder named alone may stand for what it holds (MountEngine's folderFilled and folderChanged).
                    namesRows = changedPaths.size > 1,
                )
            }
        link.dispatchEvent(event)
    }
