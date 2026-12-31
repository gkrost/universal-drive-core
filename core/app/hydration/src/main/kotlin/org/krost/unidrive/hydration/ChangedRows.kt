package org.krost.unidrive.hydration

import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory

/**
 * #1723: the rows a `view.invalidated` carries, so that a client need not list a folder again for one changed file.
 *
 * The rows are read when the event is sent, after the commit it speaks of, and through the entry `hydration.stat` answers.
 * The caller reads and sends under one lock: of two events that name a path the later one then holds the later row.
 *
 * Nothing is read for an event past [PATH_CAP], and one whose rows pass [BYTE_CAP] is sent without them: the replay ring keeps
 * the line of the last 1024 events. A path stays without an answer, for the client to list again as before, where its own
 * row would not tell the whole change ([listAgain]).
 */
class ChangedRows(
    private val hydration: HydrationImpl,
) {
    private val log = LoggerFactory.getLogger(ChangedRows::class.java)

    /** [event] with the rows of its paths, or [event] itself where it carries none. Never throws for a failed read. */
    @Suppress("TooGenericExceptionCaught") // whatever a read throws, the event without rows is still right
    fun attachTo(event: HydrationEvent): HydrationEvent {
        if (event !is HydrationEvent.ViewInvalidated || event.full || event.paths.size > PATH_CAP) return event
        return try {
            withRows(event)
        } catch (e: Exception) {
            log.debug("view.invalidated sent without its rows: {}", e.message)
            event
        }
    }

    private fun withRows(event: HydrationEvent.ViewInvalidated): HydrationEvent {
        // Until a first enumeration has completed `hydration.list` may ask the provider: state.db does not say what it answers.
        if (CursorState(hydration.stateDb).deltaCursor.isNullOrEmpty()) return event
        val found = hydration.stateDb.getEntriesByPaths(event.paths)
        // A renamed folder is named alone, without the rows it took along.
        val movedFolders = event.moved.filter { found[it.to]?.isFolder == true }.flatMapTo(HashSet()) { listOf(it.from, it.to) }
        val answered = event.paths.filterNot { it in movedFolders || listAgain(it, found[it], event.namesRows) }
        val rows = answered.mapNotNull { path -> found[path]?.let(hydration::statEntryOf) }
        val gone = answered.filter { it !in found }
        val carrying = event.copy(rows = rows, gone = gone)
        return if (wireBytes(carrying) - wireBytes(event) > BYTE_CAP) event else carrying
    }

    private fun wireBytes(event: HydrationEvent): Int = serialiseHydrationEvent(event).encodeToByteArray().size

    private fun listAgain(
        path: String,
        row: SyncEntry?,
        namesRows: Boolean,
    ): Boolean = path.trimEnd('/').isEmpty() || (row?.isFolder == true && !namesRows) || touchesView(path)

    // A view holds no rows, and a top-level item that takes or frees the name of a view's root moves that root.
    private fun touchesView(path: String): Boolean {
        val views = hydration.mount.viewNamespaces
        if (views.isEmpty()) return false
        if (views.contains(path)) return true
        val name = PathNormalizer.nfc(path).removePrefix("/")
        return '/' !in name && views.kinds().any { kind -> name.startsWith(views.configuredName(kind).orEmpty(), ignoreCase = true) }
    }

    companion object {
        /** The most paths an event names and still carries rows. */
        const val PATH_CAP = 50

        /** The most bytes the rows and the gone paths add to the line of one event. */
        const val BYTE_CAP = 16 * 1024
    }
}
