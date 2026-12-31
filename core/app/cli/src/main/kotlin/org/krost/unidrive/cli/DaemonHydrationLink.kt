package org.krost.unidrive.cli

import org.krost.unidrive.hydration.ChangedRows
import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.hydration.HydrationImpl
import org.krost.unidrive.hydration.HydrationIpcHandler

/**
 * The one real cycle in the daemon's wiring: the [DaemonHost] is built first and the hydration layer over it
 * ([MountEngine.over]), but two of the host's hooks call into that layer (whether an upload of a path is queued or in flight,
 * and the events). The host takes them from this link, bound once, right after the hydration layer is built.
 *
 * Unbound (before that point, and always on a mirror daemon, which builds no hydration layer) no upload slot is held and an
 * event is dropped. No IPC request sees that state: the socket binds after every handler is registered.
 */
internal class DaemonHydrationLink {
    private class Bound(val hydration: HydrationImpl, val ipc: HydrationIpcHandler, val pins: MountPins?) {
        val changedRows = ChangedRows(hydration)
    }

    @Volatile private var bound: Bound? = null
    private val sending = Any()

    /** The bound hydration layer (the one the shutdown joins the uploads of), or null. */
    val hydration: HydrationImpl? get() = bound?.hydration

    /** The pin rules' daemon side (#1450), or null (unbound, or no state database). */
    val pins: MountPins? get() = bound?.pins

    fun bind(
        hydration: HydrationImpl,
        ipc: HydrationIpcHandler,
        pins: MountPins? = null,
    ) {
        check(bound == null) { "the hydration link is bound once" }
        bound = Bound(hydration, ipc, pins)
    }

    fun hasUploadSlot(path: String): Boolean = bound?.hydration?.hasUploadSlot(path) ?: false

    fun dispatchEvent(event: HydrationEvent) {
        val to = bound ?: return
        // #1723: read and sent under one lock, every event: no row goes out behind an event that knows a later one.
        synchronized(sending) { to.ipc.dispatchEvent(if (to.ipc.hasSubscribers()) to.changedRows.attachTo(event) else event) }
        // #1450: rows a pass or a write through the mount added or changed get the stored pin rules.
        to.pins?.onEvent(event)
    }
}
