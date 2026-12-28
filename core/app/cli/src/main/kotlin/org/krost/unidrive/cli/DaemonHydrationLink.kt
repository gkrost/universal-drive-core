package org.krost.unidrive.cli

import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.hydration.HydrationImpl
import org.krost.unidrive.hydration.HydrationIpcHandler

// Moved out of [DaemonRuntime] unchanged (gkrost/unidrive-cli#534: the size ratchet); it was DaemonHydrationLink.
/**
 * The one real cycle in the daemon's wiring, made explicit: the [DaemonHost] is built first and the
 * hydration layer over it ([MountEngine.over]), but two of the host's hooks call into that layer
 * (whether an upload of a path is queued or in flight, and the view.invalidated fan-out). The host
 * takes them from this link, which is bound once, right after the hydration layer is built.
 *
 * Unbound (before that point, and always on a mirror daemon, which builds no hydration layer): no
 * upload slot is held, and a view invalidation has no subscriber to reach, so it is dropped. No IPC
 * request sees the unbound state: the socket binds after every handler is registered.
 */
internal class DaemonHydrationLink {
    private class Bound(val hydration: HydrationImpl, val ipc: HydrationIpcHandler, val pins: MountPins?)

    @Volatile private var bound: Bound? = null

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
        bound?.ipc?.dispatchEvent(event)
        // #1450: rows a pass added or changed get the stored pin rules (a pin is eager on rows that arrive later too).
        bound?.pins?.onEvent(event)
    }
}
