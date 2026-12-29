package org.krost.unidrive.sync

import kotlinx.coroutines.slf4j.MDCContext
import org.slf4j.MDC
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * gkrost/unidrive-cli#1121: a daemon's `build` and `profile` are logback context properties, so its coroutines carry no
 * [MDCContext] (it copied the MDC on every resume). The `scan` id changes, and a thread's MDC does not follow a coroutine
 * across a suspension, so a scan of a daemon runs in an [MDCContext] of its own for its duration. A coroutine that
 * carries this marker asks for that; `unidrive sync` does not (UD-254a dropped the copy there for its cost).
 */
object PerScanMdc : AbstractCoroutineContextElement(Key) {
    object Key : CoroutineContext.Key<PerScanMdc>

    /** The [MDCContext] to run a scan of [scanId] in: the carried one with the id added, or the thread's MDC for a daemon; null when neither applies. Public, not internal: `SyncEngine` in `:app:sync` calls it. */
    fun scanContext(
        context: CoroutineContext,
        scanId: String,
    ): MDCContext? {
        val carried = context[MDCContext]
        if (carried == null && context[Key] == null) return null
        val base = carried?.contextMap ?: MDC.getCopyOfContextMap()
        return MDCContext(base.orEmpty() + ("scan" to scanId))
    }
}
