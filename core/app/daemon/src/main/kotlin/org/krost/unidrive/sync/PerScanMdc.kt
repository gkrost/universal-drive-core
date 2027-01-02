package org.krost.unidrive.sync

import kotlinx.coroutines.slf4j.MDCContext
import org.slf4j.MDC
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * Marker asking for a per-scan [MDCContext] so `scan` survives coroutine suspensions without
 * carrying [MDCContext] on every daemon coroutine.
 */
object PerScanMdc : AbstractCoroutineContextElement(Key) {
    object Key : CoroutineContext.Key<PerScanMdc>

    // Public because `SyncEngine` in `:app:sync` calls it.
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
