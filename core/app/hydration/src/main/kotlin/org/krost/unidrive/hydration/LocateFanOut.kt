package org.krost.unidrive.hydration

import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit

/**
 * By-id asks one `hydration.locate` keeps in flight: one after another, [HydrationIpcHandler.LOCATE_MAX_IDS] ids took
 * as many round trips end to end.
 */
internal const val LOCATE_PARALLELISM = 8

/**
 * [transform] of every element, at most [parallelism] at once, results in order. The first failure cancels the rest.
 */
internal suspend fun <T, R> List<T>.mapBounded(
    parallelism: Int,
    transform: suspend (T) -> R,
): List<R> {
    val permits = Semaphore(parallelism)
    return coroutineScope { map { async { permits.withPermit { transform(it) } } }.awaitAll() }
}
