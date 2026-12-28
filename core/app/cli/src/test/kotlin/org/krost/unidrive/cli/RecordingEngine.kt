package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.engine.EnumerationEntryPoint
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.HydrationCacheLayout
import java.nio.file.Path
import org.krost.unidrive.testing.TestScratch

/**
 * Test double for the RPC-handler routing/encoding tests: a fake [EnumerationEntryPoint] that records its calls, and
 * the [mirror] arm of `refresh.run` over the same record, so a test sees which of the two entry points the daemon RPC
 * layer routed to. No engine is built.
 */
class RecordingEngine(
    @Volatile var enumerateResult: EnumerateResult = EnumerateResult(ok = true),
    private val gate: CompletableDeferred<Unit>? = null,
    private val enumerateFailure: Throwable? = null,
    // The hydration cache stays inside the temp directory: the refresh reset asks resolveCachePath about every row it
    // might keep.
    private val cacheRoot: Path = TestScratch.directory("ud-recording-cache"),
) : EnumerationEntryPoint {
    @Volatile var enumerateCalled = false
    @Volatile var syncOnceCalled = false
    @Volatile var lastReset: Boolean? = null

    // archive#560 U1: the flags the last syncOnce ran with, (skipTransfers, skipRemoteGather).
    @Volatile var lastSyncOnceFlags: Pair<Boolean, Boolean>? = null
    val enumerateCount = java.util.concurrent.atomic.AtomicInteger(0)

    /**
     * Completed on entry to a gated entry point, before it suspends on the gate: a test awaits this (bounded)
     * to know the launched worker is actually inside the engine, instead of yielding its own event loop and
     * hoping — a worker on another dispatcher never runs because of a yield.
     */
    val entered: CompletableDeferred<Unit> = CompletableDeferred()

    // gkrost/unidrive-cli#442: the pass a skipped enumeration met; null = none runs.
    @Volatile var runningPass: CompletableDeferred<EnumerateResult>? = null

    /** What a mirror profile's handler gets beside this entry point. */
    val mirror: MirrorRefresh = MirrorRefresh(::resolveCachePath, ::syncOnce)

    fun resolveCachePath(path: String): Path = CachePaths.resolveInside(HydrationCacheLayout.hydrationCacheRoot(cacheRoot, ""), path)

    override suspend fun enumerateOrJoin(reset: Boolean): EnumerateResult {
        val result = enumerateRemoteIntoState(reset)
        return if (result.skipped) runningPass?.await() ?: result else result
    }

    override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult {
        enumerateCalled = true
        enumerateCount.incrementAndGet()
        lastReset = reset
        entered.complete(Unit)
        gate?.await()
        enumerateFailure?.let { throw it }
        return enumerateResult
    }

    private suspend fun syncOnce(
        skipTransfers: Boolean,
        skipRemoteGather: Boolean,
    ) {
        syncOnceCalled = true
        lastReset = null
        lastSyncOnceFlags = skipTransfers to skipRemoteGather
        entered.complete(Unit)
        gate?.await()
    }
}
