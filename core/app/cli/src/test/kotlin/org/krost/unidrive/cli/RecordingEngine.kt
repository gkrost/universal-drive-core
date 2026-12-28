package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.SyncReason
import java.nio.file.Files
import java.nio.file.Path
import org.krost.unidrive.testing.TestScratch

/**
 * Test double for the RPC-handler routing/encoding tests. Subclasses the
 * (open) [SyncEngine] with throwaway in-temp deps and overrides the two
 * entry points the daemon RPC layer routes between, recording which one ran.
 * The heavyweight base constructor is satisfied with a never-touched stub
 * provider + a real temp StateDatabase; no engine internals run.
 */
class RecordingEngine(
    @Volatile var enumerateResult: EnumerateResult = EnumerateResult(ok = true),
    private val gate: CompletableDeferred<Unit>? = null,
    private val enumerateFailure: Throwable? = null,
    // The hydration cache stays inside the temp directory: resolveCachePath is public and the
    // refresh reset asks it about every row it might keep.
    cacheRoot: Path = TestScratch.directory("ud-recording-cache"),
) : SyncEngine(
        provider = NoopProvider,
        db = freshDb(),
        syncRoot = TestScratch.directory("ud-recording-root"),
        cacheRoot = cacheRoot,
    ) {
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

    override suspend fun syncOnce(
        dryRun: Boolean,
        forceDelete: Boolean,
        reason: SyncReason,
        skipTransfers: Boolean,
        skipRemoteGather: Boolean,
    ) {
        syncOnceCalled = true
        lastReset = null
        lastSyncOnceFlags = skipTransfers to skipRemoteGather
        entered.complete(Unit)
        gate?.await()
    }

    companion object {
        private fun freshDb(): StateDatabase {
            val dir = TestScratch.directory("ud-recording-db")
            return StateDatabase(dir.resolve("state.db")).also { it.initialize() }
        }
    }

    private object NoopProvider : CloudProvider {
        override val id = "noop"
        override val displayName = "Noop"
        override var isAuthenticated = true

        override fun capabilities() = emptySet<org.krost.unidrive.Capability>()

        override suspend fun authenticate() {}

        override suspend fun listChildren(path: String) = emptyList<CloudItem>()

        override suspend fun getMetadata(path: String): CloudItem = error("noop")

        override suspend fun download(remotePath: String, destination: Path): Long = error("noop")

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("noop")

        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("noop")

        override suspend fun createFolder(path: String): CloudItem = error("noop")

        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("noop")

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((Int) -> Unit)?,
            scanContext: org.krost.unidrive.ScanContext?,
        ): DeltaPage = DeltaPage(emptyList(), "x", false)

        override suspend fun quota() = QuotaInfo(0, 0, 0)
    }
}
