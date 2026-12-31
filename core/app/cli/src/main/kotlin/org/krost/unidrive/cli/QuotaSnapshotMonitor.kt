package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.QuotaState
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.StateDatabase
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/** `quota.refresh` fetches only when the last attempt, failed or not, is this old. */
internal const val QUOTA_REFRESH_FLOOR_MS: Long = 30_000L

/** What `quota.refresh` answers: cached unless a fetch made or joined succeeded. */
internal data class QuotaRefreshRead(
    val snapshot: QuotaSnapshot?,
    val fromCache: Boolean,
)

// null = nothing fetched yet.
internal data class QuotaSnapshot(
    val usedBytes: Long? = null,
    val totalBytes: Long? = null,
    val remainingBytes: Long? = null,
    val fetchedAtMs: Long? = null,
    val stale: Boolean = true,
    val error: String? = null,
)

/** ≥95 % of total used; anything without a usable total is not. A refusal reconciles to full. */
internal fun quotaSnapshotNearFull(snapshot: QuotaSnapshot?): Boolean {
    val used = snapshot?.usedBytes ?: return false
    val total = snapshot.totalBytes ?: return false
    if (total <= 0) return false
    return used * 20 >= total * 19 // 19/20 = 0.95, exact over integers
}

/**
 * The `quota` of daemon.status: seeded from state.db, refreshed single-flight off the request path (no client
 * asking, no provider call) and written through the daemon's database.
 */
internal class QuotaSnapshotMonitor(
    // ms; 0 = cache only, never refresh.
    private val quotaRefreshMs: Long,
    // The daemon's instance (null before built and after closed), never closed here: a second one would refresh the
    // same token and escape throttling and metrics.
    private val provider: () -> CloudProvider?,
    // Read at every use: it opens and closes with the daemon's lifecycle.
    private val db: () -> StateDatabase?,
    // Clock of instants, TTL and floor.
    private val clock: () -> Long = System::currentTimeMillis,
) {
    private val log = LoggerFactory.getLogger(QuotaSnapshotMonitor::class.java)

    @Volatile
    var quotaSnapshot: QuotaSnapshot? = null
        private set

    // The fetch in flight from any path; completes with its success. Single-flight; quota.refresh joins it.
    private val inFlight = AtomicReference<CompletableDeferred<Boolean>?>(null)

    // When the last fetch ended, failed or not: the floor counts from here (owner decision: a failing provider is
    // asked at most once per floor too). Seeds, reconciles and cancelled fetches do not count.
    @Volatile
    private var lastFetchAtMs: Long? = null

    private fun claimFetch(): CompletableDeferred<Boolean>? = CompletableDeferred<Boolean>().takeIf { inFlight.compareAndSet(null, it) }

    private fun releaseFetch(
        fetch: CompletableDeferred<Boolean>,
        ok: Boolean,
    ) {
        inFlight.compareAndSet(fetch, null)
        fetch.complete(ok)
    }

    // Warned for the current ≥95 % crossing.
    private val nearFullWarned = AtomicBoolean(false)

    // The scanner's manual batch can hold its transaction for a whole pass: a refresh finding it open leaves the
    // values here; the next refresh or the shutdown writes them unless newer ones replaced them.
    private val unpersistedQuota = AtomicReference<Map<String, String>?>(null)

    /** From the tuple `quota` persists. */
    fun seedFromCache(db: StateDatabase) {
        val cached = QuotaState(db)
        val used = cached.used ?: return
        val total = cached.total ?: return
        val remaining = cached.remaining
        val fetchedAt = cached.fetchedAt ?: return
        val age = clock() - fetchedAt.toEpochMilli()
        val snapshot = QuotaSnapshot(
            usedBytes = used,
            totalBytes = total,
            remainingBytes = remaining,
            fetchedAtMs = fetchedAt.toEpochMilli(),
            stale = quotaRefreshMs <= 0 || age >= quotaRefreshMs,
            error = null,
        )
        quotaSnapshot = snapshot
        noteNearFull(snapshot)
    }

    /** One WARN per ≥95 % crossing, from every snapshot taken. */
    private fun noteNearFull(snapshot: QuotaSnapshot?) {
        if (!quotaSnapshotNearFull(snapshot)) {
            nearFullWarned.set(false)
            return
        }
        if (nearFullWarned.compareAndSet(false, true)) {
            log.warn(
                "cloud storage is at or above 95% of its quota ({} of {} bytes in use); uploads will be held when the drive is full",
                snapshot!!.usedBytes,
                snapshot.totalBytes,
            )
        }
    }

    /**
     * A fetch when a client asks, the TTL expired and the facility is on; never blocks the reply. A [quotaHold]
     * fetches without a client and while paused, so the hold can release.
     */
    fun maybeTriggerQuotaRefresh(
        clientCount: Int,
        scope: kotlinx.coroutines.CoroutineScope,
        // Paused: no fetch, but still marked stale after the TTL.
        paused: Boolean = false,
        quotaHold: Boolean = false,
    ) {
        if (quotaRefreshMs <= 0) return
        if (clientCount <= 0 && !quotaHold) return
        val snap = quotaSnapshot
        val expired = snap == null || snap.fetchedAtMs == null ||
            clock() - snap.fetchedAtMs >= quotaRefreshMs
        if (snap != null && !expired && !snap.stale) return
        if (snap?.stale == false && expired && inFlight.get() == null) {
            // Stale at once, not only when the refetch lands.
            quotaSnapshot = snap.copy(stale = true)
        }
        if (paused && !quotaHold) return
        val fetch = claimFetch() ?: return
        launchFetch(scope, fetch) { provider() }
    }

    // Releases the claim also when cancelled before it starts.
    private fun launchFetch(
        scope: CoroutineScope,
        fetch: CompletableDeferred<Boolean>,
        fetchProvider: () -> CloudProvider?,
    ): Job {
        var ok = false
        val job =
            scope.launch {
                try {
                    retryQuotaPersist(db())
                    ok = fetchProvider()?.let { fetchFrom(it) } ?: false
                } catch (e: kotlinx.coroutines.CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(log, "quota refresh crashed: {}: {}", e.nameAndStatus(), LogPath.atDebug(e.message))
                } finally {
                    releaseFetch(fetch, ok)
                }
            }
        job.invokeOnCompletion { releaseFetch(fetch, false) }
        return job
    }

    private val insideFloor: Boolean
        get() = lastFetchAtMs?.let { clock() - it < QUOTA_REFRESH_FLOOR_MS } == true

    // A fetch may have ended between the floor check and the claim: release it. null when released.
    private fun startOwnFetch(
        scope: CoroutineScope,
        own: CompletableDeferred<Boolean>,
        provider: CloudProvider,
    ): CompletableDeferred<Boolean>? {
        if (insideFloor) {
            releaseFetch(own, false)
            return null
        }
        launchFetch(scope, own) { provider }
        return own
    }

    /**
     * `quota.refresh`: inside the floor it answers the snapshot (stale with the error after a failure), else
     * fetches on [scope], so a caller hanging up does not cancel it, or joins the fetch in flight. With the
     * facility off or no provider yet it answers the cache. Pause-immune.
     */
    suspend fun refreshOnDemand(scope: CoroutineScope): QuotaRefreshRead {
        val cached = QuotaRefreshRead(quotaSnapshot, fromCache = true)
        if (quotaRefreshMs <= 0) return cached
        if (insideFloor) return cached
        val provider = provider() ?: return cached
        val claimed = claimFetch()
        val fetch =
            when {
                claimed != null -> startOwnFetch(scope, claimed, provider) ?: return QuotaRefreshRead(quotaSnapshot, fromCache = true)
                else -> inFlight.get() ?: return cached
            }
        val ok = fetch.await()
        return QuotaRefreshRead(quotaSnapshot, fromCache = !ok)
    }

    /** The hold's fetch, past the TTL. Without a provider the snapshot stays, so only a fresh fetch releases. */
    suspend fun refreshForQuotaHold(provider: CloudProvider?): QuotaSnapshot? {
        provider ?: return quotaSnapshot
        val fetch = claimFetch() ?: return quotaSnapshot
        var ok = false
        try {
            retryQuotaPersist(db())
            ok = fetchFrom(provider)
            return quotaSnapshot
        } finally {
            releaseFetch(fetch, ok)
        }
    }

    /**
     * A remote-space refusal is ground truth while the usage endpoint may under-report (84 % on a full drive):
     * marks the snapshot full and persists it. false without a known total.
     */
    fun markFullFromRefusal(nowMs: Long = clock()): Boolean {
        val total = quotaSnapshot?.totalBytes ?: return false
        val snapshot =
            QuotaSnapshot(
                usedBytes = total,
                totalBytes = total,
                remainingBytes = 0,
                fetchedAtMs = nowMs,
                stale = false,
                error = null,
            )
        quotaSnapshot = snapshot
        persistQuotaSnapshot(db(), snapshot)
        noteNearFull(snapshot)
        return true
    }

    /**
     * Never signs in: [CloudProvider.checkCredentials] refuses, where [CloudProvider.signIn] would open a browser
     * on the daemon host. A failure keeps the last values with its reason; cancellation propagates.
     */
    suspend fun refreshQuotaSnapshotWith(provider: CloudProvider): QuotaSnapshot? {
        fetchFrom(provider)
        return quotaSnapshot
    }

    // true on success; either way it starts the floor.
    private suspend fun fetchFrom(provider: CloudProvider): Boolean {
        try {
            provider.checkCredentials()
            val quota = provider.quota()
            val now = clock()
            val snapshot =
                QuotaSnapshot(
                    usedBytes = quota.used,
                    totalBytes = quota.total,
                    remainingBytes = quota.remaining,
                    fetchedAtMs = now,
                    stale = false,
                    error = null,
                )
            quotaSnapshot = snapshot
            lastFetchAtMs = now
            persistQuotaSnapshot(db(), snapshot)
            noteNearFull(snapshot)
            return true
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: Exception) {
            // Keep the last values, flagged stale.
            quotaSnapshot = (quotaSnapshot ?: QuotaSnapshot()).copy(
                stale = true,
                error = "${e.javaClass.simpleName}: ${e.message ?: "quota fetch failed"}",
            )
            lastFetchAtMs = clock()
            LogPath.warn(log, "quota refresh failed; serving the last snapshot flagged stale: {}: {}", e.nameAndStatus(), LogPath.atDebug(e.message))
            return false
        }
    }

    // Through the daemon's database: a second StateDatabase ran schema writes and met the merge's write lock.
    fun persistQuotaSnapshot(
        db: StateDatabase?,
        snap: QuotaSnapshot,
    ) {
        db ?: return
        val values =
            QuotaState.cacheValues(
                usedBytes = snap.usedBytes,
                totalBytes = snap.totalBytes,
                remainingBytes = snap.remainingBytes,
                fetchedAtMs = snap.fetchedAtMs,
            ) ?: return
        unpersistedQuota.set(values)
        retryQuotaPersist(db)
    }

    fun retryQuotaPersist(db: StateDatabase?) {
        db ?: return
        val values = unpersistedQuota.get() ?: return
        if (runCatching { db.trySetSyncStatesWhenIdle(values) }.getOrDefault(true)) unpersistedQuota.compareAndSet(values, null)
    }
}

/**
 * Unknowns are null, never zero; a failed fetch keeps the values with `stale=true` and the error. `near_full`
 * is present only at or above 95 %.
 */
internal fun quotaStatusJson(snapshot: QuotaSnapshot?): JsonObject {
    val snap = snapshot ?: QuotaSnapshot()
    return buildJsonObject {
        put("used_bytes", snap.usedBytes)
        put("total_bytes", snap.totalBytes)
        put("fetched_at_ms", snap.fetchedAtMs)
        put("stale", snap.stale)
        put("error", snap.error)
        if (quotaSnapshotNearFull(snapshot)) put("near_full", true)
    }
}
