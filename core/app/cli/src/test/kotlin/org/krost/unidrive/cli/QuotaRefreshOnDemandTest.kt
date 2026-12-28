package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialProof
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * #1319: the on-demand quota read behind `quota.refresh`. It fetches now unless the last fetch attempt, failed or not, is
 * younger than the floor ([QUOTA_REFRESH_FLOOR_MS]); concurrent reads share one fetch; a fetched value is the snapshot `daemon.status`
 * serves; a failed fetch answers the cached values flagged stale with the error named. All on an injected clock.
 */
class QuotaRefreshOnDemandTest {
    private class Provider : CloudProvider {
        override val id = "fake-quota"
        override val displayName = "Fake (on-demand quota test)"
        override var isAuthenticated = true
        val quotaCalls = AtomicInteger()

        // Set by a test to hold every fetch until it completes.
        @Volatile var gate: CompletableDeferred<Unit>? = null

        // Set by a test to make the next fetches fail.
        @Volatile var failure: Exception? = null

        @Volatile var used = 3L

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun checkCredentials(): CredentialProof = CredentialProof("Tester")

        override suspend fun quota(): QuotaInfo {
            quotaCalls.incrementAndGet()
            gate?.await()
            failure?.let { throw it }
            return QuotaInfo(total = 10, used = used, remaining = 10 - used)
        }

        override suspend fun authenticate() {}
        override suspend fun listChildren(path: String): List<CloudItem> = error("not used")
        override suspend fun getMetadata(path: String): CloudItem = error("not used")
        override suspend fun download(remotePath: String, destination: Path): Long = error("not used")
        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")
        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("not used")
        override suspend fun createFolder(path: String): CloudItem = error("not used")
        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")
        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: ScanContext?): DeltaPage = error("not used")
    }

    private val now = AtomicLong(1_800_000_000_000L)
    private val provider = Provider()

    private fun monitor(
        quotaRefreshMs: Long = 15 * 60_000L,
        provider: CloudProvider? = this.provider,
    ) = QuotaSnapshotMonitor(quotaRefreshMs = quotaRefreshMs, provider = { provider }, db = { null }, clock = { now.get() })

    @Test
    fun two_reads_10_s_apart_fetch_once() =
        runBlocking {
            val monitor = monitor()
            val first = monitor.refreshOnDemand(this)
            now.addAndGet(10_000)
            provider.used = 5
            val second = monitor.refreshOnDemand(this)

            assertEquals(1, provider.quotaCalls.get(), "the second read is inside the floor")
            assertEquals(false, first.fromCache)
            assertEquals(true, second.fromCache)
            assertEquals(3L, second.snapshot?.usedBytes, "inside the floor the read answers the snapshot")
            assertEquals(1_800_000_000_000L, second.snapshot?.fetchedAtMs)
        }

    @Test
    fun two_reads_31_s_apart_fetch_twice() =
        runBlocking {
            val monitor = monitor()
            monitor.refreshOnDemand(this)
            now.addAndGet(31_000)
            provider.used = 5
            val second = monitor.refreshOnDemand(this)

            assertEquals(2, provider.quotaCalls.get(), "past the floor the read fetches again")
            assertEquals(false, second.fromCache)
            assertEquals(5L, second.snapshot?.usedBytes)
            assertEquals(1_800_000_031_000L, second.snapshot?.fetchedAtMs)
        }

    @Test
    fun the_floor_is_30_s() = assertEquals(30_000L, QUOTA_REFRESH_FLOOR_MS)

    @Test
    fun concurrent_reads_share_one_fetch() =
        runBlocking {
            val monitor = monitor()
            val gate = CompletableDeferred<Unit>().also { provider.gate = it }
            val reads =
                coroutineScope {
                    val all = List(5) { async { monitor.refreshOnDemand(this@runBlocking) } }
                    withTimeout(5_000) { while (provider.quotaCalls.get() == 0) delay(5) }
                    // Every read is now waiting; none may have started a fetch of its own.
                    delay(50)
                    gate.complete(Unit)
                    all.awaitAll()
                }

            assertEquals(1, provider.quotaCalls.get(), "one fetch for five concurrent reads")
            assertTrue(reads.all { !it.fromCache }, "each read answers the fetched value: $reads")
            assertTrue(reads.all { it.snapshot?.usedBytes == 3L })
        }

    @Test
    fun a_read_joins_a_fetch_a_status_request_started() =
        runBlocking {
            val monitor = monitor()
            val gate = CompletableDeferred<Unit>().also { provider.gate = it }
            monitor.maybeTriggerQuotaRefresh(clientCount = 1, scope = this)
            withTimeout(5_000) { while (provider.quotaCalls.get() == 0) delay(5) }
            val read = async { monitor.refreshOnDemand(this@runBlocking) }
            delay(50)
            gate.complete(Unit)

            assertEquals(false, read.await().fromCache)
            assertEquals(1, provider.quotaCalls.get(), "the read waited for the fetch in flight")
        }

    @Test
    fun a_fetched_value_is_the_snapshot_daemon_status_serves() =
        runBlocking {
            val monitor = monitor()
            val read = monitor.refreshOnDemand(this)

            assertEquals(read.snapshot, monitor.quotaSnapshot)
            assertEquals(quotaStatusJson(monitor.quotaSnapshot), quotaStatusJson(read.snapshot))
            assertEquals(false, monitor.quotaSnapshot?.stale)
        }

    @Test
    fun a_failed_fetch_answers_the_cached_values_flagged_stale_with_the_error() =
        runBlocking {
            val monitor = monitor()
            monitor.refreshOnDemand(this)
            now.addAndGet(31_000)
            provider.failure = ProviderException("the quota endpoint answered 503")
            val read = monitor.refreshOnDemand(this)

            assertEquals(2, provider.quotaCalls.get())
            assertEquals(true, read.fromCache, "nothing new was fetched")
            val snap = read.snapshot!!
            assertEquals(3L, snap.usedBytes, "the last fetched values, never a made-up number")
            assertEquals(10L, snap.totalBytes)
            assertEquals(1_800_000_000_000L, snap.fetchedAtMs, "fetched_at_ms stays the last successful fetch")
            assertEquals(true, snap.stale)
            assertEquals("ProviderException: the quota endpoint answered 503", snap.error)
            assertEquals(snap, monitor.quotaSnapshot, "daemon.status serves the same stale snapshot")
        }

    @Test
    fun a_failed_first_fetch_answers_unknowns_not_zeros() =
        runBlocking {
            provider.failure = ProviderException("down")
            val read = monitor().refreshOnDemand(this)

            assertEquals(true, read.fromCache)
            assertNull(read.snapshot?.usedBytes)
            assertNull(read.snapshot?.totalBytes)
            assertNull(read.snapshot?.fetchedAtMs)
            assertEquals(true, read.snapshot?.stale)
        }

    // Owner decision on #1319: a failed attempt starts the floor too, so a failing provider is asked at most once per 30 s.
    @Test
    fun a_failed_fetch_starts_the_floor_too() =
        runBlocking {
            val monitor = monitor()
            provider.failure = ProviderException("down")
            monitor.refreshOnDemand(this)
            now.addAndGet(10_000)
            provider.failure = null
            val inside = monitor.refreshOnDemand(this)

            assertEquals(1, provider.quotaCalls.get(), "10 s after a failed fetch: no provider call")
            assertEquals(true, inside.fromCache)
            assertEquals(true, inside.snapshot?.stale)
            assertEquals("ProviderException: down", inside.snapshot?.error, "the failure stays named")

            now.addAndGet(21_000)
            val past = monitor.refreshOnDemand(this)

            assertEquals(2, provider.quotaCalls.get(), "31 s after the failed fetch it fetches again")
            assertEquals(false, past.fromCache)
            assertEquals(false, past.snapshot?.stale)
            assertNull(past.snapshot?.error)
        }

    @Test
    fun a_failed_status_triggered_fetch_starts_the_floor_too() =
        runBlocking {
            val monitor = monitor()
            provider.failure = ProviderException("down")
            monitor.maybeTriggerQuotaRefresh(clientCount = 1, scope = this)
            withTimeout(5_000) { while (provider.quotaCalls.get() == 0 || monitor.quotaSnapshot?.error == null) delay(5) }
            now.addAndGet(10_000)
            provider.failure = null
            val read = monitor.refreshOnDemand(this)

            assertEquals(1, provider.quotaCalls.get(), "the floor counts the status refresh's failed attempt")
            assertEquals(true, read.fromCache)
        }

    @Test
    fun a_read_with_the_quota_facility_off_answers_the_cache_without_a_fetch() =
        runBlocking {
            val read = monitor(quotaRefreshMs = 0).refreshOnDemand(this)

            assertEquals(0, provider.quotaCalls.get(), "quota_refresh_minutes = 0: no provider call, as after a trash empty")
            assertEquals(true, read.fromCache)
        }

    @Test
    fun a_read_without_a_provider_answers_the_cache() =
        runBlocking {
            val read = monitor(provider = null).refreshOnDemand(this)

            assertEquals(true, read.fromCache)
        }
}
