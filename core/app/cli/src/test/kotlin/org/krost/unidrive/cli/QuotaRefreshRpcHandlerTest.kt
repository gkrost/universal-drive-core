package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialProof
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1319: the lines `quota.refresh` answers, byte for byte. */
class QuotaRefreshRpcHandlerTest {
    private class Provider(private val fail: Boolean = false) : CloudProvider {
        override val id = "fake-quota"
        override val displayName = "Fake"
        override var isAuthenticated = true

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun checkCredentials(): CredentialProof = CredentialProof("Tester")

        override suspend fun quota(): QuotaInfo = if (fail) error("quota failed") else QuotaInfo(total = 1000, used = 990, remaining = 10)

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

    private fun handler(
        provider: CloudProvider,
        providerHasQuota: Boolean = true,
        scope: kotlinx.coroutines.CoroutineScope,
    ) = QuotaRefreshRpcHandler(
        QuotaSnapshotMonitor(quotaRefreshMs = 15 * 60_000L, provider = { provider }, db = { null }, clock = { 1_800_000_000_000L }),
        providerHasQuota = providerHasQuota,
        scope = scope,
    )

    @Test
    fun a_fetch_then_a_read_inside_the_floor() =
        runBlocking {
            val handler = handler(Provider(), scope = this)
            assertEquals(
                """{"ok":true,"quota":{"used_bytes":990,"total_bytes":1000,"fetched_at_ms":1800000000000,"stale":false,"error":null,"near_full":true},"from_cache":false}""",
                handler.handle(),
            )
            assertEquals(
                """{"ok":true,"quota":{"used_bytes":990,"total_bytes":1000,"fetched_at_ms":1800000000000,"stale":false,"error":null,"near_full":true},"from_cache":true}""",
                handler.handle(),
            )
        }

    @Test
    fun a_provider_error() =
        runBlocking {
            assertEquals(
                """{"ok":true,"quota":{"used_bytes":null,"total_bytes":null,"fetched_at_ms":null,"stale":true,"error":"IllegalStateException: quota failed"},"from_cache":true}""",
                handler(Provider(fail = true), scope = this).handle(),
            )
        }

    @Test
    fun a_provider_without_an_account_quota() =
        runBlocking {
            assertEquals("""{"ok":true}""", handler(Provider(), providerHasQuota = false, scope = this).handle())
        }

    @Test
    fun the_verb_and_its_capability() {
        assertEquals("quota.refresh", QuotaRefreshRpcHandler.VERB)
        assertEquals("quota.refresh:v1", QuotaRefreshRpcHandler.CAPABILITY)
    }
}
