package org.krost.unidrive.cli

import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialProof
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.testing.TestScratch
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1319: `quota.refresh` on a live daemon. A fetched value is the snapshot the next `daemon.status` serves, a second read
 * inside the floor answers it without a provider call, `daemon.status` lists the `quota.refresh:v1` capability where the
 * provider reports an account quota, and a provider without one gets what `daemon.status` gives it: no `quota` member.
 */
class DaemonQuotaRefreshTest {
    private class Provider : CloudProvider {
        override val id = "stub"
        override val displayName = "Stub"
        override var isAuthenticated = true
        val quotaCalls = AtomicInteger()

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun checkCredentials(): CredentialProof = CredentialProof("Stub")

        override suspend fun quota(): QuotaInfo {
            quotaCalls.incrementAndGet()
            return QuotaInfo(total = 100L, used = 31L, remaining = 69L)
        }

        override suspend fun authenticate() {}
        override suspend fun listChildren(path: String): List<CloudItem> = emptyList()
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
        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: ScanContext?): DeltaPage =
            DeltaPage(items = emptyList(), cursor = "x", hasMore = false)
    }

    @Test
    fun a_fresh_read_is_the_snapshot_daemon_status_serves_and_a_second_read_inside_the_floor_is_cached() {
        val provider = Provider()
        withDaemon(provider, providerHasQuota = true) { send ->
            val first = send("""{"verb":"quota.refresh"}""")
            assertEquals(true, first.getValue("ok").jsonPrimitive.content.toBoolean())
            assertEquals("false", first.getValue("from_cache").jsonPrimitive.content)
            val quota = first.getValue("quota").jsonObject
            assertEquals("31", quota.getValue("used_bytes").jsonPrimitive.content)
            assertEquals("false", quota.getValue("stale").jsonPrimitive.content)

            val status = send("""{"verb":"daemon.status"}""")
            assertEquals(quota, status.getValue("quota").jsonObject, "daemon.status serves the snapshot the read fetched")
            assertTrue("quota.refresh:v1" in status.getValue("capabilities").jsonArray.map { it.jsonPrimitive.content })

            val second = send("""{"verb":"quota.refresh"}""")
            assertEquals("true", second.getValue("from_cache").jsonPrimitive.content)
            assertEquals(quota, second.getValue("quota").jsonObject)
        }
        assertEquals(1, provider.quotaCalls.get(), "one provider call: the status and the second read are inside TTL and floor")
    }

    @Test
    fun a_provider_without_an_account_quota_gets_no_quota_member_and_no_capability() {
        val provider = Provider()
        withDaemon(provider, providerHasQuota = false) { send ->
            assertEquals(Json.parseToJsonElement("""{"ok":true}"""), send("""{"verb":"quota.refresh"}"""))
            val status = send("""{"verb":"daemon.status"}""")
            assertFalse("quota" in status)
            assertFalse("quota.refresh:v1" in status.getValue("capabilities").jsonArray.map { it.jsonPrimitive.content })
        }
        assertEquals(0, provider.quotaCalls.get())
    }

    // Review of #1555: with the quota facility off (quota_refresh_minutes = 0) the verb never fetches, so the daemon does not
    // offer it; the verb still answers the cached snapshot (none here: nulls), from_cache true, without a provider call.
    @Test
    fun with_the_quota_facility_off_the_capability_is_not_listed_and_the_verb_answers_the_cache() {
        val provider = Provider()
        withDaemon(provider, providerHasQuota = true, quotaRefreshMs = 0L) { send ->
            val read = send("""{"verb":"quota.refresh"}""")
            assertEquals("true", read.getValue("from_cache").jsonPrimitive.content)
            val status = send("""{"verb":"daemon.status"}""")
            assertFalse("quota.refresh:v1" in status.getValue("capabilities").jsonArray.map { it.jsonPrimitive.content })
        }
        assertEquals(0, provider.quotaCalls.get(), "the facility is off: no provider call")
    }

    // A mount daemon on [provider]; [body] sends requests on one full-scope connection. The daemon is stopped (and its
    // serve scope joined) before this returns.
    private fun withDaemon(
        provider: Provider,
        providerHasQuota: Boolean,
        quotaRefreshMs: Long = 15 * 60_000L,
        body: suspend (send: suspend (String) -> JsonObject) -> Unit,
    ) = runBlocking {
        val tempDir = TestScratch.directory("daemon-quota-refresh")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime =
            DaemonRuntime(
                profileMode = ProfileMode.MOUNT,
                profileName = "quota_refresh",
                lockFile = tempDir.resolve(".lock"),
                dbPath = tempDir.resolve("state.db"),
                syncRoot = tempDir,
                socketPath = socketPath,
                providerFactory = { provider },
                quotaRefreshMs = quotaRefreshMs,
                providerHasQuota = providerHasQuota,
            )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath, daemonJob)
            val channel: SocketChannel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "quota_refresh"), IpcAuth.Scope.FULL)
            try {
                channel.configureBlocking(false)
                body { request ->
                    channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                    Json.parseToJsonElement(awaitIpcLine(channel, request) { true }) as JsonObject
                }
            } finally {
                channel.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }
}
