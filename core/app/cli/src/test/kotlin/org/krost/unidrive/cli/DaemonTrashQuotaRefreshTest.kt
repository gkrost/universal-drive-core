package org.krost.unidrive.cli

import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialProof
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.TrashEmptyOutcome
import org.krost.unidrive.TrashItem
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.testing.TestScratch
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * The daemon's wiring of the quota refresh after `trash.empty` (#1321 review P3-4/5): a completed empty refreshes the quota
 * snapshot once, off the reply; a `trash_changed` refusal and a `queued` empty do not; and a profile whose quota facility
 * is off (`quota_refresh_minutes = 0`) makes no quota call at all, as its status-driven refresh does not.
 */
class DaemonTrashQuotaRefreshTest {
    /** A provider with a two-item trash whose `quota()` records how many completed empties had happened when it was asked. */
    private class Provider(
        private val answers: List<TrashEmptyOutcome>,
    ) : CloudProvider {
        override val id = "stub"
        override val displayName = "Stub"
        override var isAuthenticated = true
        private val empties = AtomicInteger()
        private val completed = AtomicInteger()

        /** One entry per `quota()` call: the number of completed empties at that moment. */
        val quotaCalls = CopyOnWriteArrayList<Int>()

        override fun capabilities(): Set<Capability> = setOf(Capability.RemoteTrash)

        override suspend fun listTrash(): org.krost.unidrive.CapabilityResult<List<TrashItem>> =
            org.krost.unidrive.CapabilityResult.Success(listOf(TrashItem("t1", false, "a.txt"), TrashItem("t2", true, "Old")))

        override suspend fun emptyTrash(): org.krost.unidrive.CapabilityResult<TrashEmptyOutcome> =
            org.krost.unidrive.CapabilityResult.Success(answers[empties.getAndIncrement()].also { if (it == TrashEmptyOutcome.Completed) completed.incrementAndGet() })

        override suspend fun checkCredentials(): CredentialProof = CredentialProof("Stub")

        override suspend fun quota(): QuotaInfo {
            quotaCalls += completed.get()
            return QuotaInfo(total = 100L, used = 10L, remaining = 90L)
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
    fun trash_empty_refreshes_the_quota_once_after_emptied_and_never_after_trash_changed_or_queued() {
        val provider = Provider(listOf(TrashEmptyOutcome.Queued, TrashEmptyOutcome.Completed))
        withDaemon(provider, quotaRefreshMs = 15 * 60_000L) { send ->
            assertEquals("trash_changed", send("""{"verb":"trash.empty","expected_count":5}""").str("error"))
            assertEquals("queued", send("""{"verb":"trash.empty","expected_count":2}""").str("result"))
            assertEquals("emptied", send("""{"verb":"trash.empty","expected_count":2}""").str("result"))
            withTimeout(IPC_STEP_BUDGET_MS) { while (provider.quotaCalls.isEmpty()) delay(10) }
        }
        assertEquals(listOf(1), provider.quotaCalls, "one quota call, made after the completed empty")
    }

    @Test
    fun trash_empty_makes_no_quota_call_when_quota_refresh_minutes_is_0() {
        val provider = Provider(listOf(TrashEmptyOutcome.Completed))
        withDaemon(provider, quotaRefreshMs = 0L) { send ->
            assertEquals("emptied", send("""{"verb":"trash.empty"}""").str("result"))
        }
        assertEquals(emptyList(), provider.quotaCalls, "the quota facility is off: no fetch after the empty")
    }

    private fun JsonObject.str(name: String): String? = get(name)?.jsonPrimitive?.content

    // A mount daemon on [provider] with a quota-reporting provider; [body] sends requests on one full-scope connection.
    // The daemon is stopped (and its serve scope joined) before this returns.
    private fun withDaemon(
        provider: Provider,
        quotaRefreshMs: Long,
        body: suspend (send: suspend (String) -> JsonObject) -> Unit,
    ) = runBlocking {
        val tempDir = TestScratch.directory("daemon-trash-quota")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime =
            DaemonRuntime(
                profileMode = ProfileMode.MOUNT,
                profileName = "trash_quota",
                lockFile = tempDir.resolve(".lock"),
                dbPath = tempDir.resolve("state.db"),
                syncRoot = tempDir,
                socketPath = socketPath,
                providerFactory = { provider },
                quotaRefreshMs = quotaRefreshMs,
                providerHasQuota = true,
            )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath, daemonJob)
            val channel: SocketChannel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "trash_quota"), IpcAuth.Scope.FULL)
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
