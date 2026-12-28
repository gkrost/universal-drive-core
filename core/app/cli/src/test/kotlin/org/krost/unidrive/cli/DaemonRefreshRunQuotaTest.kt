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
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * #1319: a completed `refresh.run` refreshes the daemon's quota snapshot, off the terminal event — the second
 * usage-changing event besides the trash empty (#1321). A refusal that starts nothing (`paused`) makes no quota call,
 * and a profile whose quota facility is off (`quota_refresh_minutes = 0`) makes none either. A refresh whose pass
 * deleted remote files is one fetch more: the engine's pass hook fires through the daemon's wiring, so the run lands
 * two fetches — the pass's and the run's.
 */
class DaemonRefreshRunQuotaTest {
    /** A provider whose `quota()` records one entry per call, so the tests can count and order the fetches. */
    private class Provider : CloudProvider {
        override val id = "stub"
        override val displayName = "Stub"
        override var isAuthenticated = true

        /** One entry per `quota()` call. */
        val quotaCalls = CopyOnWriteArrayList<Int>()

        /** The drive the delta reports; every `delete` records here. */
        var deltaItems: List<CloudItem> = emptyList()
        var deltaFail = false
        val deletedPaths = CopyOnWriteArrayList<String>()

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun checkCredentials(): CredentialProof = CredentialProof("Stub")

        override suspend fun quota(): QuotaInfo {
            quotaCalls += 1
            return QuotaInfo(total = 100L, used = 10L, remaining = 90L)
        }

        override suspend fun authenticate() {}
        override suspend fun listChildren(path: String): List<CloudItem> = emptyList()
        override suspend fun getMetadata(path: String): CloudItem = deltaItems.first { it.path == path }
        override suspend fun delete(remotePath: String, ifMatchETag: String?) {
            deletedPaths += remotePath
        }

        // the daemon serves deletes through the read-only-trash wrapper, which lands here (a path may name a twin,
        // so the interface default would refuse)
        override suspend fun deleteById(remoteId: String, remotePath: String) {
            delete(remotePath)
        }

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")
        override suspend fun download(remotePath: String, destination: Path): Long = error("not used")
        override suspend fun createFolder(path: String): CloudItem = error("not used")
        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")

        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: ScanContext?): DeltaPage {
            if (deltaFail) throw org.krost.unidrive.ProviderException("delta is down (test)")
            return DeltaPage(items = deltaItems, cursor = "c1", hasMore = false)
        }
    }

    /** One connection per role: requests go on [send]'s channel, the daemon's events arrive on the subscriber's. */
    private class Connections(
        val send: suspend (String) -> JsonObject,
        val nextEvent: suspend (String) -> String,
    )

    @Test
    fun refresh_run_refreshes_the_quota_once_after_it_ran() {
        val provider = Provider()
        withDaemon(provider, quotaRefreshMs = 15 * 60_000L) { c ->
            assertEquals("true", c.send("""{"verb":"refresh.run"}""").str("ok"))
            assertTrue(c.nextEvent("refresh.done").contains("\"ok\":true"), "the refresh ran")
            withTimeout(IPC_STEP_BUDGET_MS) { while (provider.quotaCalls.isEmpty()) delay(10) }
        }
        assertEquals(listOf(1), provider.quotaCalls, "one quota call, made after the refresh ran")
    }

    @Test
    fun refresh_run_whose_pass_deleted_remotely_refreshes_the_quota_from_the_pass_and_from_the_run() {
        val provider = Provider()
        lateinit var syncRoot: Path
        withDaemon(
            provider,
            quotaRefreshMs = 15 * 60_000L,
            profileMode = ProfileMode.MIRROR,
            prepare = { dir ->
                syncRoot = dir
                seedBaseline(dir, provider)
            },
        ) { c ->
            Files.delete(syncRoot.resolve("d.txt")) // the local copy gone: the pass plans a remote delete
            assertEquals("true", c.send("""{"verb":"refresh.run"}""").str("ok"))
            assertTrue(c.nextEvent("refresh.done").contains("\"ok\":true"), "the refresh ran")
            withTimeout(IPC_STEP_BUDGET_MS) { while (provider.quotaCalls.isEmpty()) delay(10) }
            delay(1_000) // the run's own follow-up fires right after the terminal event
            assertEquals(listOf("/d.txt"), provider.deletedPaths, "the pass deleted the file remotely")
        }
        assertEquals(2, provider.quotaCalls.size, "one fetch from the pass's delete hook, one from the run's")
    }

    // #1319: the follow-up rides a run that happened; a run whose enumerate failed fetches nothing (RefreshRpcHandler
    // gates the follow-up on the ok terminal event).
    @Test
    fun refresh_run_that_failed_makes_no_quota_call() {
        val provider = Provider()
        provider.deltaFail = true // every enumerate fails, the run's own included (the start poll failing is harmless)
        withDaemon(provider, quotaRefreshMs = 15 * 60_000L) { c ->
            assertEquals("true", c.send("""{"verb":"refresh.run"}""").str("ok"))
            assertTrue("\"ok\":false" in c.nextEvent("refresh.done"), "the run failed")
            delay(1_000) // a wrongly wired follow-up fires right after the terminal event
        }
        assertEquals(emptyList(), provider.quotaCalls, "a failed run makes no quota call")
    }

    @Test
    fun refresh_run_refused_while_paused_makes_no_quota_call() {
        val provider = Provider()
        withDaemon(provider, quotaRefreshMs = 15 * 60_000L) { c ->
            assertEquals("true", c.send("""{"verb":"daemon.pause","reason":"test","auto":false}""").str("ok"))
            assertEquals("paused", c.send("""{"verb":"refresh.run"}""").str("error"))
        }
        assertEquals(emptyList(), provider.quotaCalls, "a refusal that starts nothing makes no quota call")
    }

    @Test
    fun refresh_run_makes_no_quota_call_when_quota_refresh_minutes_is_0() {
        val provider = Provider()
        withDaemon(provider, quotaRefreshMs = 0L) { c ->
            assertEquals("true", c.send("""{"verb":"refresh.run"}""").str("ok"))
            assertTrue(c.nextEvent("refresh.done").contains("\"ok\":true"), "the refresh ran")
            // The follow-up (if wrongly wired) fires right after the terminal event; the grace window and the
            // daemon stop below make the absence final — nothing runs on the serve scope after the join.
            delay(500)
        }
        assertEquals(emptyList(), provider.quotaCalls, "the quota facility is off: no fetch after the refresh")
    }

    /**
     * Four baselined files on both sides: rows with remote ids and hydrated local copies in state.db, the same
     * files on disk, the same drive in the delta. A baseline a refresh.run's legacy pass can reconcile against.
     */
    private fun seedBaseline(
        dir: Path,
        provider: Provider,
    ) {
        val modified = Instant.parse("2026-03-28T12:00:00Z")
        val db = StateDatabase(dir.resolve("state.db"))
        db.initialize()
        try {
            for (name in listOf("a.txt", "b.txt", "c.txt", "d.txt")) {
                val path = "/$name"
                Files.write(dir.resolve(name), ByteArray(100))
                val mtime = Files.getLastModifiedTime(dir.resolve(name)).toMillis()
                db.upsertEntry(
                    SyncEntry(
                        path = path,
                        remoteId = "id-$path",
                        remoteHash = "h-$name",
                        remoteSize = 100,
                        remoteModified = modified,
                        localMtime = mtime,
                        localSize = 100,
                        isFolder = false,
                        isPinned = false,
                        isHydrated = true,
                        lastSynced = Instant.now(),
                    ),
                )
            }
        } finally {
            db.close()
        }
        provider.deltaItems =
            listOf("a.txt", "b.txt", "c.txt", "d.txt").map { name ->
                CloudItem(
                    id = "id-/$name",
                    name = name,
                    path = "/$name",
                    size = 100,
                    isFolder = false,
                    modified = modified,
                    created = modified,
                    hash = "h-$name",
                    mimeType = null,
                )
            }
    }

    private fun JsonObject.str(name: String): String? = get(name)?.jsonPrimitive?.content

    // A daemon on [provider] with a quota-reporting provider; [body] sends requests on one full-scope connection and
    // reads the daemon's pushed events on a subscribed second one. [prepare] stages the profile folder before the
    // start (a seeded state.db and sync root). The daemon is stopped (and its serve scope joined) before this returns.
    private fun withDaemon(
        provider: Provider,
        quotaRefreshMs: Long,
        profileMode: ProfileMode = ProfileMode.MOUNT,
        prepare: (Path) -> Unit = {},
        body: suspend (Connections) -> Unit,
    ) = runBlocking {
        val tempDir = TestScratch.directory("daemon-refresh-quota")
        val socketPath = tempDir.resolve("daemon.sock")
        prepare(tempDir)
        val runtime =
            DaemonRuntime(
                profileMode = profileMode,
                profileName = "refresh_quota",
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
            val subscriber: SocketChannel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "refresh_quota"), IpcAuth.Scope.FULL)
            val requests: SocketChannel = IpcAuthClient.connect(IpcEndpoint(socketPath, tempDir, "refresh_quota"), IpcAuth.Scope.FULL)
            try {
                subscriber.configureBlocking(false)
                requests.configureBlocking(false)
                subscriber.write(ByteBuffer.wrap(("""{"verb":"sync.subscribe"}""" + "\n").toByteArray()))
                awaitIpcLine(subscriber, "sync.subscribe") { true }
                body(
                    Connections(
                        send = { request ->
                            requests.write(ByteBuffer.wrap((request + "\n").toByteArray()))
                            Json.parseToJsonElement(awaitIpcLine(requests, request) { true }) as JsonObject
                        },
                        nextEvent = { step -> awaitIpcLine(subscriber, step) { it.contains("\"event\":") } },
                    ),
                )
            } finally {
                requests.close()
                subscriber.close()
            }
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
        }
    }
}
