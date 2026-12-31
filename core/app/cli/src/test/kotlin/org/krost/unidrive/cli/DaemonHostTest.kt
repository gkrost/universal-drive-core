package org.krost.unidrive.cli

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.BackupsNamespace
import org.krost.unidrive.engine.EngineCoreHost
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.UUID
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

/**
 * #265 E4: which host a live daemon builds. A mount profile runs on the shared core host with no [SyncEngine]; a mirror
 * profile runs on the engine as before. The other tests pin what the engine's construction used to do for a mount
 * besides building that core: each would go missing without an error if the daemon built a bare [EngineCoreHost].
 */
class DaemonHostTest {
    private lateinit var tempDir: Path
    private lateinit var syncRoot: Path
    private val profile = "host_test_" + UUID.randomUUID().toString().take(8)
    private val fake = FakeCloudProvider()

    @BeforeTest
    fun setUp() {
        tempDir = TestScratch.directory("daemon-host")
        syncRoot = Files.createDirectories(tempDir.resolve("root"))
    }

    @AfterTest
    fun tearDown() {
        runCatching { tempDir.toFile().deleteRecursively() }
        runCatching { SyncEngine.hydrationCacheRoot(SyncEngine.defaultHydrationCacheRoot(), profile).toFile().deleteRecursively() }
    }

    private fun folder(
        path: String,
        id: String = "id-$path",
    ) = CloudItem(
        id = id,
        name = path.substringAfterLast('/'),
        path = path,
        size = 0,
        isFolder = true,
        modified = Instant.parse("2026-11-01T10:00:00Z"),
        created = Instant.parse("2026-11-01T10:00:00Z"),
        hash = null,
        mimeType = null,
    )

    /** Runs [body] against a daemon that serves; the poll is off, so only a request enumerates. */
    private fun daemon(
        mode: ProfileMode,
        scope: List<String> = emptyList(),
        body: suspend (DaemonRuntime) -> Unit,
    ) = runBlocking {
        val socketPath = tempDir.resolve("d.sock")
        val runtime =
            DaemonRuntime(
                profileMode = mode,
                profileName = profile,
                lockFile = tempDir.resolve(".lock"),
                dbPath = tempDir.resolve("state.db"),
                syncRoot = syncRoot,
                socketPath = socketPath,
                providerFactory = {
                    object : CloudProvider by fake {
                        override fun capabilities() = fake.capabilities() + Capability.Backups
                    }
                },
                syncPaths = scope,
                showBackups = true,
                verifyIntegrity = true,
                maxPendingAttempts = 7,
                maxConcurrentLargeDownloadsOverride = 2,
            )
        val job = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath, job)
            body(runtime)
        } finally {
            runtime.close()
            job.join()
        }
    }

    private suspend fun exchange(request: String): JsonObject {
        val channel = IpcAuthClient.connect(IpcEndpoint(tempDir.resolve("d.sock"), tempDir, profile), IpcAuth.Scope.FULL)
        try {
            channel.configureBlocking(false)
            channel.write(ByteBuffer.wrap((request + "\n").toByteArray()))
            return Json.parseToJsonElement(awaitIpcLine(channel, "reply to $request") { true }).jsonObject
        } finally {
            channel.close()
        }
    }

    private suspend fun status() = exchange("""{"verb":"daemon.status"}""")

    /** One `refresh.run`, awaited to its end. */
    private suspend fun refresh() {
        assertTrue(exchange("""{"verb":"refresh.run"}""").getValue("ok").jsonPrimitive.boolean)
        withTimeout(IPC_STEP_BUDGET_MS) {
            while (status().getValue("refresh_in_flight").jsonPrimitive.boolean) delay(20)
        }
    }

    @Test
    fun `a mount profile builds the core host and no sync engine`() =
        daemon(ProfileMode.MOUNT) { runtime ->
            val host = assertNotNull(runtime.daemonHost)

            val core = assertIs<EngineCoreHost>(host.mountHost)
            assertSame<Any>(core, host.enumeration, "refresh.run enumerates on the same host")
            assertSame(core.uploadIgnore, host.uploadIgnore)
            assertNotNull(host.uploadIgnore, "the mount's ignore rules")
            assertNull(host.mirror, "a mount has nothing to reconcile with")
        }

    @Test
    fun `a mirror profile still builds the sync engine`() {
        fake.deltaItems = listOf(folder("/Cloud"))

        daemon(ProfileMode.MIRROR) { runtime ->
            val host = assertNotNull(runtime.daemonHost)
            assertIs<SyncEngine>(host.mountHost)
            assertNotNull(host.uploadIgnore, "the mirror's ignore rules")

            refresh()

            assertTrue(Files.isDirectory(syncRoot.resolve("Cloud")), "refresh.run reconciles: the cloud's folder is made in the sync root")
        }
    }

    @Test
    fun `refresh run on a mount profile enumerates and never reconciles`() {
        fake.deltaItems = listOf(folder("/Cloud"))
        Files.createDirectories(syncRoot.resolve("OnlyHere"))

        daemon(ProfileMode.MOUNT) { runtime ->
            refresh()

            assertNotNull(runtime.db!!.getEntry("/Cloud"), "the enumeration wrote the row")
            assertFalse(Files.exists(syncRoot.resolve("Cloud")), "nothing is made in the local root")
            assertEquals(emptyList(), fake.createdFolders.toList(), "and nothing of the local root is sent to the cloud")
        }
    }

    @Test
    fun `a converted profile keeps its local root in the wiring`() =
        daemon(ProfileMode.MOUNT) { runtime ->
            assertEquals(syncRoot, runtime.daemonHost!!.mountHost.mountWiring.options.localRoot)
        }

    @Test
    fun `a mount daemon knows its trash and backups roots from the start`() {
        val db = StateDatabase(tempDir.resolve("state.db")).also { it.initialize() }
        db.insertFolder(path = "/Papierkorb", remoteId = TrashNamespace.ROOT_ID, mtime = Instant.EPOCH)
        db.insertFolder(path = "/Backups", remoteId = BackupsNamespace.ROOT_ID, mtime = Instant.EPOCH)
        db.close()

        // daemon.status reads the instances the read-only provider holds, so this also says that the host was given them.
        daemon(ProfileMode.MOUNT) {
            val status = status()
            assertNotNull(status["trash"], "the trash root, with no enumeration run: $status")
            assertNotNull(status["backups"], "the backups root, with no enumeration run: $status")
        }
    }

    @Test
    fun `a mount daemon creates a scope root that only the local root has`() {
        fake.walksScopeRoots = true
        Files.createDirectories(syncRoot.resolve("new"))

        daemon(ProfileMode.MOUNT, scope = listOf("/new")) {
            // sync.enumerate, the poll's path: refresh.run enumerates on the host and creates no root.
            assertTrue(exchange("""{"verb":"sync.enumerate"}""").getValue("ok").jsonPrimitive.boolean)

            withTimeout(IPC_STEP_BUDGET_MS) { while (fake.createdFolders.isEmpty()) delay(20) }
            assertEquals(listOf("/new"), fake.createdFolders.toList())
        }
    }

    @Test
    fun `a converted profile keeps the rows of its locale-named top folder`() {
        fake.deltaItems = listOf(folder("/Pictures"), folder("/Pictures/Trip"))
        Files.createDirectories(syncRoot.resolve("Bilder"))
        seedPairRow("/Bilder", "/Pictures")

        daemon(ProfileMode.MOUNT) { runtime ->
            refresh()

            assertNotNull(runtime.db!!.getEntry("/Bilder/Trip"), "the row stays at the local folder's name")
            assertNull(runtime.db!!.getEntry("/Pictures/Trip"), "and no second tree appears beside it")
        }
    }

    @Test
    fun `a converted profile without the folder's own row keeps old and new items in one folder`() {
        fake.deltaItems = listOf(folder("/Pictures"), folder("/Pictures/Trip"), folder("/Pictures/New"))
        Files.createDirectories(syncRoot.resolve("Bilder"))
        seedPairRow("/Bilder/Trip", "/Pictures/Trip")

        daemon(ProfileMode.MOUNT) { runtime ->
            refresh()

            assertEquals(
                listOf("/Bilder", "/Bilder/New", "/Bilder/Trip"),
                runtime.db!!.getAllEntries().map { it.path }.sorted(),
                "the row below the folder says which cloud folder it is (#1835)",
            )
        }
    }

    @Test
    fun `a mount does not take a local folder for the cloud's by its name alone`() {
        fake.deltaItems = listOf(folder("/Pictures"), folder("/Pictures/Trip"))
        Files.createDirectories(syncRoot.resolve("Bilder"))

        daemon(ProfileMode.MOUNT) { runtime ->
            refresh()

            assertNotNull(runtime.db!!.getEntry("/Pictures/Trip"), "the cloud's name, as no row says otherwise")
            assertNull(runtime.db!!.getEntry("/Bilder"), "and no pair is formed (#1835)")
        }
    }

    /** The row a mirror leaves for a cloud folder that has another name here. */
    private fun seedPairRow(
        path: String,
        remotePath: String,
    ) {
        val db = StateDatabase(tempDir.resolve("state.db")).also { it.initialize() }
        db.insertFolder(path = path, remoteId = "id-$remotePath", mtime = Instant.EPOCH)
        db.upsertEntry(db.getEntry(path)!!.copy(remotePath = remotePath))
        db.close()
    }

    @Test
    fun `a mount daemon logs its engine settings`() {
        val logger = LoggerFactory.getLogger(SyncEngine::class.java) as Logger
        val lines = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(lines)
        try {
            daemon(ProfileMode.MOUNT) {}
        } finally {
            logger.detachAppender(lines)
        }

        assertEquals(
            listOf("engine settings: verify_integrity=true max_pending_attempts=7 max_concurrent_large_downloads=2 download_limit_kib=none upload_limit_kib=none"),
            lines.list.map { it.formattedMessage }.filter { it.startsWith("engine settings:") },
        )
    }
}
