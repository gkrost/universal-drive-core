package org.krost.unidrive.cli

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.hydration.HydrationImpl
import org.krost.unidrive.hydration.HydrationIpcHandler
import org.krost.unidrive.hydration.MountEngine
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.StateDatabaseCallTap
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.mountCoreHost
import org.krost.unidrive.testing.TestScratch
import java.net.StandardProtocolFamily
import java.net.UnixDomainSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.Collections
import java.util.UUID
import kotlin.concurrent.thread
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** #1723: how the daemon sends the rows of a `view.invalidated`: what a pass pays for them, in which order they go out, and to whom. */
class InvalidatedRowsTest {
    private lateinit var dir: Path
    private lateinit var db: StateDatabase
    private val scope = CoroutineScope(Job() + Dispatchers.Unconfined)
    private val lines: MutableList<JsonObject> = Collections.synchronizedList(mutableListOf())
    private val profile = "rows_" + UUID.randomUUID().toString().take(8)

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("invalidated-rows")
        db = StateDatabase(dir.resolve("state.db")).also { it.initialize() }
        CursorState(db).setDeltaCursor("c1")
    }

    @AfterTest
    fun tearDown() {
        StateDatabaseCallTap.observer = null
        scope.cancel()
        db.close()
        runCatching { dir.toFile().deleteRecursively() }
    }

    private fun put(
        path: String,
        size: Long,
        folder: Boolean = false,
    ) = db.upsertEntry(
        SyncEntry(
            path = path,
            remoteId = "id$path",
            remoteHash = "h$size",
            remoteSize = size,
            remoteModified = Instant.parse("2026-12-01T00:00:00Z"),
            localMtime = null,
            localSize = null,
            isFolder = folder,
            isPinned = false,
            isHydrated = false,
            lastSynced = Instant.parse("2026-12-01T00:00:00Z"),
        ),
    )

    private fun link(
        writer: suspend (String, String) -> Boolean = { _, line -> lines.add(Json.parseToJsonElement(line).jsonObject) },
    ): Pair<DaemonHydrationLink, HydrationIpcHandler> {
        val host: MountHost = mountCoreHost(FakeCloudProvider(), db, syncRoot = dir, cacheRoot = dir.resolve("cache"))
        val hydration = HydrationImpl(MountEngine.over(host), db, recoveryUploadScope = scope)
        val ipc = HydrationIpcHandler(hydration).also { it.start(scope, writer) }
        return DaemonHydrationLink().also { it.bind(hydration, ipc) } to ipc
    }

    private suspend fun HydrationIpcHandler.subscribe() = handle("sub", """{"verb":"hydration.subscribe"}""")

    private fun readsDuring(block: () -> Unit): List<String> {
        val mine = Thread.currentThread()
        val reads = mutableListOf<String>()
        StateDatabaseCallTap.observer = { method -> if (Thread.currentThread() === mine) reads += method }
        try {
            block()
        } finally {
            StateDatabaseCallTap.observer = null
        }
        return reads
    }

    @Test
    fun `a pass of 100000 rows reads nothing for its event`() =
        runBlocking {
            val (link, ipc) = link()
            ipc.subscribe()
            val sink = viewInvalidationSink(ViewNamespaces.NONE, link)
            val paths = (1..100_000).mapTo(LinkedHashSet()) { "/f$it" }

            assertEquals(emptyList(), readsDuring { sink(paths, false, emptyList()) })

            assertEquals(setOf("event", "seq", "full"), lines.single().keys)
        }

    @Test
    fun `nothing is read while nobody subscribes`() =
        runBlocking {
            val (link, ipc) = link()
            put("/a.txt", 1)
            val sink = viewInvalidationSink(ViewNamespaces.NONE, link)

            assertEquals(emptyList(), readsDuring { sink(setOf("/a.txt", "/b.txt"), false, emptyList()) })

            ipc.subscribe()
            assertTrue(readsDuring { sink(setOf("/a.txt", "/b.txt"), false, emptyList()) }.isNotEmpty(), "with a subscriber it is")
            assertEquals(1, lines.single().getValue("rows").jsonArray.size)
        }

    @Test
    fun `a pass that names one folder alone leaves it to be listed, among others it is a row`() =
        runBlocking {
            val (link, ipc) = link()
            ipc.subscribe()
            put("/d", 0, folder = true)
            put("/d/a.txt", 1)
            val sink = viewInvalidationSink(ViewNamespaces.NONE, link)

            sink(setOf("/d"), false, emptyList())
            sink(setOf("/d", "/d/a.txt"), false, listOf(RemoteGather.RemoteMerge.Move("/old.txt", "/d/a.txt")))

            assertFalse("rows" in lines[0] || "gone" in lines[0], "${lines[0]}")
            assertEquals(listOf("/d", "/d/a.txt"), lines[1].getValue("rows").jsonArray.map { it.jsonObject.getValue("path").jsonPrimitive.content })
        }

    // The first event has read its row when the second change commits and is announced from another thread.
    @Test
    fun `the last event that names a path carries its last row`() =
        runBlocking {
            val (link, ipc) = link()
            ipc.subscribe()
            put("/a.txt", 1)
            val event = HydrationEvent.ViewInvalidated(listOf("/a.txt"))
            var second: Thread? = null
            StateDatabaseCallTap.observer = { method ->
                if (method == "getEntriesByPaths" && second == null) {
                    second = thread(start = false) { link.dispatchEvent(event) }
                    put("/a.txt", 2)
                    val t = checkNotNull(second).also { it.start() }
                    while (t.state != Thread.State.TERMINATED && t.state != Thread.State.BLOCKED) Thread.onSpinWait()
                }
            }

            link.dispatchEvent(event)
            checkNotNull(second) { "the second change came between the read and the send" }.join()

            val sizes = lines.map { it.getValue("rows").jsonArray.single().jsonObject.getValue("size").jsonPrimitive.long }
            assertEquals(listOf(1L, 2L), sizes)
        }

    @Test
    fun `a subscriber that never reads does not hold the sender`() =
        runBlocking {
            val (link, ipc) = link(writer = { _, _ -> awaitCancellation() })
            ipc.subscribe()
            put("/a.txt", 1)
            val sender = thread { repeat(3_000) { link.dispatchEvent(HydrationEvent.ViewInvalidated(listOf("/a.txt"))) } }

            sender.join(60_000)

            assertFalse(sender.isAlive, "3000 events were handed over")
            assertFalse(ipc.hasSubscribers(), "the subscriber that does not read is disconnected, as before")
        }

    @Test
    fun `rows go to a client that may list, none to one that has not authenticated`() {
        assertEquals(IpcAuth.classOf("hydration.list"), IpcAuth.classOf("hydration.subscribe"), "whoever may subscribe may list")
        val item = CloudItem("r1", "new.txt", "/new.txt", 7, false, Instant.parse("2026-12-01T00:00:00Z"), null, null, null)
        val provider = FakeCloudProvider().apply { deltaItems = listOf(item) }
        val socket = dir.resolve("d.sock")
        val runtime =
            DaemonRuntime(
                profileMode = ProfileMode.MOUNT,
                profileName = profile,
                lockFile = dir.resolve(".lock"),
                dbPath = dir.resolve("daemon.db"),
                syncRoot = Files.createDirectories(dir.resolve("root")),
                socketPath = socket,
                providerFactory = { provider },
            )
        runBlocking {
            val job = launch { runtime.start() }
            try {
                awaitDaemonSocket(socket, job)
                val stranger = SocketChannel.open(StandardProtocolFamily.UNIX).also { it.connect(UnixDomainSocketAddress.of(socket)) }
                val reader = IpcAuthClient.connect(IpcEndpoint(socket, dir, profile), IpcAuth.Scope.READ)
                val owner = IpcAuthClient.connect(IpcEndpoint(socket, dir, profile), IpcAuth.Scope.FULL)
                listOf(stranger, reader, owner).forEach { it.configureBlocking(false) }
                stranger.send("""{"verb":"hydration.subscribe"}""")
                assertTrue("auth_required" in awaitIpcLine(stranger, "the refusal") { true })
                reader.send("""{"verb":"hydration.subscribe"}""")
                awaitIpcLine(reader, "the subscribe reply") { "tail_seq" in it }
                owner.send("""{"verb":"sync.enumerate"}""")

                val event = Json.parseToJsonElement(awaitIpcLine(reader, "the event of the pass") { "view.invalidated" in it }).jsonObject
                owner.send("""{"verb":"hydration.list","prefix":"/"}""")
                val listed = Json.parseToJsonElement(awaitIpcLine(owner, "the listing") { "entries" in it }).jsonObject

                assertEquals(listed.getValue("entries"), event.getValue("rows"))
                val left = ByteBuffer.allocate(4096)
                assertTrue(stranger.read(left) <= 0, "the unauthenticated connection got no event")
                listOf(stranger, reader, owner).forEach { it.close() }
            } finally {
                runtime.close()
                job.join()
            }
        }
    }

    private fun SocketChannel.send(line: String) {
        write(ByteBuffer.wrap((line + "\n").toByteArray()))
    }
}
