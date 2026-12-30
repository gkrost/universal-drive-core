package org.krost.unidrive.sync

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1770: `--upload-only` and `--download-only` hold for the transfers that start during the listing as well. */
class OneWayStreamingTest {
    /** After a pass: the files here, the rows ("no content": waits for the cloud's version), the cloud's files, and what was sent. */
    private data class State(val local: Map<String, String>, val rows: Map<String, String>, val cloud: Map<String, String>, val sent: List<String>)

    private class Mirror(private val streaming: Boolean, private val policy: ConflictPolicy) : AutoCloseable {
        val root: Path = TestScratch.directory("one-way")
        val db = StateDatabase(TestScratch.directory("one-way-db").resolve("state.db")).also { it.initialize() }
        private var cloud = emptyMap<String, ByteArray>()
        private var passes = 0

        fun edit(
            name: String,
            content: String,
        ) {
            Files.writeString(root.resolve(name), content)
            Files.setLastModifiedTime(root.resolve(name), FileTime.from(Instant.parse("2026-03-29T12:00:00Z")))
        }

        suspend fun pass(
            direction: SyncDirection,
            vararg pages: List<CloudItem>,
            setUp: (FakeCloudProvider) -> Unit = {},
        ): State {
            val provider = FakeCloudProvider()
            provider.files.putAll(cloud)
            pages.toList().flatten().forEach { if (it.deleted) provider.files -= it.path else provider.files[it.path] = it.hash!!.removePrefix("hash-").toByteArray() }
            provider.deltaPages = (pages.toList().ifEmpty { listOf(emptyList()) }).mapIndexed { i, page -> page to "cursor-$passes-$i" }.also { passes++ }
            setUp(provider)
            SyncEngine(
                provider = provider,
                db = db,
                syncRoot = root,
                conflictPolicy = policy,
                reporter = ProgressReporter.Silent,
                syncDirection = direction,
                streamingReconciliation = streaming,
            ).syncOnce()
            cloud = provider.files.toMap()
            return State(
                local = Files.walk(root).use { w -> w.filter { it.isRegularFile() }.toList().associate { stamp("/" + root.relativize(it).toString().replace('\\', '/')) to it.readText() } }.toSortedMap(),
                rows = db.getAllEntries().associate { stamp(it.path) to if (it.isHydrated) "content" else "no content" }.toSortedMap(),
                cloud = cloud.entries.associate { stamp(it.key) to String(it.value) }.toSortedMap(),
                sent = (provider.uploadedPaths.map { "up $it" } + provider.deletedPaths.map { "del $it" } + provider.movedPaths.map { "mv $it" }).map(::stamp).sorted(),
            )
        }

        private fun stamp(path: String) = path.replace(Regex("""conflict-local-\d{8}T\d{6}"""), "conflict-local")

        override fun close() = db.close()
    }

    private fun file(
        path: String,
        content: String,
        version: Long = 0,
        id: String = "id-$path",
    ) = CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-28T12:00:00Z").plusSeconds(version), null, "hash-$content", null)

    private val a = file("/a", "a1")
    private val b = file("/b", "b1")
    private val aEdited = file("/a", "a22", 60)
    private val c = file("/c", "c1")
    private val p = listOf(file("/p", "p"))

    /** Runs [steps] on a mirror of `/a` and `/b` with the buffered and with the streaming gather; both must end every pass in the same state. */
    private suspend fun both(
        policy: ConflictPolicy = ConflictPolicy.KEEP_BOTH,
        steps: suspend Mirror.() -> List<State>,
    ): List<State> {
        val (buffered, streamed) =
            listOf(false, true).map { streaming ->
                Mirror(streaming, policy).use { it.pass(SyncDirection.BIDIRECTIONAL, listOf(a, b)); it.steps() }
            }
        assertEquals(buffered, streamed, "streamed and buffered")
        return streamed
    }

    @Test
    fun `an upload-only pass with streaming downloads nothing and replaces no local file`() =
        runTest {
            val state = both { edit("b", "my b"); listOf(pass(SyncDirection.UPLOAD, listOf(aEdited, c, b), p)) }.single()
            assertEquals(mapOf("/a" to "a1", "/b" to "my b"), state.local)
            assertEquals(listOf("up /b"), state.sent)
        }

    @Test
    fun `a download-only pass with streaming uploads no local edit`() =
        runTest {
            val state = both { edit("b", "my b"); listOf(pass(SyncDirection.DOWNLOAD, listOf(aEdited, c, b), p)) }.single()
            assertEquals(mapOf("/a" to "a22", "/b" to "my b", "/c" to "c1", "/p" to "p"), state.local)
            assertEquals(emptyList(), state.sent)
            assertEquals("b1", state.cloud["/b"])
        }

    @Test
    fun `the plan and the streamed transfers obey the same direction rule`() =
        runTest {
            val expected =
                mapOf(
                    SyncDirection.BIDIRECTIONAL to listOf("down /a", "down /c", "down /p", "up /b", "up /new"),
                    SyncDirection.UPLOAD to listOf("up /b", "up /new"),
                    SyncDirection.DOWNLOAD to listOf("down /a", "down /c", "down /p"),
                )
            for ((direction, transfers) in expected) {
                for (streaming in listOf(false, true)) {
                    Mirror(streaming, ConflictPolicy.KEEP_BOTH).use { mirror ->
                        mirror.pass(SyncDirection.BIDIRECTIONAL, listOf(a, b))
                        mirror.edit("b", "my b")
                        mirror.edit("new", "new here")
                        lateinit var provider: FakeCloudProvider
                        mirror.pass(direction, listOf(aEdited, c, b), p) { provider = it }
                        val seen = provider.downloadByIdCalls.map { "down ${it.second}" } + provider.uploadedPaths.map { "up $it" }
                        assertEquals(transfers, seen.sorted(), "$direction, streaming=$streaming")
                    }
                }
            }
        }

    @Test
    fun `a normal pass after a one-way streaming pass transfers what that pass left`() =
        runTest {
            val all = mapOf("/a" to "a22", "/b" to "my b", "/c" to "c1", "/p" to "p")
            for (direction in listOf(SyncDirection.UPLOAD, SyncDirection.DOWNLOAD)) {
                val state = both { edit("b", "my b"); listOf(pass(direction, listOf(aEdited, c, b), p), pass(SyncDirection.BIDIRECTIONAL)) }.last()
                assertEquals(all, state.local, "$direction")
                assertEquals(all, state.cloud, "$direction")
            }
        }

    @Test
    fun `an edit made after an upload-only pass does not replace the newer cloud version that pass left`() =
        runTest {
            for (next in listOf(SyncDirection.BIDIRECTIONAL, SyncDirection.UPLOAD)) {
                val states = both { listOf(pass(SyncDirection.UPLOAD, listOf(aEdited), p)).also { edit("a", "my a") } + pass(next) + pass(SyncDirection.BIDIRECTIONAL) }
                assertEquals("no content", states.first().rows["/a"])
                assertEquals("a22", states.last().cloud["/a"], "then $next: ${states.last()}")
                assertEquals(1, states.last().local.values.count { it == "my a" }, "then $next: ${states.last()}")
            }
        }

    @Test
    fun `a change on both sides ends as with the buffered gather and keeps the direction of a one-way pass`() =
        runTest {
            for (direction in listOf(SyncDirection.UPLOAD, SyncDirection.DOWNLOAD)) {
                for (policy in ConflictPolicy.entries) {
                    for (cloud in listOf(aEdited, file("/a", "a22", 2_000_000), a.copy(deleted = true))) {
                        val (oneWay, normal) = both(policy) { edit("a", "my a"); listOf(pass(direction, listOf(cloud), p), pass(SyncDirection.BIDIRECTIONAL)) }
                        if (direction == SyncDirection.UPLOAD) assertEquals(mapOf("/a" to "my a", "/b" to "b1"), oneWay.local, "$policy, $cloud")
                        if (direction == SyncDirection.DOWNLOAD) assertEquals(emptyList(), oneWay.sent, "$policy, $cloud")
                        assertEquals(normal.local, normal.cloud, "$direction, $policy, $cloud")
                    }
                }
            }
        }

    @Test
    fun `an edit that lands during a download-only pass is kept here and not sent`() =
        runTest {
            val state =
                both {
                    val late = { provider: FakeCloudProvider -> provider.beforeDownload = { if (it == "/a") edit("a", "late edit") } }
                    listOf(pass(SyncDirection.DOWNLOAD, listOf(aEdited), p, setUp = late))
                }.single()
            assertEquals(mapOf("/a" to "a22", "/a.conflict-local" to "late edit", "/b" to "b1", "/p" to "p"), state.local)
            assertEquals(emptyList(), state.sent)
        }

    @Test
    fun `an item that a later page moves or deletes leaves nothing in the wrong direction`() =
        runTest {
            val q = listOf(file("/q", "q"))
            for (direction in listOf(SyncDirection.UPLOAD, SyncDirection.DOWNLOAD)) {
                for (last in listOf(file("/d", "c1", id = c.id), c.copy(deleted = true), file("/b2", "b1", id = b.id), b.copy(deleted = true))) {
                    val state = both { edit("b", "my b"); listOf(pass(direction, listOf(c, b), p, q, listOf(last))) }.single()
                    if (direction == SyncDirection.UPLOAD) assertEquals(setOf("/a", "/b"), state.local.keys.filterNot { "conflict" in it }.toSet(), "$direction, $last")
                    if (direction == SyncDirection.DOWNLOAD && last != b.copy(deleted = true)) assertEquals(emptyList(), state.sent, "$direction, $last")
                }
            }
        }

    @Test
    fun `transfers in the direction of a one-way pass still start during the listing`() =
        runTest {
            val started = mutableListOf<String>()
            for (direction in listOf(SyncDirection.UPLOAD, SyncDirection.DOWNLOAD)) {
                Mirror(streaming = true, ConflictPolicy.KEEP_BOTH).use { mirror ->
                    mirror.pass(SyncDirection.BIDIRECTIONAL, listOf(a, b))
                    mirror.edit("b", "my b")
                    mirror.pass(direction, listOf(aEdited, b), p, listOf(c)) { provider ->
                        val done = if (direction == SyncDirection.UPLOAD) provider.uploadedPaths else provider.downloadByIdCalls
                        provider.suspendDuringDelta = {
                            if (provider.deltaCalls == 3) {
                                withContext(Dispatchers.IO) { withTimeout(30_000) { while (done.isEmpty()) yield() } }
                                started += "$direction ${provider.uploadedPaths} ${provider.downloadByIdCalls.map { it.second }}"
                            }
                        }
                    }
                }
            }
            assertEquals(listOf("UPLOAD [/b] []", "DOWNLOAD [] [/a]"), started)
        }
}
