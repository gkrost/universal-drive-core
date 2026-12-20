package org.krost.unidrive.hydration

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.model.UploadDigest
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * #968: `hydration.set_times {path, mtime_ms}` sets a time on a file that is already in sync, through the provider and without
 * an upload, and records the item the provider answers, so the next listing reads as no change and the next hydration.list
 * lists that time. Every refusal changes nothing and asks no provider.
 */
class MountSetTimesTest {
    private val db = StateDatabase(TestScratch.directory("ud-set-times").resolve("state.db")).also { it.initialize() }
    private val recorded = Instant.parse("2026-03-28T12:00:00Z")
    private val wanted = 1_588_748_889_000L // 2020-05-06T07:08:09Z

    /** A provider that changes times in place and answers the item with a new write token. */
    private class TimeProvider(
        val answer: suspend (remoteId: String, path: String, modified: Instant, ifMatch: String?) -> CapabilityResult<CloudItem> = { id, path, modified, _ ->
            CapabilityResult.Success(CloudItem(id = id, name = path.substringAfterLast('/'), path = path, size = 5, isFolder = false, modified = modified, created = null, hash = "h", mimeType = null, version = "etag-after"))
        },
        private val inner: FakeCloudProvider = FakeCloudProvider(),
        override val listsSettableTime: Boolean = true,
    ) : CloudProvider by inner {
        val calls = mutableListOf<Triple<String, Instant, String?>>()

        override fun capabilities(): Set<Capability> = inner.capabilities() + Capability.SetModifiedTime

        override suspend fun setModifiedTime(
            remoteId: String,
            remotePath: String,
            modified: Instant,
            ifMatch: String?,
        ): CapabilityResult<CloudItem> {
            calls += Triple(remotePath, modified, ifMatch)
            return answer(remoteId, remotePath, modified, ifMatch)
        }
    }

    private var paused = false
    private val pending = mutableSetOf<String>()
    private val events = mutableListOf<HydrationEvent>()

    private fun setTimes(provider: CloudProvider) =
        MountSetTimes(db, provider, { paused }, { it in pending }, { it.startsWith("/.Trash") }, { it.endsWith(".tmp") }, { events += it })

    private fun row(
        path: String,
        remoteId: String? = "id-$path",
        isFolder: Boolean = false,
        editBase: String? = null,
    ) = SyncEntry(
        path = path, remoteId = remoteId, remoteHash = "h", remoteSize = 5, remoteModified = recorded, localMtime = null, localSize = null,
        isFolder = isFolder, isPinned = false, isHydrated = false, lastSynced = recorded, editBase = editBase, remoteVersion = "etag-before",
    ).also { db.upsertEntry(it) }

    private fun request(
        path: String,
        mtime: Any? = wanted,
    ) = """{"verb":"hydration.set_times","path":"$path"${if (mtime == null) "" else ""","mtime_ms":$mtime"""}}"""

    private fun entry(path: String): SyncEntry = checkNotNull(db.getEntry(path)) { "no row at $path" }

    @AfterTest
    fun close() = db.close()

    @Test
    fun `the time reaches the provider and the row records the item it answers`() =
        runBlocking {
            row("/docs/a.txt").let { db.upsertEntry(it.copy(uploadDigest = UploadDigest("sha", it.remoteVersionKey))) }
            val provider = TimeProvider()

            val reply = setTimes(provider).handle(request("/docs/a.txt"))

            assertEquals("""{"ok":true,"mtime_ms":$wanted}""", reply)
            // Guarded by the write token of the version the row records.
            assertEquals<List<Triple<String, Instant, String?>>>(listOf(Triple("/docs/a.txt", Instant.ofEpochMilli(wanted), "etag-before")), provider.calls)
            val after = entry("/docs/a.txt")
            assertEquals(Instant.ofEpochMilli(wanted), after.remoteModified)
            assertEquals("etag-after", after.remoteVersion)
            assertEquals("local", after.changedBy)
            assertEquals(after.remoteVersionKey, after.uploadDigest?.versionKey, "the upload digest names the version the change made")
            assertEquals(listOf<HydrationEvent>(HydrationEvent.ViewInvalidated(paths = listOf("/docs/a.txt"))), events)
        }

    @Test
    fun `the reply names the time the provider holds, which may be rounded`() =
        runBlocking {
            row("/a.txt")
            val rounded = Instant.parse("2020-05-06T07:08:09Z")
            val provider = TimeProvider(answer = { id, path, _, _ -> CapabilityResult.Success(CloudItem(id = id, name = "a.txt", path = path, size = 5, isFolder = false, modified = rounded, created = null, hash = "h", mimeType = null, version = "v2")) })

            assertEquals("""{"ok":true,"mtime_ms":${rounded.toEpochMilli()}}""", setTimes(provider).handle(request("/a.txt", wanted + 123)))
            assertEquals(rounded, entry("/a.txt").remoteModified)
        }

    @Test
    fun `a row that holds the time already asks no provider`() =
        runBlocking {
            row("/a.txt")
            val provider = TimeProvider()

            assertEquals("""{"ok":true,"mtime_ms":${recorded.toEpochMilli()}}""", setTimes(provider).handle(request("/a.txt", recorded.toEpochMilli())))
            assertTrue(provider.calls.isEmpty())
        }

    @Test
    fun `a provider whose listing time is not the writable one is asked even when the row holds the time`() =
        runBlocking {
            row("/a.txt") // remoteModified = the service's time B; the writable metadata time may still be A
            val provider = TimeProvider(listsSettableTime = false)

            setTimes(provider).handle(request("/a.txt", recorded.toEpochMilli()))
            assertEquals<List<Triple<String, Instant, String?>>>(listOf(Triple("/a.txt", recorded, "etag-before")), provider.calls)
            assertEquals("etag-after", entry("/a.txt").remoteVersion, "the row records the item the provider answers")
            setTimes(provider).handle(request("/a.txt", recorded.toEpochMilli()))
            assertEquals(2, provider.calls.size) // the provider's own check makes the repeat a no-op, not the handler's shortcut
        }

    @Test
    fun `an item naming other bytes is not adopted`() =
        runBlocking {
            row("/a.txt")
            val provider = TimeProvider(answer = { id, path, m, _ -> CapabilityResult.Success(CloudItem(id = id, name = "a.txt", path = path, size = 9, isFolder = false, modified = m, created = null, hash = "other", mimeType = null, version = "v9")) })

            setTimes(provider).handle(request("/a.txt"))

            val after = entry("/a.txt")
            assertEquals(recorded, after.remoteModified)
            assertEquals("h", after.remoteHash)
            assertEquals("etag-before", after.remoteVersion)
        }

    @Test
    fun `the refusals change nothing and ask no provider`() =
        runBlocking {
            row("/a.txt")
            row("/folder", isFolder = true)
            row("/new.txt", remoteId = null)
            row("/edited.txt", editBase = "etag-before")
            row("/queued.txt").also { pending += it.path }
            row("/.Trash/t.txt")
            row("/skip.tmp")
            val provider = TimeProvider()
            val verb = setTimes(provider)
            val cases =
                listOf(
                    """{"verb":"hydration.set_times","mtime_ms":$wanted}""" to "missing_path",
                    request("/a/../b.txt") to "invalid_path",
                    request("/a.txt", mtime = null) to "missing_mtime_ms",
                    request("/a.txt", mtime = "\"soon\"") to "invalid_mtime_ms",
                    request("/a.txt", mtime = "1.5") to "invalid_mtime_ms",
                    request("/a.txt", mtime = "253402300800000") to "invalid_mtime_ms",
                    request("/nothing.txt") to "unknown_path",
                    request("/folder") to "path_is_folder",
                    request("/.Trash/t.txt") to "read_only",
                    request("/skip.tmp") to "excluded",
                    request("/new.txt") to "busy",
                    request("/edited.txt") to "busy",
                    request("/queued.txt") to "busy",
                )
            for ((line, token) in cases) assertEquals("""{"ok":false,"error":"$token"}""", verb.handle(line), line)
            paused = true
            assertEquals("""{"ok":false,"error":"paused"}""", verb.handle(request("/a.txt")))
            assertTrue(provider.calls.isEmpty())
            assertEquals(recorded, entry("/a.txt").remoteModified)
            assertTrue(events.isEmpty())
        }

    @Test
    fun `a provider without the capability answers unsupported and the row stays`() =
        runBlocking {
            row("/a.txt")
            val verb = setTimes(FakeCloudProvider())

            assertEquals(false, verb.supported)
            assertEquals("""{"ok":false,"error":"unsupported"}""", verb.handle(request("/a.txt")))
            assertEquals(recorded, entry("/a.txt").remoteModified)
            assertTrue(events.isEmpty())
        }

    @Test
    fun `a conflict and a provider failure change nothing`() =
        runBlocking {
            row("/a.txt")
            val conflict = TimeProvider(answer = { _, _, _, _ -> throw RemoteConflictException("moved on") })
            val failing = TimeProvider(answer = { _, _, _, _ -> throw ProviderException("Graph said no at https://example.test/x?token=secret") })

            assertEquals("""{"ok":false,"error":"conflict"}""", setTimes(conflict).handle(request("/a.txt")))
            val failed = setTimes(failing).handle(request("/a.txt"))
            assertTrue(failed.startsWith("""{"ok":false,"error":"provider_error","message":"""), failed)
            assertTrue("secret" !in failed, failed)
            assertEquals(recorded, entry("/a.txt").remoteModified)
            assertNull(entry("/a.txt").changedBy)
            assertTrue(events.isEmpty())
        }

    @Test
    fun `a row a listing moved on meanwhile is left as the listing wrote it`() =
        runBlocking {
            row("/a.txt")
            val provider =
                TimeProvider(answer = { id, path, m, _ ->
                    // The poll delivers the item while the provider is asked.
                    db.upsertEntry(entry(path).copy(remoteVersion = "etag-poll", remoteModified = m))
                    CapabilityResult.Success(CloudItem(id = id, name = "a.txt", path = path, size = 5, isFolder = false, modified = m, created = null, hash = "h", mimeType = null, version = "etag-after"))
                })

            assertEquals("""{"ok":true,"mtime_ms":$wanted}""", setTimes(provider).handle(request("/a.txt")))
            assertEquals("etag-poll", entry("/a.txt").remoteVersion)
        }

    private fun infoLines(block: () -> Unit): List<String> {
        val logger = LoggerFactory.getLogger(MountSetTimes::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        val level = logger.level
        logger.level = Level.INFO
        logger.addAppender(appender)
        try {
            block()
        } finally {
            logger.detachAppender(appender)
            logger.level = level
        }
        return appender.list.filter { it.level == Level.INFO }.map { it.formattedMessage }
    }

    @Test
    fun `the log names a row that moved on meanwhile as such`() {
        row("/docs/a.txt")
        val provider =
            TimeProvider(answer = { id, path, m, _ ->
                db.upsertEntry(entry(path).copy(remoteVersion = "etag-poll"))
                CapabilityResult.Success(CloudItem(id = id, name = "a.txt", path = path, size = 5, isFolder = false, modified = m, created = null, hash = "h", mimeType = null, version = "etag-after"))
            })

        val lines = infoLines { runBlocking { setTimes(provider).handle(request("/docs/a.txt")) } }

        val line = lines.single { "set_times" in it }
        assertTrue("the row moved on meanwhile" in line, line)
        assertTrue(LogPath.of("/docs/a.txt") in line, line)
        assertFalse("/docs/a.txt" in line, line)
    }

    @Test
    fun `the log names an item with other bytes as such and not as a row that moved on`() {
        row("/docs/a.txt")
        val provider = TimeProvider(answer = { id, path, m, _ -> CapabilityResult.Success(CloudItem(id = id, name = "a.txt", path = path, size = 9, isFolder = false, modified = m, created = null, hash = "other", mimeType = null, version = "v9")) })

        val lines = infoLines { runBlocking { setTimes(provider).handle(request("/docs/a.txt")) } }

        val line = lines.single { "set_times" in it }
        assertTrue("other bytes" in line, line)
        assertFalse("moved on" in line, line)
        assertTrue(LogPath.of("/docs/a.txt") in line, line)
        assertFalse("/docs/a.txt" in line, line)
    }

    @Test
    fun `an edit begun while the provider is asked keeps its base, so its upload meets the changed version as a conflict`() =
        runBlocking<Unit> {
            row("/a.txt")
            val cloud = FakeCloudProvider().apply { metadataOverride["/a.txt"] = item("/a.txt", "etag-before") }
            val provider =
                TimeProvider(inner = cloud, answer = { _, path, m, _ ->
                    // open_write lands while the PATCH is in flight: it marks the edit from the version the row records.
                    assertTrue(db.markEdited(path, "etag-before"))
                    cloud.metadataOverride[path] = item(path, "etag-after", m)
                    CapabilityResult.Success(item(path, "etag-after", m))
                })

            assertEquals("""{"ok":true,"mtime_ms":$wanted}""", setTimes(provider).handle(request("/a.txt")))

            val after = entry("/a.txt")
            assertEquals("etag-before", after.editBase, "the edit keeps the version it started from")
            assertEquals("etag-before", after.remoteVersion, "the edited row is not moved under the edit")
            // The upload's If-Match (MountEngine.uploadMountWriteFromCache) names the base; the cloud holds the time change's eTag.
            val ifMatch = after.ifMatchFor(after.editBase, providerReportsVersions = true)
            assertEquals("etag-before", ifMatch)
            val bytes = TestScratch.file("ud-set-times-race", ".txt").also { Files.writeString(it, "edited") }
            assertFailsWith<RemoteConflictException> { cloud.upload(bytes, "/a.txt", "id-/a.txt", ifMatch, null) }
        }

    private fun item(
        path: String,
        version: String,
        modified: Instant = recorded,
    ) = CloudItem(id = "id-$path", name = path.substringAfterLast('/'), path = path, size = 5, isFolder = false, modified = modified, created = null, hash = "h", mimeType = null, version = version)
}
