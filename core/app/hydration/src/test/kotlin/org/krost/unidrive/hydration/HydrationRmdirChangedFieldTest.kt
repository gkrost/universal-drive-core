package org.krost.unidrive.hydration

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.ipc.NotEmptyReply
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.minutes

/**
 * gkrost/universal-drive-core#1853: recursive rmdir refused `remote_changed` without naming which field moved,
 * treated an eTag-only move as a change when content bytes were proven equal, and treated omitted listing fields
 * as moves.
 */
class HydrationRmdirChangedFieldTest {
    private class Env(
        val provider: MemProvider,
        val db: StateDatabase,
        val engine: MountHost,
        val hydration: HydrationImpl,
        val listResponses: MutableList<List<CloudItem>>,
    )

    private suspend fun seededFolder(
        version: String? = "etag-v1",
        contentId: String? = "quickxor:abc|16",
        hash: String? = "SUiCCgCAAAAAAAAAEAAAAAAAAAA=",
        size: Long = 16L,
        modified: Instant = Instant.parse("2027-01-01T10:13:34Z"),
        fileName: String = "sample.tif",
    ): Env {
        val delegate = MemProvider()
        delegate.seedFolder("/dir")
        val path = "/dir/$fileName"
        val bytes = ByteArray(size.toInt()) { it.toByte() }
        delegate.remote[path] = bytes
        delegate.items[path] =
            CloudItem(
                id = "id-$path",
                name = fileName,
                path = path,
                size = size,
                isFolder = false,
                modified = modified,
                created = modified,
                hash = hash,
                contentId = contentId,
                version = version,
                mimeType = "image/tiff",
            )
        val listResponses = mutableListOf<List<CloudItem>>()
        val wrapper =
            object : CloudProvider by delegate {
                override suspend fun listChildren(path: String): List<CloudItem> {
                    delegate.listCalls += path
                    return if (listResponses.isNotEmpty()) {
                        if (listResponses.size > 1) listResponses.removeAt(0) else listResponses.first()
                    } else {
                        delegate.items.values.filter { it.path.substringBeforeLast('/') == path.trimEnd('/') }
                    }
                }
            }
        val db = StateDatabase(TestScratch.directory("ud-1853-db").resolve("state.db"))
        db.initialize()
        val engine =
            testHost(
                provider = wrapper,
                db = db,
                syncRoot = TestScratch.directory("ud-1853-root"),
                cacheRoot = TestScratch.directory("ud-1853-cache"),
                cacheKey = "ud-1853-isolated-profile",
            )
        engine.enumerateRemoteIntoState(reset = false)
        delegate.listCalls.clear()
        val hydration = HydrationImpl(engine, db)
        return Env(delegate, db, engine, hydration, listResponses)
    }

    @Test
    fun rmdir_refuses_on_a_changed_child_and_names_the_field() =
        runTest(timeout = 5.minutes) {
            val env = seededFolder()
            val item = env.provider.items.getValue("/dir/sample.tif")
            env.listResponses += listOf(item.copy(size = item.size + 4))

            val refused = assertIs<RmdirResult.NotEmpty>(env.hydration.rmdir("/dir", recursive = true))

            assertEquals(UnobservedChildException.CHANGED, refused.reason)
            assertEquals("/dir/sample.tif", refused.child)
            assertEquals(listOf("size"), refused.changedFields)
            val wire = NotEmptyReply(reason = refused.reason, child = refused.child, changedFields = refused.changedFields.ifEmpty { null }).encode()
            val parsed = Json.parseToJsonElement(wire).jsonObject
            assertEquals(listOf("size"), parsed["changed_fields"]!!.jsonArray.map { it.jsonPrimitive.content })
            assertTrue(env.provider.deleted.isEmpty(), "nothing may be deleted in the cloud")
            assertNotNull(env.db.getEntry("/dir/sample.tif"))
        }

    @Test
    fun rmdir_passes_when_only_the_etag_moved() =
        runTest(timeout = 5.minutes) {
            val env = seededFolder(version = "etag-v1")
            val item = env.provider.items.getValue("/dir/sample.tif")
            env.listResponses += listOf(item.copy(version = "etag-v2"))

            val result = env.hydration.rmdir("/dir", recursive = true)

            assertIs<RmdirResult.Ok>(result)
            assertEquals(listOf("/dir"), env.provider.deleted)
            assertNull(env.db.getEntry("/dir/sample.tif"))
        }

    @Test
    fun rmdir_passes_when_the_listing_omits_the_hash() =
        runTest(timeout = 5.minutes) {
            val env = seededFolder()
            val item = env.provider.items.getValue("/dir/sample.tif")
            env.listResponses += listOf(item.copy(hash = null, contentId = null))

            val result = env.hydration.rmdir("/dir", recursive = true)

            assertIs<RmdirResult.Ok>(result)
            assertEquals(listOf("/dir"), env.provider.deleted)
            assertNull(env.db.getEntry("/dir/sample.tif"))
        }

    @Test
    fun rmdir_passes_when_the_listing_omits_the_modified_time() =
        runTest(timeout = 5.minutes) {
            val env = seededFolder()
            val item = env.provider.items.getValue("/dir/sample.tif")
            env.listResponses += listOf(item.copy(modified = null))

            val result = env.hydration.rmdir("/dir", recursive = true)

            assertIs<RmdirResult.Ok>(result)
            assertEquals(listOf("/dir"), env.provider.deleted)
            assertNull(env.db.getEntry("/dir/sample.tif"))
        }

    // The eTag moved and nothing came with it: equal bytes are no change, but a version alone proves nothing.
    @Test
    fun rmdir_refuses_when_only_the_version_moved_and_nothing_proves_the_bytes() =
        runTest(timeout = 5.minutes) {
            val env = seededFolder()
            val item = env.provider.items.getValue("/dir/sample.tif")
            env.listResponses += listOf(item.copy(version = "etag-v2", hash = null, contentId = null))

            val refused = assertIs<RmdirResult.NotEmpty>(env.hydration.rmdir("/dir", recursive = true))

            assertEquals(UnobservedChildException.CHANGED, refused.reason)
            assertEquals(listOf("version"), refused.changedFields)
            assertEquals(listOf("/dir", "/dir"), env.provider.listCalls, "one retry from a fresh listing, then the refusal")
            assertTrue(env.provider.deleted.isEmpty(), "nothing may be deleted in the cloud")
        }

    // A hash that still matches covers a moved version, not a moved time.
    @Test
    fun rmdir_refuses_when_the_time_moved_however_the_hash_matches() =
        runTest(timeout = 5.minutes) {
            val env = seededFolder()
            val item = env.provider.items.getValue("/dir/sample.tif")
            env.listResponses += listOf(item.copy(version = "etag-v2", modified = Instant.parse("2027-01-02T10:13:34Z")))

            val refused = assertIs<RmdirResult.NotEmpty>(env.hydration.rmdir("/dir", recursive = true))

            assertEquals(listOf("modified", "version"), refused.changedFields)
            assertTrue(env.provider.deleted.isEmpty(), "nothing may be deleted in the cloud")
        }

    @Test
    fun rmdir_refusal_is_observable() =
        runTest(timeout = 5.minutes) {
            val logger = LoggerFactory.getLogger(HydrationImpl::class.java) as Logger
            val appender = ListAppender<ILoggingEvent>().also { it.start() }
            logger.addAppender(appender)
            try {
                val env = seededFolder(fileName = "secret-sample.tif")
                val item = env.provider.items.getValue("/dir/secret-sample.tif")
                env.listResponses += listOf(item.copy(size = 42L, hash = "other-hash-value"))

                val refused = assertIs<RmdirResult.NotEmpty>(env.hydration.rmdir("/dir", recursive = true))

                assertEquals(UnobservedChildException.CHANGED, refused.reason)
                assertEquals(listOf("size", "hash"), refused.changedFields)
                val line = appender.list.map { it.formattedMessage }.firstOrNull { it.contains("reason=remote_changed") }
                assertNotNull(line, "expected a refusal log line with reason=remote_changed; got: ${appender.list.map { it.formattedMessage }}")
                assertTrue(line.contains("changed_fields=[size, hash]"), "expected changed_fields in log line: $line")
                assertTrue(line.contains("size("), "expected size value shapes in log line: $line")
                assertTrue(line.contains("hash("), "expected hash value shapes in log line: $line")
                assertFalse(line.contains("secret-sample.tif"), "clear-text path must not appear in log line: $line")
            } finally {
                logger.detachAppender(appender)
            }
        }

    @Test
    fun rmdir_retries_once_from_fresh_listing_and_passes_when_transient() =
        runTest(timeout = 5.minutes) {
            val env = seededFolder()
            val item = env.provider.items.getValue("/dir/sample.tif")
            env.listResponses += listOf(item.copy(size = 99L))
            env.listResponses += listOf(item)

            val result = env.hydration.rmdir("/dir", recursive = true)

            assertIs<RmdirResult.Ok>(result)
            assertEquals(listOf("/dir", "/dir"), env.provider.listCalls, "expected exactly one retry from a fresh listing")
            assertEquals(listOf("/dir"), env.provider.deleted)
        }

    @Test
    fun rmdir_retries_once_and_still_refuses_when_change_is_real() =
        runTest(timeout = 5.minutes) {
            val env = seededFolder()
            val item = env.provider.items.getValue("/dir/sample.tif")
            env.listResponses += listOf(item.copy(hash = "different-hash"))

            val refused = assertIs<RmdirResult.NotEmpty>(env.hydration.rmdir("/dir", recursive = true))

            assertEquals(UnobservedChildException.CHANGED, refused.reason)
            assertEquals("/dir/sample.tif", refused.child)
            assertEquals(listOf("hash"), refused.changedFields)
            assertEquals(listOf("/dir", "/dir"), env.provider.listCalls, "expected exactly one retry before refusing")
            assertTrue(env.provider.deleted.isEmpty(), "nothing may be deleted in the cloud")
            assertNotNull(env.db.getEntry("/dir/sample.tif"))
        }
}
