package org.krost.unidrive.hydration

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull

@OptIn(ExperimentalCoroutinesApi::class)
class HydrationCompletedEntryTest {
    // gkrost/unidrive-cli#437: the completed event carries the row the upload committed, as hydration.stat answers it, so the
    // client does not list the row to learn its etag, modified time and content id.
    @Test
    fun `a Completed upload event carries the settled row`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "edited bytes") }
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForWrite("conn1", "h-row", "/doc.txt", cacheFile)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h-row" }
        val entry = assertNotNull(completed.entry, "an upload that landed names its row")
        assertEquals("/doc.txt", entry.path)
        assertEquals(false, entry.pendingUpload, "the row is read after the upload's slot is released")
        assertEquals((env.hydration.stat("/doc.txt") as StatResult.Ok).entry, entry, "the same entry hydration.stat answers")
        assertFalse(completed.skipped)
        collector.cancel()
    }

    @Test
    fun `a download completed event carries no row`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForRead("conn1", "h-read", "/doc.txt")
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h-read" }
        assertNull(completed.entry)
        assertNull(completed.landedEtag)
        assertNull(completed.landedContentId)
        collector.cancel()
    }

    @Test
    fun `a completed upload reports its own landed_etag and content_id even when another version overwrites the row before the post-read`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, reportsItemVersions = true)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "own bytes") }
        env.providerForTest.uploadAnswerOverride = { path, bytes ->
            org.krost.unidrive.CloudItem(
                id = "uploaded-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = bytes.size.toLong(),
                isFolder = false,
                modified = java.time.Instant.parse("2026-04-01T10:00:00Z"),
                created = null,
                hash = "h-own",
                mimeType = null,
                version = "v-own",
                contentId = "cid-own",
            )
        }
        // Simulate a concurrent refresh committing another device's version between upload end and withLandedRow().
        env.hydration.slotReleaseWindow = {
            env.stateDb.upsert(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/doc.txt",
                    remoteId = "uploaded-/doc.txt",
                    remoteHash = "h-other",
                    remoteVersion = "v-other",
                    remoteContentId = "cid-other",
                    remoteSize = 9L,
                    remoteModified = java.time.Instant.parse("2026-04-01T10:05:00Z"),
                    localMtime = 1000L,
                    localSize = 9L,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = java.time.Instant.parse("2026-04-01T10:05:00Z"),
                    cacheBacked = true,
                ),
            )
        }
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForWrite("conn1", "h-race", "/doc.txt", cacheFile)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h-race" }
        assertEquals("v-other", completed.entry?.etag, "precondition: the post-read saw the other device's version")
        assertEquals("v-own", completed.landedEtag, "landed_etag must come from the upload response, never the post-read")
        assertEquals("cid-own", completed.landedContentId, "content_id must come from the upload response")
        val wire = serialiseHydrationEvent(completed)
        assertEquals(true, wire.contains(""""landed_etag":"v-own""""), "wire must carry landed_etag: $wire")
        assertEquals(true, wire.contains(""""content_id":"cid-own""""), "wire must carry content_id: $wire")
        collector.cancel()
    }

    @Test
    fun `a completed upload falls back to hash when the provider reports no version`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, reportsItemVersions = false)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "own bytes") }
        env.providerForTest.uploadAnswerOverride = { path, bytes ->
            org.krost.unidrive.CloudItem(
                id = "uploaded-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = bytes.size.toLong(),
                isFolder = false,
                modified = java.time.Instant.parse("2026-04-01T10:00:00Z"),
                created = null,
                hash = "hash-only-1",
                mimeType = null,
                version = null,
                contentId = "cid-hash",
            )
        }
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForWrite("conn1", "h-hash", "/doc.txt", cacheFile)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h-hash" }
        assertEquals("hash-only-1", completed.landedEtag)
        assertEquals("cid-hash", completed.landedContentId)
        collector.cancel()
    }

    @Test
    fun `a skipped upload reports the landed_etag and content_id of the unchanged cloud version`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, reportsItemVersions = true)
        val bytes = "same bytes".toByteArray()
        val sha256 = java.security.MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }
        val fixedTime = java.time.Instant.parse("2026-03-28T12:00:00Z")
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.write(it, bytes) }
        env.stateDb.upsert(
            org.krost.unidrive.sync.model.SyncEntry(
                path = "/doc.txt",
                remoteId = "id-/doc.txt",
                remoteHash = "h-same",
                remoteVersion = "v-same",
                remoteContentId = "cid-same",
                remoteSize = bytes.size.toLong(),
                remoteModified = fixedTime,
                localMtime = java.nio.file.Files.getLastModifiedTime(cacheFile).toMillis(),
                localSize = bytes.size.toLong(),
                localHash = sha256,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = fixedTime,
                cacheBacked = true,
            ),
        )
        env.syncEngine.seedRemoteContent("/doc.txt", "same bytes")
        env.providerForTest.metadataSizes["/doc.txt"] = bytes.size.toLong()
        env.providerForTest.metadataHash = "h-same"
        env.providerForTest.metadataVersion = "v-same"
        env.providerForTest.metadataContentId = "cid-same"
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForWrite("conn1", "h-skip", "/doc.txt", cacheFile)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h-skip" }
        assertEquals(true, completed.skipped, "unchanged bytes must skip the upload")
        assertEquals("v-same", completed.landedEtag)
        assertEquals("cid-same", completed.landedContentId)
        assertEquals(0, env.syncEngine.uploadAttempts(), "nothing should be sent")
        collector.cancel()
    }

    @Test
    fun `a completed upload omits landed_etag when the row vanished in flight`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, reportsItemVersions = true)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "vanishing bytes") }
        env.providerForTest.uploadAnswerOverride = { path, bytes ->
            // Simulate row deleted while upload was in flight.
            env.stateDb.deleteRow("/doc.txt")
            org.krost.unidrive.CloudItem(
                id = "uploaded-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = bytes.size.toLong(),
                isFolder = false,
                modified = java.time.Instant.parse("2026-04-01T10:00:00Z"),
                created = null,
                hash = "h-gone",
                mimeType = null,
                version = "v-gone",
                contentId = "cid-gone",
            )
        }
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForWrite("conn1", "h-gone", "/doc.txt", cacheFile)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h-gone" }
        assertEquals(true, completed.ok)
        assertNull(completed.landedEtag, "landed_etag must be omitted when the row vanished in flight")
        assertNull(completed.landedContentId, "content_id must be omitted when the row vanished in flight")
        val wire = serialiseHydrationEvent(completed)
        assertFalse(wire.contains("landed_etag"), "wire must omit landed_etag: $wire")
        assertFalse(wire.contains("content_id"), "wire must omit content_id: $wire")
        collector.cancel()
    }

    @Test
    fun `a completed upload omits landed_etag when the provider names no version or hash`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, reportsItemVersions = false)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "no version") }
        env.providerForTest.uploadAnswerOverride = { path, bytes ->
            org.krost.unidrive.CloudItem(
                id = "uploaded-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = bytes.size.toLong(),
                isFolder = false,
                modified = java.time.Instant.parse("2026-04-01T10:00:00Z"),
                created = null,
                hash = null,
                mimeType = null,
                version = null,
                contentId = null,
            )
        }
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForWrite("conn1", "h-novers", "/doc.txt", cacheFile)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h-novers" }
        assertEquals(true, completed.ok)
        assertNull(completed.landedEtag)
        assertNull(completed.landedContentId)
        val wire = serialiseHydrationEvent(completed)
        assertFalse(wire.contains("landed_etag"), "wire must omit landed_etag: $wire")
        assertFalse(wire.contains("content_id"), "wire must omit content_id: $wire")
        collector.cancel()
    }

    @Test
    fun `a completed upload names content_id without landed_etag when the provider names only a content id`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, reportsItemVersions = false)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "id only") }
        env.providerForTest.uploadAnswerOverride = { path, bytes ->
            org.krost.unidrive.CloudItem(
                id = "uploaded-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = bytes.size.toLong(),
                isFolder = false,
                modified = java.time.Instant.parse("2026-04-01T10:00:00Z"),
                created = null,
                hash = null,
                mimeType = null,
                version = null,
                contentId = "cid-only",
            )
        }
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForWrite("conn1", "h-cid", "/doc.txt", cacheFile)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h-cid" }
        assertEquals(true, completed.ok)
        val wire = Json.parseToJsonElement(serialiseHydrationEvent(completed)).jsonObject
        assertEquals("cid-only", wire["content_id"]?.jsonPrimitive?.content, "wire: $wire")
        assertFalse("landed_etag" in wire, "wire must omit landed_etag: $wire")
        collector.cancel()
    }
}
