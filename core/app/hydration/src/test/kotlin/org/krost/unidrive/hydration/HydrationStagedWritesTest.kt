package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.WriteAttemptState
import org.krost.unidrive.sync.acceptWriteAttempt
import org.krost.unidrive.sync.writeAttempts
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1850: only an accepted `open_write` commits an edit of an existing file. `open_write_begin`
 * stages its file beside the cache; a begin nobody handed over is never uploaded, read as the file or lost, and a write
 * refused before its acceptance puts nothing at the cache path. Every stop here reopens the same state.db file and the
 * same cache folder; the provider refuses a replace whose `If-Match` is not its item's hash.
 *
 * If this class is removed or loosened, the three reproductions of the issue silently return: a refused edit or an
 * emptied copy going over the cloud's version at the next start, and a finished download replacing an accepted edit.
 */
class HydrationStagedWritesTest {
    private class Daemon(
        val base: Path,
        val provider: MemProvider,
    ) {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val db = StateDatabase(base.resolve("state.db")).also { it.initialize() }
        val engine =
            testHost(
                provider = provider,
                db = db,
                syncRoot = Files.createDirectories(base.resolve("root")),
                cacheRoot = base.resolve("cache"),
                cacheKey = "profile",
                verifyIntegrity = provider.hashAlgorithm() != null,
            )
        val hydration = HydrationImpl(engine, db, recoveryUploadScope = scope, maxUploadAttempts = 1)
        val completed = CopyOnWriteArrayList<HydrationEvent.Completed>()
        private val collector = scope.launch { hydration.events.collect { if (it is HydrationEvent.Completed) completed += it } }

        fun cache(path: String): Path = engine.resolveCachePath(path)

        fun cloud(path: String): String? = provider.remote[path]?.decodeToString()

        suspend fun stop() {
            withTimeout(10_000) { hydration.shutdownUploads(200) }
            collector.cancel()
            scope.cancel()
            db.close()
        }
    }

    private class HashingMemProvider : MemProvider() {
        override fun hashAlgorithm(): HashAlgorithm = HashAlgorithm.Sha256Hex
    }

    // One daemon start over a state.db and cache: settles the staged writes before it serves, as the daemon does.
    private fun start(
        base: Path,
        provider: MemProvider,
    ): Daemon = Daemon(base, provider).also { it.hydration.settleStagedWrites() }

    private fun base(name: String): Path = TestScratch.directory("staged-writes-$name")

    // A cloud file with its row written by an enumeration; hydrated too when [hydrated].
    private suspend fun Daemon.cloudFile(
        path: String,
        bytes: String,
        hydrated: Boolean,
    ) {
        provider.seed(path, bytes.toByteArray())
        MountEngine.over(engine).enumerateRemoteIntoState(false)
        if (hydrated) {
            assertIs<OpenResult.Ok>(hydration.openForRead("conn", "r", path))
            hydration.closeReadHandle("conn", "r")
        }
    }

    // Another device replaced the file, and a poll told the engine.
    private suspend fun Daemon.replacedElsewhere(
        path: String,
        bytes: String,
        token: String,
    ) {
        provider.remote[path] = bytes.toByteArray()
        provider.items[path] = provider.items.getValue(path).copy(hash = token, size = bytes.length.toLong())
        MountEngine.over(engine).enumerateRemoteIntoState(false)
    }

    // The file was deleted and another one created under the same name. The fake names an item's id and hash by its path,
    // so they are given their own: a replaced file is another item, at another version.
    private suspend fun MemProvider.replacedUnderSameName(
        path: String,
        bytes: String,
    ) {
        delete(path)
        seed(path, bytes.toByteArray())
        items[path] = items.getValue(path).copy(id = "id-new", hash = "h-new")
    }

    private suspend fun Daemon.begin(
        path: String,
        handle: String? = "w",
    ): Path = assertIs<OpenResult.Ok>(hydration.openWriteBegin("conn", path, handle)).cachePath

    private suspend fun Daemon.handOver(
        path: String,
        staged: Path,
        handle: String = "w",
        baseEtag: String? = null,
    ): OpenResult = hydration.openForWrite("conn", handle, path, staged, baseEtag)

    private suspend fun Daemon.read(path: String): String {
        val read = assertIs<OpenResult.Ok>(hydration.openForRead("conn", "r2", path))
        return Files.readString(read.cachePath).also { hydration.closeReadHandle("conn", "r2") }
    }

    private suspend fun Daemon.awaitCloud(
        path: String,
        bytes: String,
    ) = withTimeout(10_000) { while (cloud(path) != bytes) delay(10) }

    // The cloud holds the bytes before the engine has written the row and emitted the event: wait for the event itself.
    private suspend fun Daemon.awaitCompleted(handle: String): HydrationEvent.Completed =
        withTimeout(10_000) {
            var seen = completed.firstOrNull { it.handleId == handle }
            while (seen == null) {
                delay(10)
                seen = completed.firstOrNull { it.handleId == handle }
            }
            seen
        }

    // Reproduction 1: the row is at version B, the client edits from A and is refused. Nothing replays the refused edit.
    @Test
    fun `a refused edit is not sent over the newer version at the next start`() {
        for (hydrated in listOf(true, false)) {
            runBlocking {
                val base = base("refused-$hydrated")
                val provider = MemProvider().apply { enforceIfMatch = true }
                val first = start(base, provider)
                first.cloudFile("/f.txt", "version A", hydrated)
                val tokenOfA = provider.items.getValue("/f.txt").hash
                first.replacedElsewhere("/f.txt", "version B", "h-B")
                val staged = first.begin("/f.txt")
                Files.writeString(staged, "the edit")

                assertEquals(OpenResult.Failed(HydrationError.Conflict), first.handOver("/f.txt", staged, baseEtag = tokenOfA))

                assertEquals("version B", first.cloud("/f.txt"))
                assertTrue(first.completed.none { it.direction == HydrationEvent.Completed.Direction.UPLOAD }, "no upload was queued for a refused write: ${first.completed}")
                first.stop()

                val second = start(base, provider)
                try {
                    assertEquals(0, second.hydration.replayPendingUploads(), "a refused write owes nothing")
                    assertNull(second.db.getEntry("/f.txt")?.editBase, "no base is stored for it")
                    assertEquals("version B", second.cloud("/f.txt"), "version B stands")
                    assertEquals(0, provider.uploadAttempts.get(), "and nothing was asked of the provider")
                    val served = second.read("/f.txt")
                    assertFalse("the edit" in served, "a read never serves the refused edit as the file")
                    if (!hydrated) assertEquals("version B", served)
                    assertEquals("the edit", Files.readString(staged), "the refused bytes are kept where they were written")
                } finally {
                    second.stop()
                }
            }
        }
    }

    // The same without a client token, as the Linux mount hands over: the base is the one the begin observed.
    @Test
    fun `a hand-over after a poll moved the row is refused without a client token and replays nothing`() = runBlocking {
        val base = base("refused-no-token")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val first = start(base, provider)
        first.cloudFile("/f.txt", "version A", hydrated = true)
        val staged = first.begin("/f.txt")
        Files.writeString(staged, "the edit")
        first.replacedElsewhere("/f.txt", "version B", "h-B")

        assertEquals(OpenResult.Failed(HydrationError.Conflict), first.handOver("/f.txt", staged))

        assertNull(first.db.getEntry("/f.txt")?.editBase)
        first.stop()
        val second = start(base, provider)
        try {
            assertEquals(0, second.hydration.replayPendingUploads())
            assertEquals("version B", second.cloud("/f.txt"))
            assertEquals(0, provider.uploadAttempts.get())
        } finally {
            second.stop()
        }
    }

    // Reproduction 2: a begin, then the daemon stops before the hand-over. The cloud's file is not emptied, across two
    // restarts, whether the copy was hydrated or not and whether the writer got nothing or part of its bytes down.
    @Test
    fun `a begun write nobody handed over is never uploaded at the next start`() {
        for (hydrated in listOf(true, false)) {
            for (written in listOf("", "part of an ed")) {
                runBlocking {
                    val base = base("abandoned-$hydrated-${written.length}")
                    val provider = MemProvider().apply { enforceIfMatch = true }
                    val first = start(base, provider)
                    first.cloudFile("/f.txt", "the whole file", hydrated)
                    val staged = first.begin("/f.txt")
                    Files.writeString(staged, written)
                    first.stop() // a kill, a crash or an ordinary stop

                    var daemon = start(base, provider)
                    try {
                        assertEquals(0, daemon.hydration.replayPendingUploads(), "nothing was handed over")
                        assertEquals("the whole file", daemon.cloud("/f.txt"), "the cloud's file is whole")
                        assertEquals("the whole file", daemon.read("/f.txt"), "and so is what a read serves")
                        daemon.stop()
                        daemon = start(base, provider)
                        assertEquals(0, daemon.hydration.replayPendingUploads(), "the second start replays nothing either")
                        assertEquals("the whole file", daemon.cloud("/f.txt"))
                        assertEquals(0, provider.uploadAttempts.get(), "zero uploads across two restarts")
                        assertNull(daemon.db.getEntry("/f.txt")?.editBase)
                        assertEquals(written, Files.readString(staged), "the bytes stay staged, for recovery")
                        val kept = daemon.hydration.writeAttempts().recoverable.single()
                        assertEquals("unsubmitted", kept.reason)
                        assertEquals(staged.toString(), kept.file)
                    } finally {
                        daemon.stop()
                    }
                }
            }
        }
    }

    // The comment's sequence, download first: the copy is gone, a read starts a download, the edit is handed over after
    // it landed. The edit must reach the provider — an ok answered over a skipped upload of the old bytes loses it.
    @Test
    fun `a hand-over after a download refreshed the missing copy publishes over it and uploads the edit`() = runBlocking {
        val base = base("download-first")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            Files.delete(daemon.cache("/f.txt")) // the copy went missing
            val staged = daemon.begin("/f.txt")
            Files.writeString(staged, "the edit")
            val reached = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            provider.downloadReached = reached
            provider.downloadRelease = release
            val read = daemon.scope.async { daemon.hydration.openForRead("conn", "r", "/f.txt") }
            reached.await()
            release.complete(Unit)
            assertIs<OpenResult.Ok>(read.await())
            assertEquals("the cloud's", Files.readString(daemon.cache("/f.txt")), "the download refreshed the readable copy")

            val handed = assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))

            assertEquals(daemon.cache("/f.txt"), handed.cachePath)
            daemon.awaitCloud("/f.txt", "the edit")
            assertEquals("the edit", Files.readString(daemon.cache("/f.txt")))
            val done = daemon.awaitCompleted("w")
            assertTrue(done.ok)
            assertFalse(done.skipped == true, "the edit was sent, not skipped as bytes the cloud already holds")
            assertEquals(listOf("h-/f.txt"), provider.uploadIfMatch.toList(), "conditional on the version the edit began from")
        } finally {
            daemon.stop()
        }
    }

    // The comment's sequence the other way round: the hand-over is accepted while the download runs. The finished
    // download must neither replace the accepted bytes nor clear their note; a read meanwhile serves the edit.
    @Test
    fun `a download that ends after the hand-over was accepted gives way to the accepted edit`() = runBlocking {
        val base = base("hand-over-first")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            Files.delete(daemon.cache("/f.txt"))
            val staged = daemon.begin("/f.txt")
            Files.writeString(staged, "the edit")
            val uploadGate = CompletableDeferred<Unit>()
            provider.uploadGate = uploadGate
            val reached = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            provider.downloadReached = reached
            provider.downloadRelease = release
            val read = daemon.scope.async { daemon.hydration.openForRead("conn", "r", "/f.txt") }
            reached.await()

            assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))
            assertEquals("h-/f.txt", daemon.db.getEntry("/f.txt")?.editBase, "the edit is noted from the version it began from")

            release.complete(Unit) // the download ends after the acceptance
            assertIs<OpenResult.Ok>(read.await())
            assertEquals("the edit", Files.readString(daemon.cache("/f.txt")), "the finished download did not replace the accepted edit")
            assertEquals("the edit", daemon.read("/f.txt"), "and a read serves the edit, not the stale download")
            assertEquals("h-/f.txt", daemon.db.getEntry("/f.txt")?.editBase, "nor cleared its note")
            assertEquals("the cloud's", daemon.cloud("/f.txt"), "the upload still waits")

            uploadGate.complete(Unit)
            daemon.awaitCloud("/f.txt", "the edit")
            assertEquals(listOf("h-/f.txt"), provider.uploadIfMatch.toList())
            assertTrue(daemon.awaitCompleted("w").ok)
        } finally {
            daemon.stop()
        }
    }

    // The same with a download that fails its integrity check: its deletion of the cache copy gives way too.
    @Test
    fun `a download that fails its integrity check after the acceptance leaves the accepted edit`() = runBlocking {
        val base = base("integrity-after-acceptance")
        val provider = HashingMemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = false) // the seeded hash is no SHA-256: the check fails
            val staged = daemon.begin("/f.txt")
            Files.writeString(staged, "the edit")
            val uploadGate = CompletableDeferred<Unit>()
            provider.uploadGate = uploadGate
            val reached = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            provider.downloadReached = reached
            provider.downloadRelease = release
            val read = daemon.scope.async { daemon.hydration.openForRead("conn", "r", "/f.txt") }
            reached.await()

            assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))

            release.complete(Unit)
            assertIs<OpenResult.Failed>(read.await(), "the download itself is refused")
            assertEquals("the edit", Files.readString(daemon.cache("/f.txt")), "the refused download did not delete the accepted copy")
            assertEquals("h-/f.txt", daemon.db.getEntry("/f.txt")?.editBase)

            uploadGate.complete(Unit)
            daemon.awaitCloud("/f.txt", "the edit")
        } finally {
            daemon.stop()
        }
    }

    // Interrupted between the acceptance record and the move: the next start finishes the publication and sends the edit.
    @Test
    fun `a stop after the acceptance and before the move is finished by the next start`() = runBlocking {
        val base = base("stop-accepted")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val first = start(base, provider)
        first.cloudFile("/f.txt", "the cloud's", hydrated = true)
        val staged = first.begin("/f.txt")
        Files.writeString(staged, "the edit")
        val open = first.db.writeAttempts(WriteAttemptState.OPEN).single()
        assertNotNull(first.db.acceptWriteAttempt(open.copy(fileKey = fileKeyOf(staged)?.toString()), open.base), "the acceptance was recorded")
        assertNull(first.db.getEntry("/f.txt")?.editBase, "but the row not yet written")
        first.stop()

        val second = start(base, provider)
        try {
            assertEquals("the edit", Files.readString(second.cache("/f.txt")), "the start moved the accepted file onto the cache path")
            assertEquals("h-/f.txt", second.db.getEntry("/f.txt")?.editBase)
            assertEquals(1, second.hydration.replayPendingUploads(), "the replay offers it")
            second.awaitCloud("/f.txt", "the edit")
            assertEquals(listOf("h-/f.txt"), provider.uploadIfMatch.toList())
            assertFalse(Files.exists(staged))
        } finally {
            second.stop()
        }
    }

    // Interrupted between the move and the row's write: the start recognises the installed file and completes the note.
    @Test
    fun `a stop after the move and before the row was written is finished by the next start`() = runBlocking {
        val base = base("stop-moved")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val first = start(base, provider)
        first.cloudFile("/f.txt", "the cloud's", hydrated = true)
        val staged = first.begin("/f.txt")
        Files.writeString(staged, "the edit")
        val open = first.db.writeAttempts(WriteAttemptState.OPEN).single()
        first.db.acceptWriteAttempt(open.copy(fileKey = fileKeyOf(staged)?.toString()), open.base)
        Files.move(staged, first.cache("/f.txt"), java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        assertNull(first.db.getEntry("/f.txt")?.editBase)
        first.stop()

        val second = start(base, provider)
        try {
            assertEquals("h-/f.txt", second.db.getEntry("/f.txt")?.editBase, "the installed file was recognised as the accepted one")
            assertEquals(1, second.hydration.replayPendingUploads(), "and the replay offers it")
            second.awaitCloud("/f.txt", "the edit")
        } finally {
            second.stop()
        }
    }

    // Interrupted as above, but the path names another file by the next start: the bytes are kept aside, nothing is sent.
    @Test
    fun `a stop before the row was written, with the path taken by another file since, keeps the bytes aside`() = runBlocking {
        val base = base("stop-moved-other-row")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val first = start(base, provider)
        first.cloudFile("/f.txt", "the cloud's", hydrated = true)
        val staged = first.begin("/f.txt")
        Files.writeString(staged, "the edit")
        val open = first.db.writeAttempts(WriteAttemptState.OPEN).single()
        first.db.acceptWriteAttempt(open.copy(fileKey = fileKeyOf(staged)?.toString()), open.base)
        Files.move(staged, first.cache("/f.txt"), java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        first.provider.replacedUnderSameName("/f.txt", "a new file")
        first.db.deleteEntry("/f.txt")
        MountEngine.over(first.engine).enumerateRemoteIntoState(false)
        first.stop()

        val second = start(base, provider)
        try {
            assertEquals(0, second.hydration.replayPendingUploads(), "nothing is sent for a path that is another file now")
            assertNull(second.db.getEntry("/f.txt")?.editBase)
            val kept = second.hydration.writeAttempts().recoverable.single()
            assertEquals("target_gone", kept.reason)
            assertEquals("the edit", Files.readString(Path.of(assertNotNull(kept.file))))
            assertEquals(0, provider.uploadAttempts.get())
        } finally {
            second.stop()
        }
    }

    // Interrupted after the row was written and before the upload was queued: the replay sends the accepted edit.
    @Test
    fun `a stop between the row's write and the queue leaves the edit to the replay`() = runBlocking {
        val base = base("stop-before-queue")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val first = start(base, provider)
        first.cloudFile("/f.txt", "the cloud's", hydrated = true)
        val staged = first.begin("/f.txt")
        Files.writeString(staged, "the edit")
        provider.uploadGate = CompletableDeferred() // the upload never leaves
        assertIs<OpenResult.Ok>(first.handOver("/f.txt", staged))
        assertEquals("h-/f.txt", first.db.getEntry("/f.txt")?.editBase)
        first.stop()
        provider.uploadGate = null

        val second = start(base, provider)
        try {
            assertEquals(1, second.hydration.replayPendingUploads())
            second.awaitCloud("/f.txt", "the edit")
            assertEquals(listOf("h-/f.txt"), provider.uploadIfMatch.toList(), "only the replay reached the provider, from the noted base")
        } finally {
            second.stop()
        }
    }

    // A reply the client never got: the same hand-over again finds the same attempt and queues no second upload.
    @Test
    fun `a repeated hand-over after a lost reply submits nothing more`() = runBlocking {
        val base = base("lost-reply")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            val staged = daemon.begin("/f.txt")
            Files.writeString(staged, "the edit")
            val gate = CompletableDeferred<Unit>()
            provider.uploadGate = gate
            assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))
            withTimeout(10_000) { while (!daemon.hydration.hasUploadSlot("/f.txt")) delay(10) }

            val again = assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))

            assertEquals(daemon.cache("/f.txt"), again.cachePath)
            gate.complete(Unit)
            daemon.awaitCloud("/f.txt", "the edit")
            withTimeout(10_000) { while (daemon.hydration.hasUploadSlot("/f.txt")) delay(10) }
            assertEquals(1, provider.uploadAttempts.get(), "one upload, not two")
            assertEquals("h-/f.txt", provider.uploadIfMatch.single())
        } finally {
            daemon.stop()
        }
    }

    // Two writers on one file: each has its own staged file, and the last hand-over is what the cloud holds.
    @Test
    fun `two writers of one file each keep their own staged file and the last hand-over lands`() = runBlocking {
        val base = base("two-writers")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            val first = daemon.begin("/f.txt", handle = "w1")
            val second = daemon.begin("/f.txt", handle = "w2")
            assertTrue(first != second, "each begin stages a file of its own")
            Files.writeString(first, "first writer")
            Files.writeString(second, "second writer")
            val gate = CompletableDeferred<Unit>()
            provider.uploadGate = gate
            assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", first, handle = "w1"))
            assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", second, handle = "w2"))
            assertEquals("second writer", Files.readString(daemon.cache("/f.txt")), "the later hand-over took the cache path")
            gate.complete(Unit)
            daemon.awaitCloud("/f.txt", "second writer")
            withTimeout(10_000) { while (daemon.hydration.hasUploadSlot("/f.txt")) delay(10) }
            assertEquals("second writer", daemon.cloud("/f.txt"))
            assertTrue(provider.remote.keys.none { it.startsWith("/f.conflict-local-") }, "the later save needs no conflict copy: ${provider.remote.keys}")
            assertFalse(Files.exists(first))
            assertFalse(Files.exists(second))
        } finally {
            daemon.stop()
        }
    }

    // The cloud moved on between the acceptance and the transfer: the provider's own refusal is the conflict it was.
    @Test
    fun `a cloud change between the acceptance and the upload is a conflict at the provider`() = runBlocking {
        val base = base("moved-after-acceptance")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            val staged = daemon.begin("/f.txt")
            Files.writeString(staged, "the edit")
            val gate = CompletableDeferred<Unit>()
            provider.uploadGate = gate
            assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))
            provider.remote["/f.txt"] = "another device".toByteArray()
            provider.items["/f.txt"] = provider.items.getValue("/f.txt").copy(hash = "h-other", size = 14)
            gate.complete(Unit)

            val done = withTimeout(10_000) {
                var seen: HydrationEvent.Completed? = null
                while (seen == null) {
                    delay(10)
                    seen = daemon.completed.firstOrNull { it.handleId == "w" }
                }
                seen
            }
            assertEquals(HydrationError.Conflict, done.error)
            assertEquals("another device", daemon.cloud("/f.txt"), "the newer cloud version stands")
            withTimeout(10_000) { while (provider.remote.keys.none { it.startsWith("/f.conflict-local-") }) delay(10) }
            assertEquals("the edit", provider.remote.keys.filter { it.startsWith("/f.conflict-local-") }.map { daemon.cloud(it) }.single(), "the edit is kept as a conflict copy")
        } finally {
            daemon.stop()
        }
    }

    // An explicitly handed-over empty file is an edit like any other.
    @Test
    fun `an empty file that is handed over is uploaded as the file's new content`() = runBlocking {
        val base = base("empty-positive-control")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            val staged = daemon.begin("/f.txt")
            val gate = CompletableDeferred<Unit>()
            provider.uploadGate = gate
            assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))
            assertEquals("h-/f.txt", daemon.db.getEntry("/f.txt")?.editBase, "the empty write is noted as owed")
            gate.complete(Unit)
            daemon.awaitCloud("/f.txt", "")
        } finally {
            daemon.stop()
        }
    }

    // A rename carries the begun write with its row; the hand-over names the new path and publishes there.
    @Test
    fun `a begun write follows a rename of its file and is published under the new name`() = runBlocking {
        val base = base("rename")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            val staged = daemon.begin("/f.txt")
            Files.writeString(staged, "the edit")

            assertEquals(RenameResult.Ok, daemon.hydration.rename("/f.txt", "/g.txt"))
            assertIs<OpenResult.Ok>(daemon.handOver("/g.txt", staged))

            daemon.awaitCloud("/g.txt", "the edit")
            assertNull(daemon.cloud("/f.txt"))
            assertEquals("the edit", Files.readString(daemon.cache("/g.txt")))
        } finally {
            daemon.stop()
        }
    }

    // The file was replaced under its name while a registered handle held the begun write: the write is kept, as a
    // deleted-while-open edit is (gkrost/universal-drive-core#1767) — a conflict copy — and the new file is not written over.
    // A repeated hand-over of it (the mount's release after its fsync) is answered ok again.
    @Test
    fun `a begun write of a file replaced under its name is kept as a conflict copy and a repeated hand-over stands`() = runBlocking {
        val base = base("recreated")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            val staged = daemon.begin("/f.txt")
            Files.writeString(staged, "the edit")
            provider.replacedUnderSameName("/f.txt", "a new file")
            MountEngine.over(daemon.engine).enumerateRemoteIntoState(false)

            val handed = assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))

            assertTrue(handed.cachePath != daemon.cache("/f.txt"), "the write landed under a name of its own")
            withTimeout(10_000) { while (provider.remote.keys.none { it.startsWith("/f.conflict-local-") }) delay(10) }
            val conflict = provider.remote.keys.single { it.startsWith("/f.conflict-local-") }
            daemon.awaitCloud(conflict, "the edit")
            assertEquals("a new file", daemon.cloud("/f.txt"), "the file that took the name stands")
            assertFalse(Files.exists(staged), "the staged file was consumed")
            withTimeout(10_000) { while (daemon.hydration.hasUploadSlot(conflict)) delay(10) }

            val again = assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))
            assertEquals(handed.cachePath, again.cachePath)
            assertFalse(daemon.hydration.hasUploadSlot(conflict), "the repeated hand-over queues no second upload")
            assertEquals(1, provider.uploadAttempts.get())
        } finally {
            daemon.stop()
        }
    }

    // The same without a registered handle: nothing brings the write back, its bytes belong to no row and are refused.
    @Test
    fun `a bare begun write of a file replaced under its name is refused and kept`() = runBlocking {
        val base = base("recreated-bare")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            val staged = daemon.begin("/f.txt", handle = null)
            Files.writeString(staged, "the edit")
            provider.replacedUnderSameName("/f.txt", "a new file")
            MountEngine.over(daemon.engine).enumerateRemoteIntoState(false)

            assertEquals(OpenResult.Failed(HydrationError.UnknownPath), daemon.handOver("/f.txt", staged, handle = "w"))

            assertEquals("a new file", daemon.cloud("/f.txt"))
            assertEquals("the edit", Files.readString(staged), "kept for recovery")
            val kept = daemon.hydration.writeAttempts().recoverable.single()
            assertEquals("target_gone", kept.reason)
            assertEquals(staged.toString(), kept.file)
            assertEquals(0, provider.uploadAttempts.get())
        } finally {
            daemon.stop()
        }
    }

    // With a handle and without: both begins stage, both hand-overs publish.
    @Test
    fun `a bare begin and a registered one are both staged and published by their hand-over`() = runBlocking {
        val base = base("bare-and-registered")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/a.txt", "the cloud's", hydrated = false)
            daemon.cloudFile("/b.txt", "the cloud's", hydrated = false)
            val bare = daemon.begin("/a.txt", handle = null)
            val registered = daemon.begin("/b.txt", handle = "w")
            assertFalse(daemon.hydration.handles.isOpen("/a.txt"))
            assertTrue(daemon.hydration.handles.isOpen("/b.txt"))
            Files.writeString(bare, "edit a")
            Files.writeString(registered, "edit b")
            assertIs<OpenResult.Ok>(daemon.handOver("/a.txt", bare, handle = "h1"))
            assertIs<OpenResult.Ok>(daemon.handOver("/b.txt", registered, handle = "w"))
            daemon.awaitCloud("/a.txt", "edit a")
            daemon.awaitCloud("/b.txt", "edit b")
        } finally {
            daemon.stop()
        }
    }

    // The notes an engine before the staged writes left cannot say whether their copy is a save or an abandoned begin:
    // the first start moves them out of the cache and sends nothing.
    @Test
    fun `an edit noted by an earlier version is moved out of the cache at the first start and nothing is sent`() = runBlocking {
        val base = base("legacy")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val first = Daemon(base, provider) // an earlier engine's run: it never settled the staged writes
        first.cloudFile("/f.txt", "the cloud's", hydrated = true)
        Files.writeString(first.cache("/f.txt"), "an edit of the old engine")
        val row = assertNotNull(first.db.getEntry("/f.txt"))
        first.db.upsertEntry(row.copy(editBase = "h-/f.txt"))
        first.stop()

        val second = start(base, provider)
        try {
            assertEquals(0, second.hydration.replayPendingUploads(), "an ambiguous copy is not sent")
            assertEquals("the cloud's", second.cloud("/f.txt"))
            assertNull(second.db.getEntry("/f.txt")?.editBase)
            val kept = second.hydration.writeAttempts().recoverable.single()
            assertEquals("legacy", kept.reason)
            assertEquals("an edit of the old engine", Files.readString(Path.of(assertNotNull(kept.file))))
            assertEquals("the cloud's", second.read("/f.txt"), "a read brings the cloud's version")
            assertEquals(0, provider.uploadAttempts.get())
        } finally {
            second.stop()
        }
    }

    // The listing and the drop: by id and the revision the listing gave; in flight is busy; a published copy goes only
    // while it is still that edit.
    @Test
    fun `uploads attempts lists and drops by id and revision`() = runBlocking {
        val base = base("drop")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            daemon.cloudFile("/g.txt", "the cloud's g", hydrated = true)
            val refused = daemon.begin("/f.txt", handle = "wf")
            Files.writeString(refused, "a refused edit")
            daemon.replacedElsewhere("/f.txt", "version B", "h-B")
            assertEquals(OpenResult.Failed(HydrationError.Conflict), daemon.handOver("/f.txt", refused, handle = "wf"))
            val accepted = daemon.begin("/g.txt", handle = "wg")
            Files.writeString(accepted, "an accepted edit")
            val gate = CompletableDeferred<Unit>()
            provider.uploadGate = gate
            assertIs<OpenResult.Ok>(daemon.handOver("/g.txt", accepted, handle = "wg"))

            val listed = daemon.hydration.writeAttempts()
            val kept = listed.recoverable.single()
            assertEquals("conflict", kept.reason)
            assertEquals(refused.toString(), kept.file)
            val taken = listed.accepted.single()
            assertEquals("/g.txt", taken.path)
            assertEquals("published", taken.state)
            assertEquals("h-/g.txt", taken.base)

            assertEquals(DropAttemptResult.Busy, daemon.hydration.dropWriteAttempt(taken.id, taken.rev), "an upload in flight is not dropped")
            assertEquals(DropAttemptResult.Stale, daemon.hydration.dropWriteAttempt(kept.id, kept.rev + 1), "another revision is stale")
            assertEquals(DropAttemptResult.Unknown, daemon.hydration.dropWriteAttempt("wa-nobody", 1))
            assertTrue(Files.exists(refused))

            assertEquals(DropAttemptResult.Dropped, daemon.hydration.dropWriteAttempt(kept.id, kept.rev))

            assertFalse(Files.exists(refused), "a dropped refused edit's bytes are gone")
            assertTrue(daemon.hydration.writeAttempts().recoverable.isEmpty())
            assertEquals(listOf(taken), daemon.hydration.writeAttempts().accepted, "the accepted one is untouched")
            gate.complete(Unit)
            daemon.awaitCloud("/g.txt", "an accepted edit")
            withTimeout(10_000) { while (daemon.hydration.hasUploadSlot("/g.txt")) delay(10) }
        } finally {
            daemon.stop()
        }
    }

    // A published edit whose upload failed: dropping it removes the copy that is still that edit, and the row owes nothing.
    @Test
    fun `dropping a published edit whose upload failed clears its copy and its note`() = runBlocking {
        val base = base("drop-published")
        val provider = MemProvider().apply { enforceIfMatch = true }
        val daemon = start(base, provider)
        try {
            daemon.cloudFile("/f.txt", "the cloud's", hydrated = true)
            val staged = daemon.begin("/f.txt")
            Files.writeString(staged, "a failing edit")
            provider.uploadFailure = org.krost.unidrive.ProviderException("refused")
            assertIs<OpenResult.Ok>(daemon.handOver("/f.txt", staged))
            withTimeout(10_000) { while (daemon.hydration.hasUploadSlot("/f.txt")) delay(10) }
            val taken = daemon.hydration.writeAttempts().accepted.single()
            assertEquals("/f.txt", taken.path)

            assertEquals(DropAttemptResult.Dropped, daemon.hydration.dropWriteAttempt(taken.id, taken.rev))

            assertFalse(Files.exists(daemon.cache("/f.txt")), "the copy of the dropped edit is gone")
            assertNull(daemon.db.getEntry("/f.txt")?.editBase, "and the row owes nothing")
            assertEquals("the cloud's", daemon.cloud("/f.txt"))
        } finally {
            daemon.stop()
        }
        provider.uploadFailure = null
        val second = start(base, provider)
        try {
            assertEquals(0, second.hydration.replayPendingUploads())
            assertEquals("the cloud's", second.read("/f.txt"))
        } finally {
            second.stop()
        }
    }
}
