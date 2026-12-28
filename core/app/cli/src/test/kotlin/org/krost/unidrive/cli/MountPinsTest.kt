package org.krost.unidrive.cli

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.hydration.HydrateResult
import org.krost.unidrive.hydration.HydrationError
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.time.Instant
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1450 B2, the daemon side of `pin` on a mount profile: a stored rule, applied eagerly. The
 * rows are a real state database; the download is a recording fake of `hydration.hydrate`.
 */
class MountPinsTest {
    private class Setup(val db: StateDatabase, val pins: MountPins, val hydrated: MutableList<String>, val scope: CoroutineScope) {
        fun pinned(path: String): Boolean = db.getEntry(path)?.isPinned == true

        /** Waits for the downloads the pins started. */
        suspend fun settle() {
            scope.coroutineContext.job.children.toList().forEach { it.join() }
        }
    }

    private fun withPins(
        budget: Long = 0,
        failing: Set<String> = emptySet(),
        pause: org.krost.unidrive.hydration.PauseGate? = null,
        answer: (suspend (String) -> HydrateResult)? = null,
        body: suspend (Setup) -> Unit,
    ) = runBlocking {
        val dir = TestScratch.directory("mount-pins")
        val db = StateDatabase(dir.resolve("state.db")).also { it.initialize() }
        val scope = CoroutineScope(coroutineContext + SupervisorJob(coroutineContext.job))
        val hydrated = Collections.synchronizedList(mutableListOf<String>())
        val hydrate: suspend (String) -> HydrateResult = { path ->
            hydrated += path
            answer?.invoke(path) ?: if (path in failing) HydrateResult.Failed(HydrationError.Generic("provider down")) else HydrateResult.Ok
        }
        try {
            for (path in listOf("/x/a.bin", "/x/b.bin", "/y/c.bin")) db.upsertEntry(row(path))
            db.upsertEntry(row("/x", folder = true))
            body(Setup(db, MountPins(db, hydrate, budget, scope, pause), hydrated, scope))
        } finally {
            scope.coroutineContext.job.cancel()
            db.close()
            dir.toFile().deleteRecursively()
        }
    }

    private fun row(
        path: String,
        folder: Boolean = false,
        size: Long = 800,
    ) = SyncEntry(
        path = path,
        remoteId = "id$path",
        remoteHash = null,
        remoteSize = if (folder) 0 else size,
        remoteModified = Instant.parse("2026-12-01T00:00:00Z"),
        localMtime = null,
        localSize = null,
        isFolder = folder,
        isPinned = false,
        isHydrated = false,
        lastSynced = Instant.parse("2026-12-01T00:00:00Z"),
    )

    private fun req(
        verb: String,
        pattern: String?,
    ) = if (pattern == null) """{"verb":"$verb"}""" else """{"verb":"$verb","pattern":"$pattern"}"""

    private fun String.json(): JsonObject = Json.parseToJsonElement(this).jsonObject

    @Test
    fun `pin through the daemon sets is_pinned on every matching row`() =
        withPins { s ->
            val reply = s.pins.pin(req(MountPins.PIN, "x/*")).json()
            assertEquals("true", reply["ok"]?.jsonPrimitive?.content, reply.toString())
            assertEquals(2, reply["pinned"]?.jsonPrimitive?.content?.toInt())
            assertTrue(s.pinned("/x/a.bin") && s.pinned("/x/b.bin"))
            assertFalse(s.pinned("/y/c.bin"), "a row the rule does not match")
            assertFalse(s.pinned("/x"), "a folder is never pinned")
            assertEquals(listOf("x/*" to true), s.db.getPinRules(), "the rule is stored")
        }

    @Test
    fun `a pin downloads the matching rows at once`() =
        withPins { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            s.settle()
            assertEquals(listOf("/x/a.bin", "/x/b.bin"), s.hydrated.sorted())
        }

    @Test
    fun `unpin clears is_pinned on the rows the rule pinned`() =
        withPins { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            val reply = s.pins.unpin(req(MountPins.UNPIN, "x/*")).json()
            assertEquals(2, reply["unpinned"]?.jsonPrimitive?.content?.toInt(), reply.toString())
            assertFalse(s.pinned("/x/a.bin") || s.pinned("/x/b.bin"))
            assertTrue(s.db.getPinRules().isEmpty())
        }

    @Test
    fun `unpin keeps is_pinned on a row another rule still matches`() =
        withPins { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            s.pins.pin(req(MountPins.PIN, "**/a.bin"))
            s.pins.unpin(req(MountPins.UNPIN, "x/*"))
            assertTrue(s.pinned("/x/a.bin"), "still pinned by **/a.bin")
            assertFalse(s.pinned("/x/b.bin"))
        }

    @Test
    fun `a row that arrives after the pin is pinned and downloaded`() =
        withPins { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            s.settle()
            s.db.upsertEntry(row("/x/new.bin"))
            s.pins.onRowsChanged(listOf("/x/new.bin"), full = false)
            s.settle()
            assertTrue(s.pinned("/x/new.bin"))
            assertTrue("/x/new.bin" in s.hydrated, s.hydrated.toString())
        }

    @Test
    fun `a pin past the cache budget still pins and reports the budget and the overshoot`() =
        withPins(budget = 1000) { s ->
            val reply = s.pins.pin(req(MountPins.PIN, "x/*")).json()
            assertEquals("true", reply["ok"]?.jsonPrimitive?.content, reply.toString())
            assertTrue(s.pinned("/x/a.bin") && s.pinned("/x/b.bin"), "pinned anyway")
            assertEquals(1600L, reply["pinned_bytes"]?.jsonPrimitive?.content?.toLong())
            assertEquals(1000L, reply["budget_bytes"]?.jsonPrimitive?.content?.toLong())
            assertEquals(600L, reply["over_by_bytes"]?.jsonPrimitive?.content?.toLong())
        }

    @Test
    fun `a pin within the budget or with an unlimited cache reports no overshoot`() {
        for (budget in listOf(0L, 10_000L)) {
            withPins(budget = budget) { s ->
                val reply = s.pins.pin(req(MountPins.PIN, "x/*")).json()
                assertNull(reply["over_by_bytes"], "budget $budget: $reply")
            }
        }
    }

    @Test
    fun `the stored rules are applied at start and the newly pinned files are returned for download`() =
        withPins { s ->
            // A rule an earlier pin left, as on a long-standing mount profile.
            s.db.addPinRule("y/*", pinned = true)
            assertEquals(listOf("/y/c.bin"), s.pins.applyAtStart())
            assertTrue(s.pinned("/y/c.bin"))
            assertTrue(s.hydrated.isEmpty(), "nothing is downloaded before the sweep")
        }

    @Test
    fun `the daemon logs its stored pin rules at start before it applies them`() =
        withPins { s ->
            s.db.addPinRule("y/*", pinned = true)
            s.db.addPinRule("y/big/*", pinned = false)
            val logger = org.slf4j.LoggerFactory.getLogger(MountPins::class.java) as ch.qos.logback.classic.Logger
            val appender = ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>().also { it.start() }
            logger.addAppender(appender)
            try {
                s.pins.applyAtStart()
            } finally {
                logger.detachAppender(appender)
            }
            val lines = appender.list.filter { "pin rules stored for this profile" in it.formattedMessage }.associate { it.level.toString() to it.formattedMessage }
            val hashes = listOf(org.krost.unidrive.io.LogPath.of("y/*"), "!" + org.krost.unidrive.io.LogPath.of("y/big/*"))
            assertTrue(hashes.all { it in lines.getValue("INFO") } && "y/" !in lines.getValue("INFO"), "INFO names each rule by its hash, an unpin rule by its \"!\": $lines")
            assertTrue("y/*" in lines.getValue("DEBUG") && "!y/big/*" in lines.getValue("DEBUG"), "$lines")
        }

    @Test
    fun `a daemon start applies the stored rules before the cache sweep and downloads after it`() =
        withPins { s ->
            s.db.addPinRule("y/*", pinned = true)
            var pinnedAtSweep = false
            var downloadsAtSweep = -1
            launchCacheStart(s.scope, kotlinx.coroutines.Dispatchers.IO, {
                pinnedAtSweep = s.pinned("/y/c.bin")
                downloadsAtSweep = s.hydrated.size
            }, s.pins).join()
            s.settle()
            assertTrue(pinnedAtSweep, "the sweep sees the row pinned, so it keeps the copy")
            assertEquals(0, downloadsAtSweep, "nothing is downloaded before the sweep")
            assertEquals(listOf("/y/c.bin"), s.hydrated)
        }

    private fun logged(block: suspend () -> Unit): List<ch.qos.logback.classic.spi.ILoggingEvent> {
        val appender = ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>().also { it.start() }
        val loggers = listOf(MountPins::class.java, PinDownloads::class.java).map { org.slf4j.LoggerFactory.getLogger(it) as ch.qos.logback.classic.Logger }
        loggers.forEach { it.addAppender(appender) }
        try {
            runBlocking { block() }
        } finally {
            loggers.forEach { it.detachAppender(appender) }
        }
        return appender.list.toList()
    }

    @Test
    fun `a start that finds no rule does not undo a pin that comes in meanwhile`() {
        // The start and a pin race on threads of their own; whatever order they run in, a stored rule has its rows pinned.
        repeat(200) { round ->
            withPins { s ->
                val start = s.scope.async(kotlinx.coroutines.Dispatchers.Default) { s.pins.applyAtStart() }
                val pin = s.scope.async(kotlinx.coroutines.Dispatchers.Default) { s.pins.pin(req(MountPins.PIN, "x/*")) }
                start.await()
                pin.await()
                assertTrue(s.pinned("/x/a.bin") && s.pinned("/x/b.bin"), "round $round: the pin's rows stay pinned")
            }
        }
    }

    @Test
    fun `a pause stops the pinned downloads and the resume takes them up again, said once`() {
        val gate = org.krost.unidrive.hydration.PauseGate()
        val events =
            logged {
                withPins(pause = gate, answer = { if (gate.isPaused) HydrateResult.Failed(HydrationError.Paused) else HydrateResult.Ok }) { s ->
                    gate.pause("metered", auto = true)
                    s.pins.pin(req(MountPins.PIN, "x/*"))
                    s.settle()
                    assertEquals(1, s.hydrated.size, "the batch stops at the first paused answer: ${s.hydrated}")
                    gate.resume()
                    s.settle()
                    assertEquals(listOf("/x/a.bin", "/x/b.bin"), s.hydrated.drop(1).sorted(), "the resume downloads what was left")
                }
            }
        assertEquals(1, events.count { "wait for the daemon to resume" in it.formattedMessage }, events.map { it.formattedMessage }.toString())
        assertTrue(events.none { it.level == ch.qos.logback.classic.Level.WARN }, "a pause is no failure")
    }

    @Test
    fun `a resume that lands while the transfer is aborted is not waited for`() {
        // The gate is paused when the transfer starts, but the resume fires before the batch requeues:
        // the files must be downloaded again at once, not parked for a resume that already happened.
        val gate = org.krost.unidrive.hydration.PauseGate()
        val events =
            logged {
                withPins(pause = gate, answer = { path ->
                    if (!gate.isPaused) HydrateResult.Ok
                    else {
                        gate.resume() // the resume lands while hydrate is aborting the transfer
                        HydrateResult.Failed(HydrationError.Paused)
                    }
                }) { s ->
                    gate.pause("metered", auto = true)
                    s.pins.pin(req(MountPins.PIN, "x/*"))
                    s.settle()
                    // The aborted file's transfer starts over, so it is asked twice; both files end up downloaded.
                    assertEquals(listOf("/x/a.bin", "/x/a.bin", "/x/b.bin"), s.hydrated.sorted(), "the resumed batch downloads every file")
                }
            }
        assertEquals(0, events.count { "wait for the daemon to resume" in it.formattedMessage }, "nothing waits for a resume that already happened")
    }

    @Test
    fun `unpin while downloads are queued stops them`() {
        val release = kotlinx.coroutines.CompletableDeferred<Unit>()
        withPins(answer = { path ->
            if (path == "/x/a.bin") release.await()
            HydrateResult.Ok
        }) { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            kotlinx.coroutines.yield()
            s.pins.unpin(req(MountPins.UNPIN, "x/*"))
            release.complete(Unit)
            s.settle()
            assertEquals(listOf("/x/a.bin"), s.hydrated, "the queued /x/b.bin is no longer wanted")
        }
    }

    @Test
    fun `a second trigger does not download a queued file twice`() {
        val release = kotlinx.coroutines.CompletableDeferred<Unit>()
        withPins(answer = { path ->
            if (path == "/x/a.bin") release.await()
            HydrateResult.Ok
        }) { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            kotlinx.coroutines.yield()
            s.pins.onRowsChanged(emptyList(), full = true)
            s.pins.pin(req(MountPins.PIN, "**/b.bin"))
            release.complete(Unit)
            s.settle()
            assertEquals(listOf("/x/a.bin", "/x/b.bin"), s.hydrated.sorted(), "each queued file once")
        }
    }

    @Test
    fun `a file that keeps failing is tried a bounded number of times and warned about once`() {
        val events =
            logged {
                withPins(failing = setOf("/x/a.bin", "/x/b.bin")) { s ->
                    s.pins.pin(req(MountPins.PIN, "x/*"))
                    s.settle()
                    repeat(5) {
                        s.pins.onRowsChanged(emptyList(), full = true)
                        kotlinx.coroutines.yield()
                        s.settle()
                    }
                    assertEquals(PinDownloads.MAX_FAILURES, s.hydrated.count { it == "/x/a.bin" }, s.hydrated.toString())
                }
            }
        assertEquals(2, events.count { it.level == ch.qos.logback.classic.Level.WARN }, "one WARN per path: ${events.map { it.formattedMessage }}")
    }

    @Test
    fun `a file written through the mount under a rule is pinned when its upload is queued`() =
        withPins { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            s.settle()
            // The mount's write: a row with the only copy, waiting for its upload.
            s.db.upsertEntry(row("/x/new.bin").copy(remoteId = null, isHydrated = true))
            s.pins.onEvent(org.krost.unidrive.hydration.HydrationEvent.Queued("/x/new.bin"))
            s.settle()
            assertTrue(s.pinned("/x/new.bin"), "pinned long before its copy can be reclaimed")
        }

    // ── error paths ──────────────────────────────────────────────────────────────────

    @Test
    fun `pin without a pattern or with an empty one is refused and stores nothing`() =
        withPins { s ->
            assertEquals("missing_pattern", s.pins.pin(req(MountPins.PIN, null)).json()["error"]?.jsonPrimitive?.content)
            assertEquals("invalid_pattern", s.pins.pin(req(MountPins.PIN, "")).json()["error"]?.jsonPrimitive?.content)
            assertTrue(s.db.getPinRules().isEmpty())
        }

    @Test
    fun `unpin of a rule that is not stored is refused and changes nothing`() =
        withPins { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            assertEquals("no_such_rule", s.pins.unpin(req(MountPins.UNPIN, "y/*")).json()["error"]?.jsonPrimitive?.content)
            assertTrue(s.pinned("/x/a.bin"))
            assertEquals(listOf("x/*" to true), s.db.getPinRules())
        }

    @Test
    fun `a pinned file whose download fails stays pinned and the others are downloaded`() =
        withPins(failing = setOf("/x/a.bin")) { s ->
            s.pins.pin(req(MountPins.PIN, "x/*"))
            s.settle()
            assertTrue(s.pinned("/x/a.bin"), "kept for the next start")
            assertTrue("/x/b.bin" in s.hydrated)
            assertTrue("/x/a.bin" in s.pins.applyAtStart(), "the next start downloads it again")
        }
}
