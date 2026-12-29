package org.krost.unidrive.sync

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/**
 * gkrost/unidrive-cli#1333: what a `sync.subscribe` subscriber is handed between [IpcSyncStream.emit] and its socket, on virtual
 * time with a recording writer. Each test pins one invariant of the stream:
 *
 * - no line is lost without a `lost` line: not at the shared stage, not at a repeat subscribe, not between the dump and the
 *   registration;
 * - a `lost` line stands where its gap is, and lines keep the order they were emitted in;
 * - the state dump comes before every live line;
 * - no line is handed over twice, and a line whose state the dump already shows is not handed over after it.
 *
 * If any of these tests is deleted or loosened, the invariant in its name silently regresses.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class IpcSyncStreamLossTest {
    // What the writers wrote, as "connection:line". A write of [holdOn] waits for [gate], like a socket nobody reads.
    private class Recorder {
        val lines = mutableListOf<String>()
        var holdOn: String? = null
        val gate = CompletableDeferred<Unit>()

        suspend fun write(
            connectionId: String,
            line: String,
        ): Boolean {
            if (line == holdOn) withContext(NonCancellable) { gate.await() }
            lines += "$connectionId:$line"
            return true
        }

        fun of(connectionId: String) = lines.filter { it.startsWith("$connectionId:") }.map { it.substringAfter(':') }
    }

    private val lost1 = """{"event":"lost","since_last":1}"""

    // The state a line steps to: wholesale, from nothing (the tests' own states carry only the profile).
    private fun state(profile: String): (IpcServer.SyncState?) -> IpcServer.SyncState = { IpcServer.SyncState(profile = profile) }

    @Test
    fun a_line_the_shared_stage_refuses_is_reported_as_lost_to_every_subscriber() =
        runTest {
            val rec = Recorder()
            val stream = IpcSyncStream(capacity = 2)
            stream.start(backgroundScope, rec::write)
            stream.subscribeNow("a")
            stream.subscribeNow("b")
            stream.emit("1")
            stream.emit("2")
            assertFalse(stream.emit("3"), "the stage holds two lines and refuses the third")
            runCurrent()
            stream.emit("4")
            runCurrent()

            assertEquals(listOf("1", "2", lost1, "4"), rec.of("a"))
            assertEquals(listOf("1", "2", lost1, "4"), rec.of("b"))
        }

    @Test
    fun a_line_the_shared_stage_refuses_is_reported_as_lost_without_a_following_line() =
        runTest {
            val rec = Recorder()
            val stream = IpcSyncStream(capacity = 2)
            stream.start(backgroundScope, rec::write)
            stream.subscribeNow("a")
            stream.emit("1")
            stream.emit("2")
            assertFalse(stream.emit("3"), "the stage holds two lines and refuses the third")
            runCurrent() // nothing follows the refusal: the lost line must be flushed on its own

            assertEquals(listOf("1", "2", lost1), rec.of("a"))
        }

    @Test
    fun a_lost_line_stands_where_its_gap_is_not_ahead_of_older_queued_lines() =
        runTest {
            val rec = Recorder().apply { holdOn = "0" }
            val stream = IpcSyncStream(capacity = 4)
            stream.start(backgroundScope, rec::write)
            stream.subscribeNow("a")
            stream.emit("0")
            runCurrent() // the writer is inside its write of "0"
            (1..5).forEach { stream.emit("$it") } // "1" goes to the waiting loop, 2..5 fill the stage
            assertFalse(stream.emit("6"), "the stage is full")
            runCurrent() // 1..5 wait in a's queue behind "0"
            stream.emit("7")
            runCurrent()
            rec.gate.complete(Unit)
            runCurrent()

            assertEquals(listOf("0", "1", "2", "3", "4", "5", lost1, "7"), rec.of("a"))
        }

    @Test
    fun a_subscriber_is_not_told_of_lines_refused_before_it_subscribed() =
        runTest {
            val rec = Recorder()
            val stream = IpcSyncStream(capacity = 2)
            stream.start(backgroundScope, rec::write)
            stream.subscribeNow("a")
            stream.emit("1")
            stream.emit("2")
            assertFalse(stream.emit("3"))
            runCurrent()
            stream.subscribeNow("late")
            stream.emit("4")
            runCurrent()

            assertEquals(listOf("4"), rec.of("late"), "the refused line was emitted before it subscribed: no lost for it")
            assertEquals(listOf("1", "2", lost1, "4"), rec.of("a"))
        }

    @Test
    fun a_line_emitted_while_the_dump_is_written_is_delivered_after_the_dump() =
        runTest {
            val rec = Recorder()
            val stream = IpcSyncStream()
            stream.start(backgroundScope, rec::write)
            stream.emit("s", state("p"))
            runCurrent()
            val dumping = CompletableDeferred<Unit>()
            launch { stream.subscribe("c") { rec.write("c", "dump ${it?.profile}"); dumping.await() } }
            runCurrent() // inside the dump
            stream.emit("during the dump")
            runCurrent()
            dumping.complete(Unit)
            runCurrent()
            stream.emit("after")
            runCurrent()

            assertEquals(listOf("dump p", "during the dump", "after"), rec.of("c"))
        }

    @Test
    fun no_live_line_is_written_before_the_dump_is_complete() =
        runTest {
            val rec = Recorder()
            val stream = IpcSyncStream()
            stream.start(backgroundScope, rec::write)
            stream.emit("s", state("p"))
            runCurrent()
            val between = CompletableDeferred<Unit>()
            launch {
                stream.subscribe("c") {
                    rec.write("c", "dump 1")
                    between.await()
                    rec.write("c", "dump 2")
                }
            }
            runCurrent() // between the two dump lines
            stream.emit("live")
            runCurrent()
            between.complete(Unit)
            runCurrent()

            assertEquals(listOf("dump 1", "dump 2", "live"), rec.of("c"))
        }

    @Test
    fun a_line_emitted_before_the_subscribe_is_not_delivered_after_the_dump() =
        runTest {
            val rec = Recorder()
            val stream = IpcSyncStream()
            stream.start(backgroundScope, rec::write)
            stream.emit("before", state("p1")) // on the stage, not dealt yet
            stream.subscribe("c") { rec.write("c", "dump ${it?.profile}") }
            runCurrent()
            stream.emit("after", state("p2"))
            runCurrent()

            assertEquals(listOf("dump p1", "after"), rec.of("c"), "the dump shows p1 already; its line comes no second time")
        }

    @Test
    fun a_repeat_subscribe_keeps_the_queue_and_writes_no_second_dump() =
        runTest {
            val rec = Recorder().apply { holdOn = "1" }
            val stream = IpcSyncStream()
            stream.start(backgroundScope, rec::write)
            stream.subscribe("c") { rec.write("c", "dump") }
            stream.emit("1")
            runCurrent() // the writer is inside its write of "1"
            stream.emit("2")
            runCurrent() // "2" waits in c's queue
            stream.subscribe("c") { rec.write("c", "dump again") }
            rec.gate.complete(Unit)
            runCurrent()
            stream.emit("3")
            runCurrent()

            assertEquals(listOf("dump", "1", "2", "3"), rec.of("c"), "nothing dropped, nothing twice, the live order kept")
        }
}
