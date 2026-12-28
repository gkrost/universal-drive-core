package org.krost.unidrive.cli

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.cancel
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.sync.EnumerateResult
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

class EnumeratePollerTest {
    // advanceTimeBy runs tasks in [now, now+delta); a delay at exactly `intervalMs`
    // needs +1ms to fire. Step past one interval deterministically (jitter is
    // injected as identity so the sleep is exactly intervalMs).
    private val intervalMs = 60_000L
    private fun stepOneInterval(): Long = intervalMs + 1

    @Test
    fun `poll loop fires enumerate once per interval`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it }, firstPollDelayMs = intervalMs)
        poller.start()

        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "one tick after the first interval")

        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "a second tick after the second interval")
        scope.cancel()
    }

    @Test
    fun `tick during an in-flight enumerate does not double-run`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val gate = CompletableDeferred<Unit>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true), gate = gate)
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it }, firstPollDelayMs = intervalMs)

        // A manual sync.enumerate occupies the shared in-flight guard (gated open).
        val reply = handler.handle("conn-manual", """{"verb":"sync.enumerate"}""")
        assertTrue(reply.contains("\"ok\":true"), reply)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "manual enumerate is in flight")

        poller.start()
        advanceTimeBy(stepOneInterval()) // poll tick fires while manual enumerate still in flight
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "a poll tick must NOT double-run while an enumerate is in flight (shared guard)")

        gate.complete(Unit) // release the manual enumerate
        runCurrent()

        // Next interval after the guard is free → the poll tick runs.
        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "after the guard frees, the next interval's tick runs")
        scope.cancel()
    }

    @Test
    fun `poll backs off after a failed enumeration`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(
            handler = handler,
            intervalMs = intervalMs,
            scope = scope,
            firstPollDelayMs = intervalMs,
            jitter = { it },
            backoffMultiplier = 3,
        )
        poller.start()

        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "first tick fires at the base interval")

        // After ok=false the next sleep is base × backoffMultiplier = 180s.
        // At +1 more interval (total ~120s) the tick must NOT have fired yet.
        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "after a failed enumeration the next interval is extended (backoff)")

        advanceTimeBy(2 * intervalMs) // reach the 180s backed-off interval
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the backed-off interval eventually fires")
        scope.cancel()
    }

    // archive#926: a pass that worked but leaves the recovery latch set is followed by a full listing of the drive again; that
    // listing must not start one plain interval later, again and again. It backs off like a failure, and the pass that
    // ends the recovery brings the plain interval back.
    @Test
    fun `a pass that leaves the recovery pending backs off to the cap and a pass that ends it returns to the plain interval`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val sleeps = mutableListOf<Long>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true, complete = false, recoveryPending = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val nextAttempts = mutableListOf<Long?>()
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                firstPollDelayMs = intervalMs,
                jitter = { base ->
                    sleeps.add(base)
                    base
                },
                onNextAttempt = { nextAttempts += it },
            )
        poller.start()

        // Ticks at 60 s, 300 s (60 + 240) and 900 s (300 + 600): one step of x4, then the cap.
        advanceTimeBy(900_001L)
        runCurrent()
        assertEquals(listOf(60_000L, 240_000L, 600_000L), sleeps.take(3), "240 s once, then the cap, not 60 s again")
        assertEquals(3, engine.enumerateCount.get())
        assertTrue(nextAttempts.all { it == null }, "no failure schedule is reported: the pass did not fail: $nextAttempts")

        // The next pass ends the recovery: the sleep after it is the plain interval.
        engine.enumerateResult = EnumerateResult(ok = true, complete = true)
        advanceTimeBy(600_000L)
        runCurrent()
        assertEquals(4, engine.enumerateCount.get())
        assertEquals(listOf(60_000L, 240_000L, 600_000L, 600_000L, 60_000L), sleeps.take(5))
        scope.cancel()
    }

    // The status a client polls says when the poller tries again after a failure: the sleep it really takes
    // (with its jitter), recorded when it begins, and gone as soon as the next run starts.
    @Test
    fun `the poller reports when it tries again after a failure and clears it when the next run starts`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val reported = mutableListOf<Long?>()
        val poller = EnumeratePoller(
            handler = handler,
            intervalMs = intervalMs,
            scope = scope,
            firstPollDelayMs = intervalMs,
            jitter = { it },
            backoffMultiplier = 3,
            clock = { testScheduler.currentTime },
            onNextAttempt = { reported += it },
        )
        poller.start()

        advanceTimeBy(stepOneInterval()) // the first run starts at 60 s and fails
        runCurrent()
        assertEquals(listOf(null, 240_000L), reported, "cleared at the start, then 60 s + the backed-off 180 s")

        // The retry starts at 240 s and fails too; the backoff escalates (180 s x 3 = 540 s,
        // not a flat 180 s again, archive#517 R3), so the reported next attempt is 240 s + 540 s.
        advanceTimeBy(180_000)
        runCurrent()
        assertEquals(listOf(null, 240_000L, null, 780_000L), reported)
        scope.cancel()
    }

    // archive#517 R3: a flat first step repeated forever re-ran a doomed enumerate every ~7 min
    // for hours on the live account. The injected jitter records every sleep before it
    // is taken, so the recorded values ARE the schedule.

    @Test
    fun `backoff escalates with consecutive failures to the cap`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val sleeps = mutableListOf<Long>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                firstPollDelayMs = intervalMs,
                jitter = { base ->
                    sleeps.add(base)
                    base
                },
            )
        poller.start()

        // Ticks at 60s, 300s (60+240) and 900s (300+600): one flat step, then the cap.
        advanceTimeBy(900_001L)
        runCurrent()
        assertEquals(listOf(60_000L, 240_000L, 600_000L), sleeps.take(3), "240s once, then the cap — not 240s forever")
        scope.cancel()
    }

    // archive#1084: the back-off cap is 10 minutes; with an interval of an hour a failure must not bring the next poll sooner.
    @Test
    fun `a backoff is never shorter than the poll interval`() = runTest {
        val longIntervalMs = 3_600_000L
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val sleeps = mutableListOf<Long>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = longIntervalMs,
                scope = scope,
                firstPollDelayMs = longIntervalMs,
                jitter = { base ->
                    sleeps.add(base)
                    base
                },
            )
        poller.start()

        // Cancelled in finally: a failed assertion must not leave the poll loop running, or runTest keeps advancing virtual time for ever.
        try {
            advanceTimeBy(3 * longIntervalMs + 1)
            runCurrent()
            assertTrue(sleeps.size >= 3, "three sleeps recorded, got $sleeps")
            assertTrue(sleeps.all { it >= longIntervalMs }, "every sleep is at least the interval: $sleeps")
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `the poller records the jittered sleep, not the nominal one`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val reported = mutableListOf<Long?>()
        val poller = EnumeratePoller(
            handler = handler,
            intervalMs = intervalMs,
            scope = scope,
            firstPollDelayMs = intervalMs,
            jitter = { it + 7_000 },
            backoffMultiplier = 3,
            clock = { testScheduler.currentTime },
            onNextAttempt = { reported += it },
        )
        poller.start()

        advanceTimeBy(intervalMs + 7_001)
        runCurrent()

        assertEquals(listOf(null, (intervalMs + 7_000) + (3 * intervalMs + 7_000)), reported)
        scope.cancel()
    }

    @Test
    fun `backoff starts escalated from the prior run's failure streak`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val sleeps = mutableListOf<Long>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                jitter = { base ->
                    sleeps.add(base)
                    base
                },
                consecutiveFailuresAtStart = 2,
            )
        poller.start()

        // Seeded 60k → 240k → 600k cap; the first tick waits 600s, failures keep it there.
        advanceTimeBy(1_200_001L)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get())
        assertEquals(listOf(600_000L, 600_000L), sleeps.take(2), "a streak of 2 starts the schedule at the cap")
        scope.cancel()
    }

    @Test
    fun `a tick that throws also reports its next attempt`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val engine = RecordingEngine(enumerateFailure = IllegalStateException("db is gone"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val reported = mutableListOf<Long?>()
        val poller = EnumeratePoller(
            handler = handler,
            intervalMs = intervalMs,
            scope = scope,
            firstPollDelayMs = intervalMs,
            jitter = { it },
            backoffMultiplier = 3,
            clock = { testScheduler.currentTime },
            onNextAttempt = { reported += it },
        )
        poller.start()

        advanceTimeBy(stepOneInterval())
        runCurrent()

        assertEquals(listOf(null, 240_000L), reported)
        scope.cancel()
    }

    @Test
    fun `a successful run schedules no next attempt`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val reported = mutableListOf<Long?>()
        val poller = EnumeratePoller(
            handler = handler,
            intervalMs = intervalMs,
            scope = scope,
            firstPollDelayMs = intervalMs,
            jitter = { it },
            clock = { testScheduler.currentTime },
            onNextAttempt = { reported += it },
        )
        poller.start()

        advanceTimeBy(stepOneInterval())
        runCurrent()
        advanceTimeBy(intervalMs)
        runCurrent()

        assertEquals(listOf<Long?>(null, null), reported, "each run start clears; a success leaves nothing scheduled")
        scope.cancel()
    }

    @Test
    fun `a success returns an escalated schedule to the plain interval`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val sleeps = mutableListOf<Long>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                jitter = { base ->
                    sleeps.add(base)
                    base
                },
                consecutiveFailuresAtStart = 2,
            )
        poller.start()

        // First tick at the seeded 600s succeeds; the next sleep is the plain interval.
        advanceTimeBy(600_000L + 60_000L + 1)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get())
        assertEquals(listOf(600_000L, 60_000L), sleeps.take(2), "recovery drops the escalation")
        scope.cancel()
    }

    // ---- archive#463: discovery for a daemon that serves a mount ---------------------------------------------------------

    // A loop left running after a failed assertion makes runTest advance its virtual clock forever: the build would
    // hang instead of failing. These tests cancel the loop in a finally.
    private fun pollTest(body: suspend kotlinx.coroutines.test.TestScope.(CoroutineScope) -> Unit) =
        runTest {
            val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
            try {
                body(scope)
            } finally {
                scope.cancel()
            }
        }

    // A daemon that starts (a boot, a restart after an outage, a redeploy) catches up with what changed in the
    // cloud while it was down at once, not one interval later.
    @Test
    fun `the first poll runs promptly after start`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it })
        poller.start()

        advanceTimeBy(1)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the catch-up poll runs at start")

        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "then one per interval")
    }

    // A refresh (the legacy reconcile or the mount's enumerate) works on the same state database; a poll that
    // starts while one runs is skipped, like one that meets an enumerate holding the guard.
    @Test
    fun `no poll starts while a refresh is in flight`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val refreshRunning = java.util.concurrent.atomic.AtomicBoolean(true)
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                jitter = { it },
                isBusy = { refreshRunning.get() },
            )
        poller.start()

        advanceTimeBy(1)
        runCurrent()
        assertEquals(0, engine.enumerateCount.get(), "the poll at start meets the refresh and is skipped")

        refreshRunning.set(false)
        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the next interval's poll runs once the refresh is done")
    }

    // Polls never overlap each other: a poll that takes longer than the interval delays the next one.
    @Test
    fun `a slow poll is never overlapped by the next one`() = pollTest { scope ->
        val gate = CompletableDeferred<Unit>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true), gate = gate)
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it })
        poller.start()

        advanceTimeBy(5 * intervalMs)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the first poll is still running five intervals later; no second one")

        gate.complete(Unit)
        runCurrent()
        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the next poll follows one interval after the slow one ended")
    }

    // After a failure the poller backs off. A sign that the provider answers again (a download or upload through
    // the daemon succeeded) ends the backoff: the next poll runs at the plain cadence, not up to ten minutes later.
    @Test
    fun `a sign that the provider is reachable again cuts a backoff short`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val reported = mutableListOf<Long?>()
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                jitter = { it },
                clock = { testScheduler.currentTime },
                onNextAttempt = { reported += it },
            )
        poller.start()
        advanceTimeBy(1)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the poll at start fails; the next is 240 s away")

        engine.enumerateResult = EnumerateResult(ok = true)
        advanceTimeBy(100_000)
        poller.providerReachable()
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "100 s after the failure, more than one interval: the poll runs now")
        assertEquals(listOf(null, 240_000L, null), reported, "the backed-off attempt was reported, then cleared by the run")

        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(3, engine.enumerateCount.get(), "and the cadence is the plain interval again")
    }

    @Test
    fun `a reachable sign right after a failure waits for the plain interval, not for the backoff`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val reported = mutableListOf<Long?>()
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                jitter = { it },
                clock = { testScheduler.currentTime },
                onNextAttempt = { reported += it },
            )
        poller.start()
        advanceTimeBy(1)
        runCurrent()

        advanceTimeBy(10_000)
        poller.providerReachable()
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "10 s after a failed poll is too early for the next one")
        assertEquals(listOf(null, 240_000L, 60_000L), reported, "the next attempt moved from the backoff to the plain interval")

        advanceTimeBy(50_001)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "one plain interval after the failure, the poll runs")
    }

    @Test
    fun `a reachable sign outside a backoff changes nothing`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                jitter = { it },
                clock = { testScheduler.currentTime },
            )
        poller.start()
        advanceTimeBy(1)
        runCurrent()

        repeat(5) {
            advanceTimeBy(5_000)
            poller.providerReachable()
            runCurrent()
        }
        assertEquals(1, engine.enumerateCount.get(), "every download is such a sign; none of them adds a poll")

        advanceTimeBy(intervalMs - 25_000 + 1)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the regular poll comes on time")
    }

    // ---- a provider's remote-change hint wakes the poll ------------------------------------------------------------

    // A push channel (Internxt's notifications, Dropbox's longpoll, OneDrive's socket) says "something changed": the
    // mount learns it after the 2 s quiet window, not up to one poll interval later.
    @Test
    fun `a hint runs the enumerate before the interval, after the quiet window`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it })
        poller.start()
        advanceTimeBy(1)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the catch-up poll at start")

        advanceTimeBy(10_000)
        poller.wake()
        advanceTimeBy(1_000)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "inside the quiet window nothing runs yet")

        advanceTimeBy(1_001)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "2 s after the hint the enumerate runs, 48 s before the interval")

        advanceTimeBy(intervalMs - 2)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the next poll is one interval after the hinted run")
        advanceTimeBy(2)
        runCurrent()
        assertEquals(3, engine.enumerateCount.get())
    }

    @Test
    fun `a burst of hints is one enumerate, 2 s after the last hint`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it })
        poller.start()
        advanceTimeBy(1)
        runCurrent()

        repeat(6) {
            poller.wake()
            advanceTimeBy(500)
            runCurrent()
        }
        assertEquals(1, engine.enumerateCount.get(), "3 s of hints 500 ms apart: still inside the quiet window")

        advanceTimeBy(1_501)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "one enumerate for the whole burst")

        advanceTimeBy(30_000)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "and no second one for the same burst")
    }

    // archive#778: a hint during a pause does not enumerate; the poll catches up the moment the pause ends, as it does anyway.
    @Test
    fun `a hint during a pause waits for the resume`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val gate = org.krost.unidrive.hydration.PauseGate()
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                jitter = { it },
                awaitResumed = { gate.awaitResumed() },
            )
        poller.start()
        advanceTimeBy(1)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get())

        gate.pause("metered", auto = true)
        poller.wake()
        advanceTimeBy(10_000)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "paused: the hint does not enumerate")

        gate.resume()
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the hinted run happens at the resume")

        advanceTimeBy(30_000)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the hint is spent: no second run for it")
    }

    // A provider in trouble is not hammered because its push channel talks: the back-off holds.
    @Test
    fun `a hint during a failure backoff does not cut the backoff short`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it })
        poller.start()
        advanceTimeBy(1)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the poll at start fails; the next is 240 s away")

        repeat(3) {
            advanceTimeBy(10_000)
            poller.wake()
            runCurrent()
        }
        advanceTimeBy(200_000)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "230 s into a 240 s back-off with hints: still no run")

        advanceTimeBy(10_000)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the back-off ends on its own schedule")

        advanceTimeBy(30_000)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the hints of the back-off do not add a run after it")
    }

    // archive#926: a pass that leaves the recovery pending is followed by a full listing; that back-off holds against hints too.
    @Test
    fun `a hint does not cut the backoff after an incomplete scan short`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true, complete = false, recoveryPending = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it })
        poller.start()
        advanceTimeBy(1)
        runCurrent()

        poller.wake()
        advanceTimeBy(100_000)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the 240 s back-off holds")
    }

    @Test
    fun `hints during a run give exactly one run after it`() = pollTest { scope ->
        val gate = CompletableDeferred<Unit>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true), gate = gate)
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it })
        poller.start()
        advanceTimeBy(1)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the poll at start is running")

        repeat(4) {
            advanceTimeBy(1_000)
            poller.wake()
            runCurrent()
        }
        assertEquals(1, engine.enumerateCount.get(), "never a second run beside the first")

        gate.complete(Unit)
        runCurrent()
        advanceTimeBy(2_001)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the changes the run may have missed: one more run")

        advanceTimeBy(30_000)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "one, not one per hint")
    }

    // A manual sync.enumerate or a refresh holds the profile: the hinted run waits for it instead of being lost.
    @Test
    fun `a hint during a manual enumerate runs once after it`() = pollTest { scope ->
        val gate = CompletableDeferred<Unit>()
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true), gate = gate)
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = intervalMs, scope = scope, jitter = { it }, firstPollDelayMs = intervalMs)
        poller.start()
        handler.handle("conn-manual", """{"verb":"sync.enumerate"}""")
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the manual enumerate holds the guard")

        poller.wake()
        advanceTimeBy(10_000)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "no run beside the manual one")

        gate.complete(Unit)
        runCurrent()
        advanceTimeBy(2_001)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "the hinted run follows the manual one, before the interval")

        advanceTimeBy(30_000)
        runCurrent()
        assertEquals(2, engine.enumerateCount.get())
    }

    @Test
    fun `the daemon polls by default and the command line overrides the profile`() {
        assertEquals(60_000L, EnumeratePoller.effectiveIntervalMs(cliValue = null, configSeconds = 60), "the default profile value")
        assertEquals(300_000L, EnumeratePoller.effectiveIntervalMs(cliValue = null, configSeconds = 300))
        assertEquals(0L, EnumeratePoller.effectiveIntervalMs(cliValue = null, configSeconds = 0), "0 in the profile turns it off")
        assertEquals(0L, EnumeratePoller.effectiveIntervalMs(cliValue = "0", configSeconds = 60), "--poll-interval 0 turns it off")
        assertEquals(30_000L, EnumeratePoller.effectiveIntervalMs(cliValue = "30s", configSeconds = 60))
        // The option has no default of its own: absent, the profile decides.
        val run = DaemonRunCommand()
        picocli.CommandLine(run).parseArgs()
        assertEquals(null, run.pollInterval)
        picocli.CommandLine(run).parseArgs("--poll-interval", "5m")
        assertEquals("5m", run.pollInterval)
    }

    // gkrost/unidrive-cli#631: the views ride the poll — the hook runs after a pass that succeeded and after none that
    // failed or was skipped, so a provider in trouble is not asked twice per tick for lists it cannot answer.
    @Test
    fun `the tick hook runs after a successful pass and after no failed or skipped one`() = pollTest { scope ->
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = false, error = "provider boom"))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val ticks = java.util.concurrent.atomic.AtomicInteger(0)
        val refreshRunning = java.util.concurrent.atomic.AtomicBoolean(false)
        val poller =
            EnumeratePoller(
                handler = handler,
                intervalMs = intervalMs,
                scope = scope,
                jitter = { it },
                isBusy = { refreshRunning.get() },
                backoffMultiplier = 1,
                afterTick = { ticks.incrementAndGet() },
            )
        poller.start()
        advanceTimeBy(1)
        runCurrent()
        assertEquals(1, engine.enumerateCount.get())
        assertEquals(0, ticks.get(), "a failed pass runs no hook")

        engine.enumerateResult = EnumerateResult(ok = true)
        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(2, engine.enumerateCount.get())
        assertEquals(1, ticks.get(), "the successful pass runs the hook once")

        refreshRunning.set(true)
        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "a skipped tick (a refresh held the profile)")
        assertEquals(1, ticks.get(), "a skipped tick runs no hook either")
    }

    @Test
    fun `parseIntervalMs accepts bare seconds suffixed units and zero`() {
        assertEquals(0L, EnumeratePoller.parseIntervalMs("0"))
        assertEquals(0L, EnumeratePoller.parseIntervalMs("0s"))
        assertEquals(60_000L, EnumeratePoller.parseIntervalMs("60"))
        assertEquals(60_000L, EnumeratePoller.parseIntervalMs("60s"))
        assertEquals(30_000L, EnumeratePoller.parseIntervalMs("30s"))
        assertEquals(300_000L, EnumeratePoller.parseIntervalMs("5m"))
        assertEquals(3_600_000L, EnumeratePoller.parseIntervalMs("1h"))
        assertEquals(500L, EnumeratePoller.parseIntervalMs("500ms"))
        kotlin.test.assertFailsWith<IllegalArgumentException> { EnumeratePoller.parseIntervalMs("nope") }
        kotlin.test.assertFailsWith<IllegalArgumentException> { EnumeratePoller.parseIntervalMs("60x") }
    }

    @Test
    fun `interval 0 starts no loop`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val poller = EnumeratePoller(handler = handler, intervalMs = 0, scope = scope, jitter = { it })
        poller.start()

        advanceTimeBy(600_000)
        runCurrent()
        assertEquals(0, engine.enumerateCount.get(), "--poll-interval 0 → no poll loop")
        scope.cancel()
    }

    @Test
    fun `the last provider contact is the later of the enumeration and the transfer, and unknown only when both are`() {
        assertEquals(null, lastProviderContactMs(null, null))
        assertEquals(10L, lastProviderContactMs(10L, null))
        assertEquals(20L, lastProviderContactMs(null, 20L))
        assertEquals(30L, lastProviderContactMs(30L, 20L))
        assertEquals(30L, lastProviderContactMs(10L, 30L))
    }

    // archive#778: the poll's cloud enumeration waits while the daemon is paused and catches up the moment it resumes.
    @Test
    fun `the poll does not enumerate while paused and catches up at once on resume`() = runTest {
        val scope = CoroutineScope(UnconfinedTestDispatcher(testScheduler))
        val engine = RecordingEngine(enumerateResult = EnumerateResult(ok = true))
        val handler = EnumerateRpcHandler(engine, scope, emit = {})
        val gate = org.krost.unidrive.hydration.PauseGate()
        gate.pause("metered", auto = true)
        val reported = mutableListOf<Long?>()
        val poller = EnumeratePoller(
            handler = handler,
            intervalMs = intervalMs,
            scope = scope,
            jitter = { it },
            firstPollDelayMs = intervalMs,
            onNextAttempt = { reported += it },
            awaitResumed = { gate.awaitResumed() },
        )
        poller.start()

        advanceTimeBy(5 * intervalMs)
        runCurrent()
        assertEquals(0, engine.enumerateCount.get(), "five intervals of a pause: no enumeration")

        gate.resume()
        runCurrent()
        assertEquals(1, engine.enumerateCount.get(), "the poll runs as soon as the pause ends")

        advanceTimeBy(stepOneInterval())
        runCurrent()
        assertEquals(2, engine.enumerateCount.get(), "and keeps its normal cadence after it")
        scope.cancel()
    }

    // `daemon run` of a profile whose sync_path root does not exist in the cloud: every gather fails with the provider's
    // one-line error. The poll reports it, backs off, and keeps running; nothing escapes the loop, no restart.
    @Test
    fun `a sync_path root that is missing remotely fails the poll, which reports it and backs off`() = pollTest { scope ->
        val provider = MissingRootProvider("/zz_missing_in_cloud")
        val tmp = TestScratch.directory("ud-missing-root")
        val db = org.krost.unidrive.sync.StateDatabase(tmp.resolve("state.db")).also { it.initialize() }
        try {
            val engine =
                org.krost.unidrive.sync.SyncEngine(
                    provider = provider,
                    db = db,
                    syncRoot = java.nio.file.Files.createDirectories(tmp.resolve("root")),
                    cacheRoot = tmp.resolve("cache"),
                    standingScope = listOf("/zz_missing_in_cloud"),
                )
            val handler = EnumerateRpcHandler(engine, scope, emit = {})
            val reported = mutableListOf<Long?>()
            val poller =
                EnumeratePoller(
                    handler = handler,
                    intervalMs = intervalMs,
                    scope = scope,
                    jitter = { it },
                    clock = { testScheduler.currentTime },
                    onNextAttempt = {
                        reported += it
                        engine.enumerationTracker.nextAttemptAt(it)
                    },
                )
            poller.start()
            runCurrent()

            assertEquals(1, provider.deltaCalls.get(), "the catch-up poll ran the gather")
            assertEquals(listOf(listOf("/zz_missing_in_cloud")), provider.scopes, "a full gather of the scope root")
            val status = engine.enumerationTracker.snapshot()
            assertEquals(org.krost.unidrive.sync.EnumerationStatus.State.FAILED, status.state)
            val lastError = status.lastError.orEmpty()
            assertTrue(lastError.startsWith("sync_path ") && "not found on the remote" in lastError, "the provider's one-line error: $lastError")
            assertEquals(4 * intervalMs, status.nextAttemptAtMs, "the next attempt is the back-off, not the plain interval")
            assertEquals("1", db.getSyncState(org.krost.unidrive.sync.SyncEngine.ENUMERATE_FAILURE_STREAK_KEY), "a restart starts from the streak")

            advanceTimeBy(stepOneInterval())
            runCurrent()
            assertEquals(1, provider.deltaCalls.get(), "no poll one plain interval later")

            advanceTimeBy(3 * intervalMs)
            runCurrent()
            assertEquals(2, provider.deltaCalls.get(), "the backed-off poll tries again and fails the same way")
            assertEquals(listOf(null, 4 * intervalMs, null, 4 * intervalMs + 10 * intervalMs), reported, "the back-off escalates, up to its cap")
            assertTrue(scope.coroutineContext[kotlinx.coroutines.Job]!!.isActive, "the failure did not end the daemon's serve scope")
        } finally {
            db.close()
            tmp.toFile().deleteRecursively()
        }
    }

    private class MissingRootProvider(
        root: String,
    ) : org.krost.unidrive.CloudProvider {
        val message = "sync_path '$root' not found on the remote: no folder '${root.trimStart('/')}'"
        val deltaCalls = java.util.concurrent.atomic.AtomicInteger(0)
        val scopes = java.util.Collections.synchronizedList(mutableListOf<List<String>>())

        override val id = "missing-root"
        override val displayName = "Missing root"
        override var isAuthenticated = true

        override fun capabilities() = emptySet<org.krost.unidrive.Capability>()

        override suspend fun authenticate() {}

        override suspend fun listChildren(path: String) = emptyList<org.krost.unidrive.CloudItem>()

        override suspend fun getMetadata(path: String): org.krost.unidrive.CloudItem = error("not used")

        override suspend fun download(remotePath: String, destination: java.nio.file.Path): Long = error("not used")

        override suspend fun upload(
            localPath: java.nio.file.Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): org.krost.unidrive.CloudItem = error("not used")

        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("not used")

        override suspend fun createFolder(path: String): org.krost.unidrive.CloudItem = error("not used")

        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): org.krost.unidrive.CloudItem = error("not used")

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((Int) -> Unit)?,
            scanContext: org.krost.unidrive.ScanContext?,
        ): org.krost.unidrive.DeltaPage {
            deltaCalls.incrementAndGet()
            scopes += scanContext?.scopeRoots.orEmpty()
            throw org.krost.unidrive.ProviderException(message)
        }

        override suspend fun quota() = org.krost.unidrive.QuotaInfo(0, 0, 0)
    }

    @Test
    fun `parseIntervalMs refuses a value that overflows a long instead of wrapping`() {
        for (raw in listOf("9999999999999999h", "9223372036854775807", "153722867280912931m", "2562047788015216h", "99999999999999999999")) {
            val e = kotlin.test.assertFailsWith<IllegalArgumentException>(raw) { EnumeratePoller.parseIntervalMs(raw) }
            assertTrue("--poll-interval" in e.message.orEmpty(), "the message names the option: ${e.message}")
        }
    }

    @Test
    fun `parseIntervalMs keeps the largest value that fits`() {
        assertEquals(9_223_372_036_854_775L * 1_000, EnumeratePoller.parseIntervalMs("9223372036854775s"))
        assertEquals(Long.MAX_VALUE, EnumeratePoller.parseIntervalMs(Long.MAX_VALUE.toString() + "ms"))
        assertEquals(2_562_047_788_015L * 3_600_000, EnumeratePoller.parseIntervalMs("2562047788015h"))
    }
}
