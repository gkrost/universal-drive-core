package org.krost.unidrive.http

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * archive#517 R7: `maxConcurrency` is a real permit. [HttpRetryBudget.withPermit] holds one of the budget's
 * [HttpRetryBudget.currentConcurrency] permits while its block runs, so a provider can bound the requests in flight
 * (the heavy listings), and a throttle storm that halves the concurrency shrinks that bound without a deadlock.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class HttpRetryBudgetPermitTest {
    private class FakeClock(
        var now: Long = 1_000L,
    ) : () -> Long {
        override fun invoke(): Long = now
    }

    private fun budget(
        maxConcurrency: Int,
        reservedForUserSlots: Int = 0,
        clock: () -> Long = FakeClock(),
    ) = HttpRetryBudget(
        maxConcurrency = maxConcurrency,
        stormThreshold = 2,
        minSpacingMs = 0,
        stormSpacingMs = 0,
        reservedForUserSlots = reservedForUserSlots,
        clock = clock,
    )

    @Test
    fun `a third caller waits until one of two permits is released`() =
        runTest {
            val budget = budget(maxConcurrency = 2)
            val inside = AtomicInteger(0)
            val peak = AtomicInteger(0)
            val gates = List(3) { CompletableDeferred<Unit>() }

            val callers =
                gates.map { gate ->
                    async {
                        budget.withPermit {
                            peak.accumulateAndGet(inside.incrementAndGet()) { a, b -> maxOf(a, b) }
                            gate.await()
                            inside.decrementAndGet()
                        }
                    }
                }
            runCurrent()
            assertEquals(2, inside.get(), "two callers hold the two permits, the third waits")

            gates[0].complete(Unit)
            runCurrent()
            assertEquals(2, inside.get(), "the released permit let the third caller in")

            gates[1].complete(Unit)
            gates[2].complete(Unit)
            callers.forEach { it.await() }
            assertEquals(2, peak.get(), "never more than two inside at once")
        }

    @Test
    fun `a released permit admits the next waiter without waiting out a timer`() =
        runTest {
            // #435: withPermit admits waiters through a FIFO resumed by the release itself, not by a
            // poll interval. A timer-based waiter would stay parked until the virtual clock moved;
            // no advanceTimeBy call follows the release, so only a direct resume can pass this.
            val budget = budget(maxConcurrency = 1)
            val holderGate = CompletableDeferred<Unit>()
            val holder = async { budget.withPermit { holderGate.await() } }
            runCurrent()
            val waiterRan = AtomicInteger(0)
            val waiter = launch { budget.withPermit { waiterRan.incrementAndGet() } }
            runCurrent()
            assertEquals(0, waiterRan.get(), "the single permit is held; the waiter parks")

            holderGate.complete(Unit)
            holder.await()
            runCurrent()
            assertEquals(1, waiterRan.get(), "the release itself resumed the head waiter")
            waiter.join()
        }

    @Test
    fun `waiters of one lane are admitted in arrival order`() =
        runTest {
            // #435: the poller raced a CAS every 25 ms, so a waiter could lose every round to callers
            // that arrived later. The FIFO queue pins the arrival order within a lane.
            val budget = budget(maxConcurrency = 1)
            val holderGate = CompletableDeferred<Unit>()
            val holder = async { budget.withPermit { holderGate.await() } }
            runCurrent()
            val order = Collections.synchronizedList(mutableListOf<Int>())
            val gates = List(4) { CompletableDeferred<Unit>() }
            val waiters =
                gates.mapIndexed { i, gate ->
                    launch { budget.withPermit { order.add(i); gate.await() } }
                }
            runCurrent()

            holderGate.complete(Unit)
            holder.await()
            runCurrent()
            assertEquals(listOf(0), order.toList(), "the first arrival takes the released permit")

            gates[0].complete(Unit)
            waiters[0].join()
            runCurrent()
            assertEquals(listOf(0, 1), order.toList(), "each release admits the waiter that arrived next")
            gates[1].complete(Unit)
            waiters[1].join()
            runCurrent()
            assertEquals(listOf(0, 1, 2), order.toList())
            gates.forEach { it.complete(Unit) }
            waiters.forEach { it.join() }
            assertEquals(listOf(0, 1, 2, 3), order.toList())
        }

    @Test
    fun `the permit is released when the block throws`() =
        runTest {
            val budget = budget(maxConcurrency = 1)

            runCatching { budget.withPermit { error("boom") } }

            assertEquals("ok", budget.withPermit { "ok" }, "the single permit was given back")
        }

    @Test
    fun `a waiter that is cancelled releases nothing it did not hold`() =
        runTest {
            val budget = budget(maxConcurrency = 1)
            val holderGate = CompletableDeferred<Unit>()
            val holder = async { budget.withPermit { holderGate.await() } }
            runCurrent()
            val waiter = launch { budget.withPermit { error("must not run while the holder has the permit") } }
            runCurrent()

            waiter.cancelAndJoin()
            val secondWaiterRan = AtomicInteger(0)
            val second = launch { budget.withPermit { secondWaiterRan.incrementAndGet() } }
            runCurrent()
            assertEquals(0, secondWaiterRan.get(), "the cancelled waiter did not hand out the holder's permit")

            holderGate.complete(Unit)
            holder.await()
            second.join()
            assertEquals(1, secondWaiterRan.get())
        }

    @Test
    fun `a throttle storm halves the permits, a held one drains first, and nothing deadlocks`() =
        runTest {
            val clock = FakeClock()
            val budget = budget(maxConcurrency = 4, clock = clock)
            val gates = List(4) { CompletableDeferred<Unit>() }
            val inside = AtomicInteger(0)
            val holders =
                gates.map { gate ->
                    async {
                        budget.withPermit {
                            inside.incrementAndGet()
                            gate.await()
                            inside.decrementAndGet()
                        }
                    }
                }
            runCurrent()
            assertEquals(4, inside.get())

            budget.recordThrottle(retryAfterMs = 10)
            budget.recordThrottle(retryAfterMs = 10)
            assertEquals(2, budget.currentConcurrency(), "the storm halved the concurrency")

            val newInside = AtomicInteger(0)
            val newGates = List(2) { CompletableDeferred<Unit>() }
            val newcomers =
                newGates.map { gate ->
                    async {
                        budget.withPermit {
                            newInside.incrementAndGet()
                            gate.await()
                        }
                    }
                }
            advanceTimeBy(1)
            runCurrent()
            assertEquals(0, newInside.get(), "four are still inside, two are allowed: newcomers wait")

            gates[0].complete(Unit)
            gates[1].complete(Unit)
            runCurrent()
            assertEquals(0, newInside.get(), "two released, two still inside, the new limit is two: still no room")

            gates[2].complete(Unit)
            runCurrent()
            assertEquals(1, newInside.get(), "exactly the new limit is let through: one old holder plus one newcomer")

            gates[3].complete(Unit)
            runCurrent()
            assertEquals(2, newInside.get(), "both newcomers are in once the old holders are gone")

            newGates.forEach { it.complete(Unit) }
            holders.forEach { it.await() }
            newcomers.forEach { it.await() }
        }

    @Test
    fun `a foreground waiter gets the next free permit before background waiters that came first`() =
        runTest {
            val budget = budget(maxConcurrency = 1)
            val holderGate = CompletableDeferred<Unit>()
            val holder = async { budget.withPermit { holderGate.await() } }
            runCurrent()
            val order = Collections.synchronizedList(mutableListOf<String>())
            val gates = List(3) { CompletableDeferred<Unit>() }
            val background =
                (0 until 2).map { i ->
                    launch {
                        budget.withPermit {
                            order.add("background-$i")
                            gates[i].await()
                        }
                    }
                }
            runCurrent()
            val foreground =
                launch {
                    withContext(Priority.Foreground) {
                        budget.withPermit {
                            order.add("foreground")
                            gates[2].await()
                        }
                    }
                }
            runCurrent()

            holderGate.complete(Unit)
            holder.await()
            runCurrent()
            assertEquals(listOf("foreground"), order.toList(), "the user-driven call is not queued behind the scan")

            gates[2].complete(Unit)
            foreground.join()
            runCurrent()
            assertEquals(2, order.size, "with no foreground waiter left the background lane gets the permit back")
            gates.forEach { it.complete(Unit) }
            background.forEach { it.join() }
            assertEquals(3, order.size)
        }

    @Test
    fun `a background waiter promoted to foreground while it waits goes ahead of the other background waiters`() =
        runTest {
            val budget = budget(maxConcurrency = 1)
            val holderGate = CompletableDeferred<Unit>()
            val holder = async { budget.withPermit { holderGate.await() } }
            runCurrent()
            val order = Collections.synchronizedList(mutableListOf<String>())
            val plain = launch { budget.withPermit { order.add("plain") } }
            runCurrent()
            val lane = AtomicReference<Priority>(Priority.Background)
            val promoted = launch { withContext(Priority.Promotable(lane)) { budget.withPermit { order.add("promoted") } } }
            runCurrent()

            lane.set(Priority.Foreground)
            holderGate.complete(Unit)
            holder.await()
            runCurrent()
            plain.join()
            promoted.join()

            assertEquals(listOf("promoted", "plain"), order.toList())
        }

    @Test
    fun `a foreground waiter that is cancelled does not keep the background lane waiting`() =
        runTest {
            val budget = budget(maxConcurrency = 1)
            val holderGate = CompletableDeferred<Unit>()
            val holder = async { budget.withPermit { holderGate.await() } }
            runCurrent()
            val foreground = launch { withContext(Priority.Foreground) { budget.withPermit { error("must not run") } } }
            runCurrent()
            val backgroundRan = AtomicInteger(0)
            val background = launch { budget.withPermit { backgroundRan.incrementAndGet() } }
            runCurrent()

            foreground.cancelAndJoin()
            holderGate.complete(Unit)
            holder.await()
            runCurrent()
            background.join()

            assertEquals(1, backgroundRan.get())
        }

    @Test
    fun `callers that do not take a permit are not counted`() =
        runTest {
            val budget = budget(maxConcurrency = 1)
            val gate = CompletableDeferred<Unit>()
            val holder = async { budget.withPermit { gate.await() } }
            runCurrent()

            budget.awaitSlot() // the light calls keep their pacing only

            assertTrue(holder.isActive)
            gate.complete(Unit)
            holder.await()
        }

    // gkrost/unidrive-cli#74: what daemon.status's `requests.free_slots` reports - the permits still free, so a
    // stalled transfer can be told apart from one that waits for a permit.
    @Test
    fun `freeSlots counts the permits not held`() =
        runTest {
            val budget = budget(maxConcurrency = 2)
            assertEquals(2, budget.freeSlots(), "a fresh budget has every slot free")
            val gate = CompletableDeferred<Unit>()
            val holder = async { budget.withPermit { gate.await() } }
            runCurrent()
            assertEquals(1, budget.freeSlots(), "a held permit is not free")
            gate.complete(Unit)
            holder.await()
            assertEquals(2, budget.freeSlots(), "a released permit is free again")
        }

    // gkrost/unidrive-cli#74 ask 3: the reserved user-op slot. Background callers - the poll's listings - can fill
    // only the bound minus the reserved slots, so the poll's two slow listings can never occupy both Drive REST
    // slots and a user-driven call never queues behind them. A slot the poll may not take still reads free.
    @Test
    fun `a reserved slot stays free to the background lane only while no user-driven caller has claimed it`() =
        runTest {
            val budget = budget(maxConcurrency = 2, reservedForUserSlots = 1)
            val gate = CompletableDeferred<Unit>()
            val poll = async { budget.withPermit { gate.await() } }
            runCurrent()
            assertEquals(1, budget.freeSlots(), "the slot reserved for user ops reads free while it is idle")
            gate.complete(Unit)
            poll.await()
        }

    @Test
    fun `the poll's second listing parks and the user-driven call takes the reserved slot at once`() =
        runTest {
            val budget = budget(maxConcurrency = 2, reservedForUserSlots = 1)
            val gates = List(3) { CompletableDeferred<Unit>() }
            val order = Collections.synchronizedList(mutableListOf<String>())

            val pollFirst = async { budget.withPermit { order.add("poll-1"); gates[0].await() } }
            runCurrent()
            assertEquals(listOf("poll-1"), order.toList(), "the poll's first listing fills the share the poll may fill")

            val pollSecond = async { budget.withPermit { order.add("poll-2"); gates[1].await() } }
            runCurrent()
            assertEquals(listOf("poll-1"), order.toList(), "the poll's second listing parks: the reserved slot is not its own")

            val user =
                launch {
                    withContext(Priority.Foreground) {
                        budget.withPermit {
                            order.add("user")
                            gates[2].await()
                        }
                    }
                }
            runCurrent()
            assertEquals(listOf("poll-1", "user"), order.toList(), "the user-driven call takes the reserved slot, not a place behind the poll's listing")

            // A permit the user gave back is still beyond the poll's bound while another poll listing holds one.
            gates[2].complete(Unit)
            user.join()
            runCurrent()
            assertEquals(listOf("poll-1", "user"), order.toList())

            // The poll's second listing runs once the first released its permit: the poll serializes, it never starves.
            gates[0].complete(Unit)
            pollFirst.await()
            runCurrent()
            assertEquals(listOf("poll-1", "user", "poll-2"), order.toList())

            gates[1].complete(Unit)
            pollSecond.await()
        }

    // A poll listing parked on the background share while the reserved slot is free: no permit event follows the
    // promotion, so the promotion itself must run the admission pass, or the user waits for the other poll listing.
    @Test
    fun `a parked poll listing a user-driven caller joins takes the reserved slot at once`() =
        runTest {
            val budget = budget(maxConcurrency = 2, reservedForUserSlots = 1)
            val dedup = InFlightDedup<String, String>()
            val hungPoll = CompletableDeferred<Unit>()
            val pollFirst = async { budget.withPermit { hungPoll.await() } }
            runCurrent()
            val pollSecond = async { dedup.load("folder", Priority.Background) { budget.withPermit { "listed" } } }
            runCurrent()
            assertEquals(1, budget.freeSlots(), "the poll's second listing parks on the poll's share")

            val user = async { dedup.load("folder", Priority.Foreground) { error("joins the in-flight load") } }
            runCurrent()

            assertTrue(user.isCompleted, "the promoted listing went out on the reserved slot, not behind the hung poll listing")
            assertEquals("listed", user.await())
            assertEquals("listed", pollSecond.await())
            hungPoll.complete(Unit)
            pollFirst.await()
        }

    @Test
    fun `with the concurrency at its storm floor the poll still gets the one permit left`() =
        runTest {
            val clock = FakeClock()
            val budget = budget(maxConcurrency = 2, reservedForUserSlots = 1, clock = clock)
            budget.recordThrottle(10)
            budget.recordThrottle(10)
            assertEquals(1, budget.currentConcurrency(), "the storm halved the bound to its floor")

            val ran = AtomicInteger(0)
            val poll = async { budget.withPermit { ran.incrementAndGet() } }
            runCurrent()

            assertEquals(1, ran.get(), "the reservation never takes the poll's last permit")
            poll.await()
        }

    // Owner decision on #74: at a single permit the user operation wins — the poll waits while a user operation wants it.
    @Test
    fun `at the storm floor a waiting user operation gets the last permit before the waiting poll`() =
        runTest {
            val budget = budget(maxConcurrency = 2, reservedForUserSlots = 1)
            budget.recordThrottle(10)
            budget.recordThrottle(10)
            assertEquals(1, budget.currentConcurrency(), "the storm halved the bound to its floor")
            val gate = CompletableDeferred<Unit>()
            val order = Collections.synchronizedList(mutableListOf<String>())
            val holder = async { withContext(Priority.Foreground) { budget.withPermit { gate.await() } } }
            runCurrent()
            val poll = async { budget.withPermit { order.add("poll") } }
            runCurrent()
            val user = async { withContext(Priority.Foreground) { budget.withPermit { order.add("user") } } }
            runCurrent()

            gate.complete(Unit)
            holder.await()
            runCurrent()
            assertEquals("user", order.first(), "the user operation takes the freed last permit ahead of the parked poll")
            user.await()
            poll.await()
            assertEquals(listOf("user", "poll"), order.toList(), "the poll runs once no user operation wants the permit")
        }

    @Test
    fun `reservedSlots counts the user slots the background lane may not take`() =
        runTest {
            assertEquals(0, budget(maxConcurrency = 2).reservedSlots, "a budget without a reservation reserves nothing")
            assertEquals(1, budget(maxConcurrency = 2, reservedForUserSlots = 1).reservedSlots, "one of the two slots is for user ops")
            assertEquals(3, budget(maxConcurrency = 4, reservedForUserSlots = 3).reservedSlots, "the reservation leaves the poll one slot")
            assertEquals(3, budget(maxConcurrency = 4, reservedForUserSlots = 9).reservedSlots, "an oversized reservation still leaves the poll one slot")
        }

    @Test
    fun `reservedSlots is zero at the storm floor, where the poll keeps its one permit`() =
        runTest {
            val budget = budget(maxConcurrency = 2, reservedForUserSlots = 1, clock = FakeClock())
            budget.recordThrottle(10)
            budget.recordThrottle(10)
            assertEquals(1, budget.currentConcurrency(), "the storm halved the bound to its floor")
            assertEquals(0, budget.reservedSlots)
        }

    @Test
    fun `reservedSlots equals the slots a background caller cannot take`() =
        runTest {
            val budget = budget(maxConcurrency = 3, reservedForUserSlots = 1)
            val hold = CompletableDeferred<Unit>()
            val held = List(2) { async { budget.withPermit { hold.await() } } }
            runCurrent()
            assertEquals(1, budget.freeSlots(), "the poll's share is taken; the reserved slot is free")
            val poll = async { budget.withPermit { "ran" } }
            runCurrent()
            assertTrue(!poll.isCompleted, "reservedSlots (${budget.reservedSlots}) of the free slots are not the poll's to take")
            val user = async(Priority.Foreground) { budget.withPermit { "ran" } }
            runCurrent()
            assertTrue(user.isCompleted, "a user caller takes the reserved slot")
            hold.complete(Unit)
            held.forEach { it.await() }
            poll.await()
        }

    @Test
    fun `a storm that halves the concurrency reads as no negative free slot`() =
        runTest {
            val clock = FakeClock()
            val budget = budget(maxConcurrency = 2, clock = clock)
            val gate = CompletableDeferred<Unit>()
            val holders = List(2) { async { budget.withPermit { gate.await() } } }
            runCurrent()
            budget.recordThrottle(1_000)
            budget.recordThrottle(1_000)
            assertEquals(1, budget.currentConcurrency(), "the storm halves the bound, both permits still held")
            assertEquals(0, budget.freeSlots(), "the free count never reads negative")
            gate.complete(Unit)
            holders.forEach { it.await() }
            assertEquals(1, budget.freeSlots(), "the freed permits are counted against the halved bound")
        }

    // The tests below use the default threshold (no `stormThreshold` argument) to pin `min(4, maxConcurrency)`.
    private fun defaultThresholdBudget(
        maxConcurrency: Int,
        clock: () -> Long,
    ) = HttpRetryBudget(maxConcurrency = maxConcurrency, minSpacingMs = 0, stormSpacingMs = 0, clock = clock)

    @Test
    fun `a 2-permit budget opens its circuit after two throttles within 20 s`() {
        val clock = FakeClock()
        val budget = defaultThresholdBudget(maxConcurrency = 2, clock = clock)
        budget.recordThrottle(1_000)
        assertEquals(0L, budget.resumeAfterEpochMs(), "one throttle leaves the circuit closed")
        clock.now += 19_000L
        budget.recordThrottle(1_000)
        assertTrue(budget.resumeAfterEpochMs() > clock.now, "the second throttle inside 20 s opens it")
        assertEquals(1, budget.currentConcurrency(), "and halves the 2-permit bound")
    }

    @Test
    fun `a budget of 4 or more keeps the threshold of 4`() {
        for (max in listOf(4, 6, 8)) {
            val clock = FakeClock()
            val budget = defaultThresholdBudget(maxConcurrency = max, clock = clock)
            repeat(3) { budget.recordThrottle(1_000) }
            assertEquals(0L, budget.resumeAfterEpochMs(), "$max permits: three throttles leave the circuit closed")
            assertEquals(max, budget.currentConcurrency(), "$max permits: no cut yet")
            budget.recordThrottle(1_000)
            assertTrue(budget.resumeAfterEpochMs() > clock.now, "$max permits: the fourth opens it")
            assertEquals(max / 2, budget.currentConcurrency(), "$max permits: halved once")
        }
    }
}
