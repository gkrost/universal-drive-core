package org.krost.unidrive.sync

import kotlin.test.Test
import kotlin.test.assertEquals

/** gkrost/unidrive-cli#1081: what the reader of an idle connection sleeps for, as a pure function (no clock, no socket). */
class IpcIdleRecheckTest {
    private val hour = 3_600_000L

    private fun idle(
        sinceMs: Long,
        exempt: Boolean = false,
        holds: Boolean = false,
        injected: Boolean = false,
        timeoutMs: Long = hour,
    ) = IpcIdleRecheck.idleDelayMs(timeoutMs, sinceMs, exempt, { holds }, injected)

    @Test
    fun `an idle connection sleeps for the time its timeout has left`() {
        assertEquals(hour, idle(0))
        assertEquals(hour - 1_234, idle(1_234))
    }

    @Test
    fun `a connection with no timeout or an exempt one sleeps until an event`() {
        assertEquals(null, idle(0, timeoutMs = 0))
        assertEquals(null, idle(0, exempt = true))
    }

    @Test
    fun `a connection whose time is up and that holds nothing is looked at again at once`() {
        assertEquals(1L, idle(hour + 5))
    }

    @Test
    fun `a connection that holds something is not polled each second once its time is up`() {
        assertEquals(IpcIdleRecheck.HOLD_RECHECK_MS, idle(hour + 5, holds = true))
        assertEquals(hour - 10, idle(10, holds = true), "before its time is up the hold does not matter")
    }

    @Test
    fun `a server on an injected clock looks again every second at most`() {
        assertEquals(IpcIdleRecheck.INJECTED_CLOCK_CAP_MS, idle(0, injected = true))
        assertEquals(500L, idle(hour - 500, injected = true))
    }

    @Test
    fun `the handshake and the idle time give the shorter of the two`() {
        assertEquals(250L, IpcIdleRecheck.delayMs(250, hour))
        assertEquals(250L, IpcIdleRecheck.delayMs(null, 250))
        assertEquals(null, IpcIdleRecheck.delayMs(null, null))
    }
}
