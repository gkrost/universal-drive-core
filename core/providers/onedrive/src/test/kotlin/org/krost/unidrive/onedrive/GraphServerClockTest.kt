package org.krost.unidrive.onedrive

import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class GraphServerClockTest {
    private var nanos = 5_000_000_000L
    private val clock = GraphServerClock { nanos }

    @Test
    fun `the last answer's clock runs on by the time passed here, in whole seconds`() {
        assertNull(clock.now(), "no answer yet")

        clock.saw("Mon, 14 Dec 2026 08:00:00 GMT")
        nanos += 61_900_000_000L

        assertEquals(Instant.parse("2026-12-14T08:01:01Z"), clock.now())
    }

    @Test
    fun `an answer without a readable date changes nothing`() {
        clock.saw("Mon, 14 Dec 2026 08:00:00 GMT")
        clock.saw(null)
        clock.saw("soon")

        assertEquals(Instant.parse("2026-12-14T08:00:00Z"), clock.now())
    }
}
