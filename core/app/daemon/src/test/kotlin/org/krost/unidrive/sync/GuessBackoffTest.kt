package org.krost.unidrive.sync

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.test.runTest
import org.slf4j.LoggerFactory
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * The growing wrong-passphrase delay (gkrost/unidrive-cli#1046 item 1): doubles per wrong guess in a row from 250 ms, at
 * most 30 s, reset by a right passphrase, one log line per wrong guess. One test per invariant; the verbs' use of it is
 * pinned in PresenceProofsTest and VaultRpcHandlerTest.
 */
class GuessBackoffTest {
    private var nowNanos = 0L
    private val waits = mutableListOf<Long>()

    private fun backoff() = GuessBackoff(delayFn = { waits += it; nowNanos += it * 1_000_000 }, nowNanos = { nowNanos })

    @Test
    fun the_delay_doubles_per_wrong_guess_in_a_row() =
        runTest {
            val b = backoff()
            repeat(5) { b.failed("vault.unlock") }
            assertEquals(listOf(250L, 500L, 1_000L, 2_000L, 4_000L), waits)
        }

    @Test
    fun the_delay_never_shrinks_and_stops_at_30_seconds() =
        runTest {
            val b = backoff()
            repeat(40) { b.failed("vault.unlock") }
            assertEquals(waits.sorted(), waits, "monotonic across the streak")
            assertEquals(GuessBackoff.MAX_DELAY_MS, waits.last())
            assertEquals(30_000L, waits.max(), "never above 30 s")
            assertEquals(30_000L, GuessBackoff.delayFor(Int.MAX_VALUE))
        }

    @Test
    fun a_right_passphrase_resets_the_delay() =
        runTest {
            val b = backoff()
            repeat(4) { b.failed("vault.unlock") }
            b.succeeded()
            b.failed("vault.unlock")
            assertEquals(250L, waits.last())
        }

    @Test
    fun every_wrong_guess_writes_one_log_line_that_names_the_verb() =
        runTest {
            val logger = LoggerFactory.getLogger(GuessBackoff::class.java) as ch.qos.logback.classic.Logger
            val appender = ListAppender<ILoggingEvent>().also { it.start() }
            logger.addAppender(appender)
            try {
                val b = backoff()
                b.failed("vault.unlock")
                b.failed("presence.enroll")
                b.failed("vault.unlock")
            } finally {
                logger.detachAppender(appender)
                appender.stop()
            }
            val lines = appender.list.map { it.formattedMessage }
            assertEquals(3, lines.size, "one line per wrong guess: $lines")
            assertTrue(lines[1].startsWith("presence.enroll: wrong vault passphrase, 2 in a row"), lines[1])
            assertTrue(lines[2].contains("1000 ms"), lines[2])
        }

    @Test
    fun without_a_wrong_guess_nothing_waits() =
        runTest {
            val b = backoff()
            b.awaitQuiet()
            b.succeeded()
            b.awaitQuiet()
            assertEquals(emptyList(), waits)
        }

    @Test
    fun await_quiet_waits_out_only_what_is_left_of_the_last_delay() =
        runTest {
            val b = backoff()
            b.failed("presence.enroll")
            b.failed("presence.enroll") // 500 ms, already spent by the reply's own wait
            b.awaitQuiet()
            assertEquals(listOf(250L, 500L), waits, "a sequential guesser waits once per guess")
            nowNanos -= 200 * 1_000_000L // a parallel caller that arrives 300 ms into the 500 ms
            b.awaitQuiet()
            assertEquals(200L, waits.last())
        }
}
