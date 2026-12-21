package org.krost.unidrive.http

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import java.io.IOException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * Canary for [isCancelledBySiblingFailure] (#1496). That function recognises the cancel a failing sibling causes by the
 * class name `kotlinx.coroutines.JobCancellationException`, which is internal to kotlinx.coroutines. If a coroutines
 * upgrade renames or moves the class, every sibling cancel would log at WARN again (the volume behind the Internxt 400s
 * of #1387). This test names the cause when that happens, instead of leaving it to a red sibling test.
 *
 * What to do when it fails: read the new class name from the message, update `JOB_CANCELLATION_EXCEPTION` in
 * `RequestMetrics.kt`, or, if coroutines exposes a public way to tell a parent-failure cancel apart, use that and drop
 * the name match together with this canary.
 */
class JobCancellationCanaryTest {
    private val expectedName = "kotlinx.coroutines.JobCancellationException"

    private suspend fun cancelBySibling(failure: Throwable): Throwable {
        val seen = CompletableDeferred<Throwable>()
        runCatching {
            coroutineScope {
                launch(start = CoroutineStart.UNDISPATCHED) {
                    try {
                        awaitCancellation()
                    } catch (e: CancellationException) {
                        seen.complete(e)
                        throw e
                    }
                }
                launch { throw failure }
            }
        }
        return withTimeoutOrNull(5_000) { seen.await() }
            ?: fail("the sibling's failure never reached the observer's catch: the cancel is not observable this way any more")
    }

    @Test
    fun `the class isCancelledBySiblingFailure matches by name still exists`() {
        val loaded =
            try {
                Class.forName(expectedName)
            } catch (e: ClassNotFoundException) {
                fail(
                    "kotlinx.coroutines no longer has $expectedName. RequestMetrics.kt isCancelledBySiblingFailure() matches that " +
                        "class by name, so it now answers false for every sibling cancel and those cancels log at WARN again " +
                        "(#1496). Find the class that carries the \"Parent job is Cancelling\" cancel in this coroutines version " +
                        "and update JOB_CANCELLATION_EXCEPTION.",
                    e,
                )
            }
        assertTrue(CancellationException::class.java.isAssignableFrom(loaded), "$expectedName must still be a CancellationException")
    }

    @Test
    fun `a cancel a failing sibling causes still carries that class name and is recognised`() =
        runBlocking {
            val cancel = cancelBySibling(IOException("sibling failed"))
            assertEquals(
                expectedName,
                cancel.javaClass.name,
                "a sibling's failure now cancels the other children with ${cancel.javaClass.name}, not $expectedName. " +
                    "isCancelledBySiblingFailure() in RequestMetrics.kt matches the old name, so update " +
                    "JOB_CANCELLATION_EXCEPTION (#1496).",
            )
            assertTrue(cancel.isCancelledBySiblingFailure(), "the cancel a failing sibling causes must be recognised (#1496)")
        }
}
