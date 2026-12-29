package org.krost.unidrive.sync

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#1081: the socket watcher looks at its socket file every round (a stat, no wake of anything else) but
 * connects to itself only every probe interval, not every 5 s. A replacement that the file's identity shows is still found
 * at once; the probe is for the one the identity cannot show (a reused inode, or Windows, which has no identity).
 */
class IpcSocketProbeCadenceTest {
    private lateinit var base: Path
    private var server: IpcServer? = null

    @BeforeTest
    fun setUp() {
        base = TestScratch.directory("ipc-probe-cadence")
    }

    @AfterTest
    fun tearDown() {
        server?.close()
    }

    private suspend fun await(condition: () -> Boolean): Boolean {
        val deadline = System.currentTimeMillis() + 10_000
        while (!condition()) {
            if (System.currentTimeMillis() > deadline) return false
            delay(5)
        }
        return true
    }

    @Test
    fun `a healthy socket is not probed on every round`() =
        runBlocking(Dispatchers.IO) {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            try {
                val ipc = IpcServer(base.resolve("d.sock")).also { server = it }
                ipc.socketWatchIntervalMs = 10
                ipc.socketProbeIntervalMs = ONE_HOUR_MS
                ipc.start(scope)

                assertTrue(await { ipc.socketChecks >= ROUNDS }, "the watcher ran $ROUNDS rounds")

                assertEquals(0, ipc.socketProbeSuccesses, "and made no connect to itself in them")
                assertEquals(0, ipc.socketRebinds)
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a socket without a file identity is probed once its probe interval is up`() =
        runBlocking(Dispatchers.IO) {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            try {
                val ipc = IpcServer(base.resolve("d.sock")).also { server = it }
                ipc.socketWatchIntervalMs = 10
                ipc.socketProbeIntervalMs = 100
                ipc.socketFileIdentity = { null } // Windows: no inode view, so the probe is the only proof the file is ours
                ipc.start(scope)

                assertTrue(await { ipc.socketProbeSuccesses >= 2 }, "it still proves, from time to time, that a connect reaches it")
                assertEquals(0, ipc.socketRebinds)
            } finally {
                scope.cancel()
            }
        }

    private companion object {
        const val ONE_HOUR_MS = 3_600_000L
        const val ROUNDS = 8
    }
}
