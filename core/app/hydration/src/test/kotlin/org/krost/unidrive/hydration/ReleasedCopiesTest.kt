package org.krost.unidrive.hydration

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import org.slf4j.LoggerFactory
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** gkrost/universal-drive-core#1711: when [ReleasedCopies] asks for which path. Every time here is virtual. */
@OptIn(ExperimentalCoroutinesApi::class)
class ReleasedCopiesTest {
    private val asked = mutableListOf<Pair<Long, String>>()
    private val usedUntil = mutableMapOf<String, Long>()
    private val open = mutableSetOf<String>()
    private var fails: String? = null

    private fun TestScope.queue(active: Boolean = true) =
        ReleasedCopies(active, delayMs = 5_000, this, Mutex(), LoggerFactory.getLogger("test"), { currentTime }, { usedUntil[it] ?: Long.MIN_VALUE }, { it in open }) {
            asked += currentTime to it
            check(it != fails) { "the delete failed" }
        }

    private fun asked() = asked.sortedWith(compareBy({ it.first }, { it.second }))

    @Test
    fun `each path is asked for once, when its time has come`() =
        runTest {
            val queue = queue()
            queue.offer("/a", 10_000)
            queue.offer("/b", 10_000)
            queue.offer("/c", 25_000)
            advanceUntilIdle()
            assertEquals(listOf(10_000L to "/a", 10_000L to "/b", 25_000L to "/c"), asked())
        }

    @Test
    fun `a released path is asked for after the delay, and never with a content cache`() =
        runTest {
            queue().release("/a")
            queue(active = false).release("/b")
            advanceUntilIdle()
            assertEquals(listOf(5_000L to "/a"), asked())
        }

    @Test
    fun `a later time replaces an earlier one, never the reverse`() =
        runTest {
            val queue = queue()
            queue.offer("/a", 10_000)
            queue.offer("/a", 30_000)
            queue.offer("/a", 20_000)
            advanceUntilIdle()
            assertEquals(listOf(30_000L to "/a"), asked())
        }

    @Test
    fun `a path used since it was offered waits for the end of that use`() =
        runTest {
            val queue = queue()
            queue.offer("/a", 10_000)
            advanceTimeBy(5_000)
            usedUntil["/a"] = 40_000
            advanceUntilIdle()
            assertEquals(listOf(40_000L to "/a"), asked())
        }

    @Test
    fun `a path that may go earlier than the ones before it does not wait for them`() =
        runTest {
            val queue = queue()
            queue.offer("/late", 60_000)
            advanceTimeBy(1_000)
            queue.offer("/early", 6_000)
            advanceUntilIdle()
            assertEquals(listOf(6_000L to "/early", 60_000L to "/late"), asked())
        }

    @Test
    fun `an emptied queue starts again with the next path`() =
        runTest {
            val queue = queue()
            queue.offer("/a", 10_000)
            advanceUntilIdle()
            queue.offer("/b", 20_000)
            advanceUntilIdle()
            assertEquals(listOf(10_000L to "/a", 20_000L to "/b"), asked())
        }

    @Test
    fun `a copy that cannot be asked for does not stop the others`() =
        runTest {
            val queue = queue()
            fails = "/a"
            queue.offer("/a", 10_000)
            queue.offer("/b", 20_000)
            advanceUntilIdle()
            queue.offer("/c", 30_000)
            advanceUntilIdle()
            assertEquals(listOf(10_000L to "/a", 20_000L to "/b", 30_000L to "/c"), asked())
        }

    @Test
    fun `a rename moves the path and what is below it, not a neighbour of the same prefix`() =
        runTest {
            val queue = queue()
            for (path in listOf("/dir", "/dir/a", "/dir2/b")) queue.offer(path, 10_000)
            queue.move("/dir", "/new", open = emptyList())
            advanceUntilIdle()
            assertEquals(listOf("/dir2/b", "/new", "/new/a"), asked().map { it.second })
        }

    @Test
    fun `a file renamed twice while open is known by its last name until its handle closes`() =
        runTest {
            val queue = queue()
            open += "/a"
            queue.move("/a", "/dir/b", open)
            queue.move("/dir", "/new", open)
            assertTrue(queue.isOpenUnderOldName("/new/b"))
            assertFalse(queue.isOpenUnderOldName("/dir/b"))

            open -= "/a"
            assertFalse(queue.isOpenUnderOldName("/new/b"))
            queue.offer("/a", 10_000)
            advanceUntilIdle()
            assertEquals(listOf("/a", "/new/b"), asked().map { it.second })
        }
}
