package org.krost.unidrive.testing

import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals

class StagedResetTest {
    @Test
    fun `no byte is sent once the file holds some, so the body can end before its break point`() =
        runTest {
            val writes = mutableListOf<Pair<Int, Int>>()
            var staged = 0L

            StagedReset { staged }.sendUntilStaged(1_500) { from, to ->
                writes += from to to
                staged = to.toLong()
            }

            assertEquals(listOf(0 to 1_496), writes)
        }
}
