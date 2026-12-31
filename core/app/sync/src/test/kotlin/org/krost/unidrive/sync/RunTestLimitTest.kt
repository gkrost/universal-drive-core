package org.krost.unidrive.sync

import kotlin.test.Test
import kotlin.test.assertEquals

/** The limit of `runTest` comes from the `Test` task config in the root build (#1820). */
class RunTestLimitTest {
    @Test
    fun `runTest may take ten minutes on Windows and keeps its one minute elsewhere`() {
        val windows = System.getProperty("os.name").startsWith("Windows")
        assertEquals(if (windows) "10m" else null, System.getProperty("kotlinx.coroutines.test.default_timeout"))
    }
}
