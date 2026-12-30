package org.krost.unidrive.sync

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNotSame
import kotlin.test.assertNull
import kotlin.test.assertSame

/** #1445: which bucket each direction draws from, and what the status reports for it. */
class BandwidthLimitsTest {
    private fun BandwidthLimits.reported() = listOf(shared, download, upload)

    @Test
    fun `without a key of its own both directions share one bucket`() {
        val limits = BandwidthLimits(sharedKib = 512)
        assertEquals(listOf<Int?>(512, 512, 512), limits.reported())
        val pacers = limits.pacers()
        assertSame(assertNotNull(pacers.download), pacers.upload)
        assertSame(pacers.download, pacers.of(PacedDirection.BOTH))
    }

    @Test
    fun `a direction's own key takes it out of the shared bucket`() {
        val limits = BandwidthLimits(sharedKib = 512, downloadKib = 2048)
        assertEquals(listOf<Int?>(512, 2048, 512), limits.reported())
        val pacers = limits.pacers()
        assertNotSame(pacers.download, pacers.upload)
        assertEquals(2048L * 1024, pacers.of(PacedDirection.DOWNLOAD)?.maxBytesPerSecond)
        assertEquals(512L * 1024, pacers.of(PacedDirection.UPLOAD)?.maxBytesPerSecond)
    }

    @Test
    fun `equal keys are still two buckets, and the shared cap then caps nothing`() {
        val limits = BandwidthLimits(sharedKib = 512, downloadKib = 64, uploadKib = 64)
        assertEquals(listOf(null, 64, 64), limits.reported())
        val pacers = limits.pacers()
        assertNotSame(pacers.download, pacers.upload)
    }

    @Test
    fun `an own key of 0 lifts the shared cap for that direction only`() {
        val limits = BandwidthLimits(sharedKib = 512, uploadKib = 0)
        assertEquals(listOf(512, 512, null), limits.reported())
        assertNull(limits.pacers().upload)
        assertNotNull(limits.pacers().download)
    }

    @Test
    fun `a transfer that can move both ways takes the slower bucket`() {
        assertEquals(64L * 1024, BandwidthLimits(sharedKib = 512, uploadKib = 64).pacers().of(PacedDirection.BOTH)?.maxBytesPerSecond)
        assertEquals(64L * 1024, BandwidthLimits(downloadKib = 64).pacers().of(PacedDirection.BOTH)?.maxBytesPerSecond, "the only cap there is")
        assertNull(BandwidthLimits().pacers().of(PacedDirection.BOTH))
    }
}
