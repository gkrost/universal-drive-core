package org.krost.unidrive

import java.time.Duration
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class VersionsToPruneTest {
    private val now = Instant.parse("2026-12-20T00:00:00Z")

    private fun v(
        id: String,
        daysAgo: Long,
        current: Boolean = false,
    ) = RemoteVersion(id, modified = null, size = null, current = current, archived = now.minus(Duration.ofDays(daysAgo)))

    private val versions = listOf(v("cur", 0, current = true), v("d1", 1), v("d10", 10), v("d40", 40), v("d90", 90))

    @Test
    fun `keep N prunes past the newest N older versions and never the current one`() {
        assertEquals(listOf("d40", "d90"), versionsToPrune(versions, keep = 2, olderThan = null, now = now).map { it.id })
        assertEquals(listOf("d1", "d10", "d40", "d90"), versionsToPrune(versions, keep = 0, olderThan = null, now = now).map { it.id })
    }

    @Test
    fun `older-than prunes what was set aside before the cutoff`() {
        assertEquals(listOf("d40", "d90"), versionsToPrune(versions, keep = null, olderThan = Duration.ofDays(30), now = now).map { it.id })
    }

    @Test
    fun `both must hold, and neither selects nothing`() {
        assertEquals(listOf("d90"), versionsToPrune(versions, keep = 3, olderThan = Duration.ofDays(30), now = now).map { it.id })
        assertEquals(emptyList(), versionsToPrune(versions, keep = null, olderThan = null, now = now))
        assertFailsWith<IllegalArgumentException> { versionsToPrune(versions, keep = -1, olderThan = null, now = now) }
    }
}
