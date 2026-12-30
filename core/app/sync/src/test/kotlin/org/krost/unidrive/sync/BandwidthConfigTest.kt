package org.krost.unidrive.sync

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** #1445: `max_download_kbps` and `max_upload_kbps`, in `[general]` and in a profile section. */
class BandwidthConfigTest {
    private fun config(
        general: String = "",
        own: String = "",
    ) = SyncConfig.parse("[general]\n$general\n[providers.work]\ntype = \"localfs\"\nmode = \"mount\"\n$own\n", "work")

    @Test
    fun `the profile's value wins over general, key by key`() {
        val limits = config("max_bandwidth_kbps = 100\nmax_download_kbps = 200\nmax_upload_kbps = 300", own = "max_upload_kbps = 30").bandwidthLimits("work")
        assertEquals(BandwidthLimits(100, downloadKib = 200, uploadKib = 30), limits)
    }

    @Test
    fun `a profile's 0 lifts what general sets`() {
        val limits = config("max_bandwidth_kbps = 100\nmax_download_kbps = 200", own = "max_download_kbps = 0").bandwidthLimits("work")
        assertEquals(listOf(null, 100), listOf(limits.download, limits.upload))
    }

    @Test
    fun `without the keys the shared one covers both`() {
        assertEquals(BandwidthLimits(100), config("max_bandwidth_kbps = 100").bandwidthLimits("work"))
        assertEquals(BandwidthLimits(), config().bandwidthLimits("work"))
    }

    @Test
    fun `a negative value is refused, naming the section and the key`() {
        val general = assertFailsWith<ConfigValueException> { config("max_download_kbps = -1") }
        assertTrue("[general] max_download_kbps = -1" in general.message.orEmpty(), general.message)
        val own = assertFailsWith<ConfigValueException> { config(own = "max_upload_kbps = -1") }
        assertTrue("[providers.work] max_upload_kbps = -1" in own.message.orEmpty(), own.message)
    }
}
