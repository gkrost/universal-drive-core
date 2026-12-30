package org.krost.unidrive.sync

import kotlin.test.Test
import kotlin.test.assertEquals

class EngineSettingsLineTest {
    @Test
    fun `the line names the settings, says default for an unset width and none for an unset byte-rate cap`() {
        assertEquals(
            "engine settings: verify_integrity=true max_pending_attempts=7 max_concurrent_large_downloads=2 download_limit_kib=512 upload_limit_kib=64",
            engineSettingsLine(verifyIntegrity = true, maxPendingAttempts = 7, maxConcurrentLargeDownloadsOverride = 2, bandwidthLimits = BandwidthLimits(sharedKib = 512, uploadKib = 64)),
        )
        assertEquals(
            "engine settings: verify_integrity=false max_pending_attempts=8 max_concurrent_large_downloads=default download_limit_kib=none upload_limit_kib=none",
            engineSettingsLine(verifyIntegrity = false, maxPendingAttempts = 8, maxConcurrentLargeDownloadsOverride = null, bandwidthLimits = BandwidthLimits()),
        )
    }
}
