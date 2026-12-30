package org.krost.unidrive.sync

import kotlin.test.Test
import kotlin.test.assertEquals

class EngineSettingsLineTest {
    @Test
    fun `the line names the three settings and says default for an unset cap`() {
        assertEquals(
            "engine settings: verify_integrity=true max_pending_attempts=7 max_concurrent_large_downloads=2",
            engineSettingsLine(verifyIntegrity = true, maxPendingAttempts = 7, maxConcurrentLargeDownloadsOverride = 2),
        )
        assertEquals(
            "engine settings: verify_integrity=false max_pending_attempts=8 max_concurrent_large_downloads=default",
            engineSettingsLine(verifyIntegrity = false, maxPendingAttempts = 8, maxConcurrentLargeDownloadsOverride = null),
        )
    }
}
