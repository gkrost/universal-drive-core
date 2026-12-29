package org.krost.unidrive.sync

/**
 * The one INFO line an engine writes when it is built, naming the three per-profile settings the commands hand it
 * (#1495): whether a download is verified against the provider's hash, how often a failed local change is retried
 * before it is left alone, and the profile's cap on concurrent large downloads (`default` when none is set: the
 * provider's audited cap applies). It reads the engine's own values, not the configuration's, so a command that stops
 * handing one over shows the default here, and the tests of `sync` and `daemon run` read it.
 */
fun engineSettingsLine(
    verifyIntegrity: Boolean,
    maxPendingAttempts: Int,
    maxConcurrentLargeDownloadsOverride: Int?,
): String =
    "engine settings: verify_integrity=$verifyIntegrity max_pending_attempts=$maxPendingAttempts " +
        "max_concurrent_large_downloads=${maxConcurrentLargeDownloadsOverride ?: "default"}"
