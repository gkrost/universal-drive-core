package org.krost.unidrive.sync

const val MAX_CONCURRENT_TRANSFERS: Int = 16

const val MAX_CONCURRENT_LARGE_DOWNLOADS: Int = 16

const val MAX_PENDING_ATTEMPTS: Int = 100

// Kept in step by hand with HydrationImpl.DEFAULT_UPLOAD_QUEUE_DEPTH (:app:hydration does not depend on this module).
const val DEFAULT_UPLOAD_QUEUE_DEPTH: Int = 256

const val MAX_UPLOAD_QUEUE_DEPTH: Int = 4096

// Kept in step by hand with HydrationImpl.CACHE_ACCESS_GRACE_MS.
const val DEFAULT_CACHE_ACCESS_GRACE_MS: Long = 60_000L

const val MAX_CACHE_ACCESS_GRACE_MS: Long = 3_600_000L

/** Configured transfer budget, or null for the provider's audited cap. */
fun SyncConfig.maxConcurrentTransfersOverride(profileName: String): Int? =
    providers[profileName]?.maxConcurrentTransfersOverride

/** Configured large-file download width, or null for the provider's audited cap. */
fun SyncConfig.maxConcurrentLargeDownloadsOverride(profileName: String): Int? =
    providers[profileName]?.maxConcurrentLargeDownloadsOverride

fun SyncConfig.uploadQueueDepth(profileName: String): Int =
    providers[profileName]?.uploadQueueDepth ?: DEFAULT_UPLOAD_QUEUE_DEPTH

/** Total attempts to apply a remote change locally, counting the first attempt. */
fun SyncConfig.maxPendingAttempts(profileName: String): Int =
    providers[profileName]?.maxPendingAttemptsOverride ?: org.krost.unidrive.sync.model.PendingLocal.MAX_ATTEMPTS

fun SyncConfig.cacheAccessGraceMs(profileName: String): Long =
    providers[profileName]?.cacheAccessGraceMs ?: DEFAULT_CACHE_ACCESS_GRACE_MS

// Kept in step by hand with DownloadStallWatchdog.DEFAULT_TIMEOUT_MS.
const val DEFAULT_DOWNLOAD_STALL_TIMEOUT_SECONDS: Long = 600L

const val MIN_DOWNLOAD_STALL_TIMEOUT_SECONDS: Long = 60L

const val MAX_DOWNLOAD_STALL_TIMEOUT_SECONDS: Long = 86_400L

data class DownloadStallTimeout(
    val seconds: Long,
    val source: String,
) {
    companion object {
        const val SOURCE_DEFAULT = "default"
        const val SOURCE_CONFIG = "config"

        val DEFAULT = DownloadStallTimeout(DEFAULT_DOWNLOAD_STALL_TIMEOUT_SECONDS, SOURCE_DEFAULT)
    }
}

fun SyncConfig.downloadStallTimeout(profileName: String): DownloadStallTimeout =
    providers[profileName]?.downloadStallTimeoutSeconds?.let { DownloadStallTimeout(it, DownloadStallTimeout.SOURCE_CONFIG) }
        ?: DownloadStallTimeout.DEFAULT

const val MAX_TOMBSTONE_RETENTION_DAYS: Int = 3650

/** Days to keep `DELETED` tombstone rows before daemon purge; 0 = keep all. */
fun SyncConfig.tombstoneRetentionDays(profileName: String): Int =
    providers[profileName]?.tombstoneRetentionDays ?: DEFAULT_TOMBSTONE_RETENTION_DAYS

fun SyncConfig.verifyIntegritySetting(profileName: String): Boolean =
    verifyIntegrityEffective(providers[profileName]?.verifyIntegrityOverride, verifyIntegrity)

fun verifyIntegrityEffective(
    own: Boolean?,
    general: Boolean?,
): Boolean = own ?: general ?: false

/** KiB/s caps per direction; 0 = no cap. */
data class DirectionKbps(
    val download: Int? = null,
    val upload: Int? = null,
)

internal fun directionKbps(
    section: String,
    download: Int?,
    upload: Int?,
): DirectionKbps {
    for ((key, value) in listOf("max_download_kbps" to download, "max_upload_kbps" to upload)) {
        if (value != null && value < 0) throw ConfigValueException("$section $key = $value: must be 0 (no cap) or more.")
    }
    return DirectionKbps(download, upload)
}

/** Precedence: direction's own key, profile over `[general]`, then [shared] budget. */
fun bandwidthLimitsOf(
    shared: Int?,
    general: DirectionKbps,
    own: DirectionKbps,
): BandwidthLimits = BandwidthLimits(shared, own.download ?: general.download, own.upload ?: general.upload)

/** A [flag] (`--max-bandwidth-kib`) replaces every key for both directions; 0 = none. */
fun SyncConfig.bandwidthLimits(
    profileName: String,
    flag: Int? = null,
): BandwidthLimits =
    if (flag != null) {
        BandwidthLimits(flag)
    } else {
        bandwidthLimitsOf(maxBandwidthKbps, directionKbps, providers[profileName]?.directionKbps ?: DirectionKbps())
    }

internal fun validateDaemonLimit(
    profile: String,
    key: String,
    value: Long?,
    min: Long,
    max: Long,
) {
    if (value != null && value !in min..max) {
        throw ConfigValueException("[providers.$profile] $key = $value: must be a whole number from $min to $max.")
    }
}
