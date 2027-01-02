package org.krost.unidrive.sync

import kotlinx.serialization.Serializable

@Serializable
data class RawSyncConfig(
    val general: RawGeneral = RawGeneral(),
    val providers: Map<String, RawProvider> = emptyMap(),
)

@Serializable
data class RawGeneral(
    // Opt-in default profile when invoked without -p; falls back to ProviderRegistry.defaultProvider().
    val default_profile: String? = null,
    val sync_root: String? = null,
    val poll_interval: Int? = null,
    val min_poll_interval: Int? = null,
    val max_poll_interval: Int? = null,
    val conflict_policy: String? = null,
    val log_file: String? = null,
    val max_bandwidth_kbps: Int? = null,
    val max_download_kbps: Int? = null,
    val max_upload_kbps: Int? = null,
    val max_delete_percentage: Int? = null,
    // Absolute cap, per-subtree %, and majority rule (> half of tracked rows) beside max_delete_percentage.
    val max_delete_absolute: Int? = null,
    val max_delete_per_subtree_percent: Int? = null,
    val max_delete_majority: Boolean? = null,
    val sync_direction: String? = null,
    val client_location: String? = null,
    val client_network: String? = null,
    val exclude_patterns: List<String>? = null,
    val desktop_notifications: Boolean? = null,
    val verify_integrity: Boolean? = null,
    // TTL of the daemon's quota snapshot in minutes; 0 = off.
    val quota_refresh_minutes: Int? = null,
    val use_trash: Boolean? = null,
    val trash_emulation: Boolean? = null,
    val trash_retention_days: Int? = null,
    val file_versioning: Boolean? = null,
    val max_versions: Int? = null,
    val version_retention_days: Int? = null,
    // Process delta pages as they arrive; null uses the migration default (sync_state key `streaming_reconciliation_enabled`).
    val streaming_reconciliation: Boolean? = null,
    // Absolute path to the unlock helper (docs/dev/specs/unlock-helper-protocol.md). Never a PATH lookup; missing path errors.
    val unlock_helper: String? = null,
    // If true, a headless daemon that cannot resolve the vault passphrase exits 78 instead of starting locked.
    val require_vault: Boolean? = null,
    val require_presence: String? = null, // off (default) | destructive | admin — PresencePolicy
)

@Serializable
data class RawProvider(
    val type: String? = null,
    // "mirror" | "mount" — fixed after creation; absent is refused.
    val mode: String? = null,
    // Display text only; never an identity (profile key stays the config key/dir/socket id).
    val label: String? = null,
    val sync_root: String? = null,
    val root_path: String? = null, // localfs alternative
    // localfs: accept a drive/filesystem root as root_path.
    @Serializable(with = BooleanOrStringSerializer::class)
    val allow_drive_root: Boolean? = null,
    // Sync settings
    val pin_patterns: RawPinPatterns? = null,
    val conflict_overrides: Map<String, String>? = null,
    val exclude_patterns: List<String>? = null,
    // Remote subtree(s) to sync; absent = whole drive. CLI --sync-path overrides.
    @Serializable(with = StringOrListSerializer::class)
    val sync_path: List<String>? = null,
    // Hydration cache budget in bytes; 0 = unlimited, < 0 = off, absent = off.
    val hydration_cache_max_bytes: Long? = null,
    // Guard switches (default off).
    val bulk_reap_guard: Boolean? = null,
    val top_level_guard: Boolean? = null,
    // Daemon cloud poll interval in seconds; 0 = off, absent = 60.
    val daemon_poll_seconds: Int? = null,
    // Overrides [general] require_presence ("off" included).
    val require_presence: String? = null,
    // Also read `.gitignore` files beside `.unidrive.ignore`. Absent = off.
    val honor_gitignore: Boolean? = null,
    // Account ignore rules in git syntax (distinct from glob exclude_patterns).
    val ignore_rules: List<String>? = null,
    // Read-only virtual folder names under the profile root (single name, no path).
    val trash_folder_name: String? = null,
    val backups_folder_name: String? = null,
    // auto | true | false; absent = off. auto applies only when sync_path is empty.
    @Serializable(with = ShowBackupsSerializer::class)
    val show_backups: ShowBackups? = null,
    val shared_folder_name: String? = null,
    val shared_view: Boolean? = null,
    val recents_folder_name: String? = null,
    val recents_view: Boolean? = null,
    val recents_limit: Int? = null,
    val favorites_folder_name: String? = null,
    val favorites_view: Boolean? = null,
    // S3 credentials
    val bucket: String? = null,
    val region: String? = null,
    val endpoint: String? = null,
    val access_key_id: String? = null,
    val secret_access_key: String? = null,
    // SFTP credentials
    val host: String? = null,
    val port: Int? = null,
    val user: String? = null,
    val remote_path: String? = null,
    val password: String? = null,
    // WebDAV credentials (reuses `user` and `password` from above)
    val url: String? = null,
    // HiDrive credentials
    val client_id: String? = null,
    val client_secret: String? = null,
    // OneDrive credentials; oauth_redirect_host (OneDrive, Dropbox) is the sign-in redirect host, absent = 127.0.0.1
    val authority_url: String? = null,
    val application_id: String? = null,
    val oauth_redirect_host: String? = null,
    val include_shared: Boolean? = null,
    // OneDrive remote-change notifications wake the poll. Absent = on; false = poll only.
    val remote_notifications: Boolean? = null,
    val webhook: Boolean? = null,
    val webhook_port: Int? = null,
    val webhook_url: String? = null,
    // Client-side content encryption (X-tra); absent = off.
    val xtra_encryption: Boolean? = null,
    // "aes-gcm-sym" | "aes-gcm" (absent default) | "age-v1" | "tink-aes-gcm" | "aes-gcm-pq".
    val xtra_algorithm: String? = null,
    // Opt-in name/tree encryption; requires current xtra_name_encryption_acknowledged or start is refused.
    val xtra_name_encryption: Boolean? = null,
    val xtra_name_encryption_acknowledged: Int? = null,
    // Skip first-sync enumeration by adopting provider cursor (OneDrive/Graph only; warn+no-op elsewhere).
    val fast_bootstrap: Boolean? = null,
    // Internxt: rename prior content to *.unidrive-prev-<utcStamp> before replaceFile. Default off.
    val keep_overwritten: Boolean? = null,
    // Internxt: accept downloads whose recorded shard hash cannot be checked. Default off.
    val allow_unverified_shard_hash: Boolean? = null,
    // Internxt: refuse names incompatible with official clients before any request. Default off.
    val internxt_strict_names: Boolean? = null,
    // S3: omit pre-PUT HEAD when If-None-Match is unsupported; trusts listing. Default off.
    val s3_create_from_listing: Boolean? = null,
    // S3: skip HEAD after single-part upload (uses PUT Date as Last-Modified). Default off.
    val s3_no_head: Boolean? = null,
    // Per-profile overrides of [general] keys.
    val sync_direction: String? = null,
    val file_versioning: Boolean? = null,
    val max_versions: Int? = null,
    val trash_emulation: Boolean? = null,
    val trash_retention_days: Int? = null,

    // Multipart upload policy (concurrency 1..16, chunk >= 5 MB, cutoff >= 100 MB).
    val upload_concurrency: Int? = null,
    val upload_chunk_mb: Int? = null,
    val upload_cutoff_mb: Int? = null,
    // OneDrive only: fragment size in MiB (multiple of 5, 5..50; default 10).
    val upload_fragment_mb: Int? = null,
    // OneDrive only: re-dial slow download stream with Range (default off).
    val download_slow_redial: Boolean? = null,
    // Daemon transfer budget, clamped to provider's audited cap. `unidrive sync` ignores this.
    val max_concurrent_transfers: Int? = null,
    // Large-file download concurrency, clamped to provider's audited cap.
    val max_concurrent_large_downloads: Int? = null,
    // Queued mount uploads before open_write back-pressures; absent = 256. Mount only.
    val upload_queue_depth: Int? = null,
    // Ms a hydration-cache file stays un-evictable after last use; absent = 60000. Mount only.
    val cache_access_grace_ms: Long? = null,
    // Seconds a hydration download may stall before abort/retry; absent = 600.
    val download_stall_timeout: Long? = null,
    // Days DELETED tombstones stay in state.db before daemon purge; absent = 90, 0 = keep.
    val tombstone_retention_days: Int? = null,
    val verify_integrity: Boolean? = null,
    val max_pending_attempts: Int? = null,
    val max_download_kbps: Int? = null,
    val max_upload_kbps: Int? = null,
)

@Serializable
data class RawPinPatterns(
    val include: List<String> = emptyList(),
    val exclude: List<String> = emptyList(),
)
