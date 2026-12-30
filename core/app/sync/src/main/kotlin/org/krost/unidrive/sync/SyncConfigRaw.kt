package org.krost.unidrive.sync

import kotlinx.serialization.Serializable

@Serializable
data class RawSyncConfig(
    val general: RawGeneral = RawGeneral(),
    val providers: Map<String, RawProvider> = emptyMap(),
)

@Serializable
data class RawGeneral(
    // UD-252: explicit opt-in to pin "the default profile" when invoked without -p.
    // Honoured by both the CLI and the MCP jar via [SyncConfig.resolveDefaultProfile].
    // When unset, both jars fall back to `ProviderRegistry.defaultProvider()`
    // (UD-012; "localfs" when discovered, else the first SPI-discovered factory).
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
    // UD-265: an absolute cap (wide blast on a large drive: 405 deletes = 0.14 % of 280k entries, the 2026-05-16 incident)
    // and a per-subtree percentage beside max_delete_percentage; #1029: the majority rule (> half of the tracked rows).
    val max_delete_absolute: Int? = null,
    val max_delete_per_subtree_percent: Int? = null,
    val max_delete_majority: Boolean? = null,
    val sync_direction: String? = null,
    val client_location: String? = null,
    val client_network: String? = null,
    val exclude_patterns: List<String>? = null,
    val desktop_notifications: Boolean? = null,
    val verify_integrity: Boolean? = null,
    // archive#655: TTL of the daemon's quota snapshot in daemon.status (quota), in minutes; 0 = off.
    val quota_refresh_minutes: Int? = null,
    val use_trash: Boolean? = null,
    val trash_emulation: Boolean? = null,
    val trash_retention_days: Int? = null,
    val file_versioning: Boolean? = null,
    val max_versions: Int? = null,
    val version_retention_days: Int? = null,
    // Streaming reconciliation: process delta pages as they arrive instead
    // of accumulating the entire remote inventory before reconciling.
    // Per-page resolveSlice fires safe-now actions for the paths a page carries
    // (downloads, placeholder creates, uploads paired with a remote item) immediately
    // and defers deletion-bearing actions to scan-end so the
    // detectMissingAfterFullSync guard still gates them. Local changes no page
    // carries (uploads, local deletes) are planned once at scan-end.
    // Three-valued: true forces on, false forces off, null leaves it to
    // the migration default — on for new installs, off for upgrades, with
    // an auto-flip to on after the first successful streaming scan
    // (sync_state key `streaming_reconciliation_enabled`). CLI flag wins
    // over this key.
    val streaming_reconciliation: Boolean? = null,
    // issue#796: absolute install path of the unlock helper (docs/dev/specs/unlock-helper-protocol.md),
    // the platform-neutral step between the systemd credential and the console prompt in the
    // passphrase chain (vault and X-tra). Never a PATH lookup: the value must be absolute, and a
    // configured path that is missing or not a regular file is an error that names it, not a skip.
    val unlock_helper: String? = null,
    // issue#796: true = a headless daemon run that cannot resolve the vault passphrase at start
    // exits 78 (the hosting-contract refusal the shipped systemd units treat as a clean stop)
    // instead of starting locked. False/unset = the daemon starts locked and waits for
    // `vault.unlock` when vault.enc exists and no passphrase source answers.
    val require_vault: Boolean? = null,
    val require_presence: String? = null, // gkrost/unidrive-cli#798: off (default) | destructive | admin — PresencePolicy
)

@Serializable
data class RawProvider(
    // Profile metadata
    val type: String? = null,
    // archive#603 (U4): the profile's hosting mode, "mirror" | "mount" — chosen at creation, fixed afterwards.
    // Absent = a modeless profile, which every command refuses (no legacy support; see ProfileMode).
    val mode: String? = null,
    // Free display text for front-ends (stored as typed). Never an identity: the profile name stays the
    // config key, state directory, socket and sync-root id, and changing the label renames nothing.
    val label: String? = null,
    val sync_root: String? = null,
    val root_path: String? = null, // localfs alternative
    // localfs: accept a drive/filesystem root as root_path (refused by default).
    @Serializable(with = BooleanOrStringSerializer::class)
    val allow_drive_root: Boolean? = null,
    // Sync settings
    val pin_patterns: RawPinPatterns? = null,
    val conflict_overrides: Map<String, String>? = null,
    val exclude_patterns: List<String>? = null,
    // Remote subtree(s) this profile syncs, e.g. "/_INBOX" or ["/_INBOX", "/alice_ssh"].
    // Absent = the whole drive. The CLI --sync-path overrides it per invocation.
    @Serializable(with = StringOrListSerializer::class)
    val sync_path: List<String>? = null,
    // archive#450: budget of this profile's hydration cache in bytes (the copies the mount's reads and
    // writes leave under ~/.cache/unidrive/hydration/<profile>). 0 = unlimited, below 0 = no content cache.
    // Absent = the default (#404: the cache is off).
    val hydration_cache_max_bytes: Long? = null,
    // Guard switches (default off). `bulk_reap_guard = true` holds a bulk remote disappearance for a second full listing
    // instead of reaping it at once; `top_level_guard = true` keeps the never-hydrated top-level skip.
    val bulk_reap_guard: Boolean? = null,
    val top_level_guard: Boolean? = null,
    // archive#463: how often `daemon run` polls the cloud for changes made elsewhere, in seconds. 0 = off.
    // Absent = the default (60). `daemon run --poll-interval` overrides it.
    val daemon_poll_seconds: Int? = null,
    // #1553: this profile's presence policy ("off" | "destructive" | "admin") over `[general] require_presence`; its own
    // value wins, "off" included. Absent = the `[general]` value.
    val require_presence: String? = null,
    // archive#660: also read `.gitignore` files as ignore rules (beside `.unidrive.ignore`). Absent = off.
    val honor_gitignore: Boolean? = null,
    // archive#660: the account's own ignore rules, git syntax, applied at the root (below every rule file, above the
    // built-in defaults). Not the same as exclude_patterns, which keep their glob syntax and meaning.
    val ignore_rules: List<String>? = null,
    // The name of the virtual folder that shows what the provider keeps in its trash (the trash namespace, read-only,
    // under the root of the profile). Absent = "Papierkorb". A client sets it from its UI language; one folder name, no path.
    val trash_folder_name: String? = null,
    // The name of the virtual folder that shows the account's backup devices (read-only, under the root of the profile).
    // Absent = "Backups". A client sets it from its UI language; one folder name, no path. Not the trash folder's name.
    val backups_folder_name: String? = null,
    // Whether that folder is shown: auto, true, or false. Absent stays off (not auto). auto only when sync_path is empty.
    @Serializable(with = ShowBackupsSerializer::class)
    val show_backups: ShowBackups? = null,
    // The name of the virtual folder that lists the items the account shares with others (the Shared view, read-only, under
    // the root of the profile). Absent = "Shared". A client sets it from its UI language; one folder name, no path.
    val shared_folder_name: String? = null,
    // Whether the profile shows that folder. Absent = DEFAULT_SHARED_VIEW. Only a mount profile of a provider that declares the view
    // shows it.
    val shared_view: Boolean? = null,
    // The Recents view (the account's most recently changed files, read-only, under the root of the profile): the name of its
    // folder (absent = "Recents"; one folder name, no path), whether the profile shows it (absent = DEFAULT_RECENTS_VIEW) and how many
    // files it lists at most (absent = DEFAULT_RECENTS_LIMIT).
    val recents_folder_name: String? = null,
    val recents_view: Boolean? = null,
    val recents_limit: Int? = null,
    // The Favorites view (the account's favorite files, read-only, under the root of the profile): the name of its folder
    // (absent = "Favorites"; one folder name, no path) and whether the profile shows it (absent = DEFAULT_FAVORITES_VIEW).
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
    // archive#111: OneDrive remote-change notifications (Graph's socket.io endpoint) wake the poll. Absent = on; false = poll only.
    val remote_notifications: Boolean? = null,
    // OneDrive webhook
    val webhook: Boolean? = null,
    val webhook_port: Int? = null,
    val webhook_url: String? = null,
    // Client-side encryption of this profile's file content (the X-tra layer): every file is encrypted before it
    // reaches the provider and decrypted on the way back; names, sizes and the tree stay as they are. One key per
    // installation, beside the vault (`unidrive xtra init`). Absent = off.
    val xtra_encryption: Boolean? = null,
    // The X-tra content algorithm when xtra_encryption is on: "aes-gcm-sym" (4, file keys under a symmetric master
    // key), "aes-gcm" (1, RSA-2048-wrapped file keys), "age-v1" (2, standard age files an offline `age` tool decrypts)
    // or "tink-aes-gcm" (3, Tink AES-GCM-HKDF streaming). Absent = "aes-gcm" (the old default); the CLI writes
    // "aes-gcm-sym" when it turns encryption on for a new profile (see docs/config-schema/config.example.toml).
    val xtra_algorithm: String? = null,
    // Encryption of file and folder names and of the folder tree on top of xtra_encryption (opt-in, off when absent).
    // Turned on only through `unidrive profile set <p> xtra_name_encryption true --acknowledge-disclaimer <version>`,
    // which also writes xtra_name_encryption_acknowledged: the version of the disclaimer the user accepted
    // (`unidrive xtra name-disclaimer`). A profile that sets the switch without the current acknowledgement, or on an
    // engine that does not implement name encryption, refuses to start: no name leaves in clear by accident.
    val xtra_name_encryption: Boolean? = null,
    val xtra_name_encryption_acknowledged: Int? = null,
    // UD-223: skip first-sync enumeration by adopting the provider's current cursor.
    // OneDrive / Graph: `?token=latest`. Other providers: flag is a warn+no-op.
    // Persists in config.toml so a user who opts in at profile creation doesn't need
    // to pass `--fast-bootstrap` every time. CLI flag takes precedence.
    val fast_bootstrap: Boolean? = null,
    // Internxt destructive-overwrite guard. When set per profile, every
    // `replaceFile` first renames the prior cloud content to
    // `${plainName}.unidrive-prev-${utcStamp}` before creating the new
    // version. Opt-in recovery insurance; default off. Threaded into
    // InternxtConfig.keepOverwritten by InternxtProviderFactory.
    val keep_overwritten: Boolean? = null,
    // Internxt: read a download whose recorded shard hash this client cannot check (blank, another length, not hex),
    // without the integrity check. Default off: such a download is refused. Threaded into
    // InternxtConfig.allowUnverifiedShardHash by InternxtProviderFactory.
    val allow_unverified_shard_hash: Boolean? = null,
    // Internxt: never create, upload, move or rename to a name the official Internxt clients would not accept; such a
    // write is refused before any request (`name_incompatible: <rule>`). Default off. Threaded into
    // InternxtConfig.strictNames by InternxtProviderFactory.
    val internxt_strict_names: Boolean? = null,
    // S3: for a vendor that refuses `If-None-Match` (so every create is guarded by a HEAD before the PUT), leave that HEAD out and
    // trust the sync's own listing that the key was free (gkrost/unidrive-cli#573). One request fewer per object; another writer's
    // object that appeared after the listing, or a key a direct upload never listed, can be replaced. Default off. Threaded into
    // S3Config.createFromListing by S3ProviderFactory.
    val s3_create_from_listing: Boolean? = null,
    // S3: skip the HEAD after a single-part upload (rclone's `no_head`, gkrost/unidrive-cli#574). The item's modified time is then
    // the PUT answer's `Date` instead of the object's `Last-Modified`: only for a vendor where the two agree. Default off. Threaded
    // into S3Config.noHead by S3ProviderFactory.
    val s3_no_head: Boolean? = null,
    // The sync policy of this profile alone: each key overrides the same-named [general] key for this profile
    // (`unidrive backup add` writes them). Absent = the [general] value, then the default.
    val sync_direction: String? = null,
    val file_versioning: Boolean? = null,
    val max_versions: Int? = null,
    val trash_emulation: Boolean? = null,
    val trash_retention_days: Int? = null,

    // archive#578: the multipart upload policy, per profile (applies where multipart
    // exists — Internxt today; other providers keep their path). The factory
    // validates the ranges: concurrency 1..16 (1 = the single stream),
    // chunk >= 5 MB (the bridge minimum), cutoff >= 100 MB.
    val upload_concurrency: Int? = null,
    val upload_chunk_mb: Int? = null,
    val upload_cutoff_mb: Int? = null,
    // OneDrive only: the MiB of one upload-session fragment (multiple of 5, 5..50; default 10). The factory validates it.
    val upload_fragment_mb: Int? = null,
    // OneDrive only: re-dial a download stream that stays far below the profile's usual rate, resuming with Range (default off).
    val download_slow_redial: Boolean? = null,
    // issue#72: the daemon's transfer budget (sync pass + mount uploads together); absent = the provider's audited
    // cap, clamped to it at the engine's guard, never past the audit. `unidrive sync` keeps the audited cap.
    val max_concurrent_transfers: Int? = null,
    // #1323 row 2: the large-file width of the downloads' budget; absent = the provider's audited
    // maxConcurrentLargeDownloads, clamped to it at the engine's guard, never past the audit.
    val max_concurrent_large_downloads: Int? = null,
    // issue#72: mount uploads waiting before open_write back-pressures; absent = 256. A mount profile only.
    val upload_queue_depth: Int? = null,
    // issue#72: how long a hydration-cache file stays un-evictable after its last use, in ms; absent = 60000. Mount only.
    val cache_access_grace_ms: Long? = null,
    // gkrost/unidrive-cli#508: seconds a hydration download may make no byte progress before it is abandoned and retried; absent = 600.
    val download_stall_timeout: Long? = null,
    // gkrost/unidrive-cli#863: days a DELETED tombstone row is kept in state.db before the daemon's start purges it; absent = 90, 0 = keep.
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
