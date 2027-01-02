package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.putJsonObject
import org.krost.unidrive.RemoteChangeChannelStatus
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.engine.ViewStatus
import org.krost.unidrive.hydration.HydrationImpl
import org.krost.unidrive.hydration.PauseGate
import org.krost.unidrive.io.ndjsonString
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.ignore.HeldBackDir

/**
 * The health objects of `daemon.status` (docs/dev/specs/unidrive-daemon-design.md §4.3). A value the daemon
 * does not have is `null`, never 0 and never a healthy default.
 */

/** `uploads`; see [HydrationImpl.UploadHealth]. `blocked` is present only when something is blocked. */
internal fun HydrationImpl.UploadHealth.toJson(): JsonObject =
    buildJsonObject {
        put("pending", pending)
        put("in_flight", inFlight)
        put("failed", failed)
        put("oldest_pending_age_ms", oldestPendingAgeMs)
        // The last good reading is served while state.db is busy: a stamp that does not advance says frozen.
        put("as_of_ms", asOfMs)
        // Uploads in a retry backoff; next attempt null while none waits.
        put("retrying", retrying)
        put("next_try_at_ms", nextTryAtMs)
        // Cloud-only placeholders, not pending transfers; `status --pending` reads it.
        put("cloud_only", cloudOnly)
        // Held back for space, not counted in failed; present only while there are some.
        if (deferred > 0) put("deferred", deferred)
        // Since this daemon started, not across restarts; present only when some were made.
        if (conflicts > 0) put("conflicts", conflicts)
        if (blocked.count > 0) put("blocked", blocked.toJson())
        if (parentGone.count > 0) put("parent_gone", parentGone.toJson()) // gkrost/unidrive-cli#1104
        if (running.count > 0) put("running", running.toJson())
    }

/** `uploads` names the uploads under way (`uploads.running`). */
internal const val RUNNING_UPLOADS_CAPABILITY = "uploads.running"

internal const val UPLOADS_ATTEMPTS_CAPABILITY = "uploads.attempts"

/** `hydration.matches_local` is answered. */
internal const val MATCHES_LOCAL_CAPABILITY = "hydration.matches_local"

/** `hydration.refuse_name` records a client's refusal of a twin. */
internal const val REFUSE_NAME_CAPABILITY = "hydration.refuse_name"

/** `hydration.list` reads a folder from the cloud while the first scan has not brought it in. */
internal const val LIST_LIVE_CAPABILITY = "hydration.list_live"

/** A `hydration.list` file entry carries `content_id` wherever the row names its bytes. */
internal const val LIST_CONTENT_ID_CAPABILITY = "hydration.list_content_id"

/** `hydration.stat`: one row without the folder listing. */
internal const val HYDRATION_STAT_CAPABILITY = "hydration.stat"

/** `hydration.locate` is answered. */
internal const val HYDRATION_LOCATE_CAPABILITY = "hydration.locate"

/** `hydration.cancel` with a `handle_id` ends that `open_read` (no upload); a download nobody waits for stops. */
internal const val CANCEL_READ_CAPABILITY = "hydration.cancel_read"

/** `hydration.handle_status` is answered. */
internal const val HANDLE_STATUS_CAPABILITY = "hydration.handle_status"

/** Every hydration event carries `seq`; `hydration.subscribe` replays from `since_seq`. */
internal const val SUBSCRIBE_REPLAY_CAPABILITY = "hydration.subscribe_replay"

/** A `hydration.list` reply carries `complete` and `listed_at_ms`. */
internal const val LIST_COMPLETE_CAPABILITY = "hydration.list_complete"

/** A recursive `hydration.rmdir` takes `discard_local`. */
internal const val RMDIR_DISCARD_LOCAL_CAPABILITY = "hydration.rmdir_discard_local"

/** `hydration.open_read` carries the row's `etag` where the bytes served are that version (usable as `base_etag`). */
internal const val OPEN_READ_ETAG_CAPABILITY = "hydration.open_read_etag"

/** A not_empty rmdir refusal names its `reason` and one `child`. */
internal const val RMDIR_NOT_EMPTY_REASON_CAPABILITY = "hydration.rmdir_not_empty_reason"
internal const val RMDIR_CHANGED_FIELDS_CAPABILITY = "hydration.rmdir_changed_fields"

/** A file entry names `changed_by` (`local`/`remote`) and `changed_at_ms` where the row knows. */
internal const val LIST_CHANGED_BY_CAPABILITY = "hydration.list_changed_by"

/** `unlink` / `rmdir` take `sweep_total`; daemon.status carries `delete_sweep` while a released hold's sweep runs. */
internal const val SWEEP_PROGRESS_CAPABILITY = "hydration.sweep_progress"

/** `open_write` takes `mtime_ms` and stamps the cache copy with it. */
internal const val OPEN_WRITE_MTIME_CAPABILITY = "hydration.open_write_mtime"

/** `create`, `open_write_begin` and `rename` take `create_parents`; `open_write_begin` changes nothing by it. */
internal const val CREATE_PARENTS_CAPABILITY = "hydration.create_parents"

/** The `open_read` ok reply carries `size`, the length of the cache file served. */
internal const val OPEN_READ_SIZE_CAPABILITY = "hydration.open_read_size"

/** `hydration.list` takes `limit` and `cursor`; one page in path order with `next_cursor`. */
internal const val LIST_PAGING_CAPABILITY = "hydration.list_paging"

/** The `queued` event carries `handle_id`; the first `uploading` (bytes_done 0) says it took its slot. */
internal const val QUEUED_HANDLE_CAPABILITY = "hydration.queued_handle"

/** `open_read` takes `"async":true`, answers `queued` and ends with the handle's `completed`. */
internal const val OPEN_READ_ASYNC_CAPABILITY = "hydration.open_read_async"

/** An async `open_read` with `"stream":true` sends `stream_ready` with the file the download writes. */
internal const val OPEN_READ_STREAM_CAPABILITY = "hydration.open_read_stream"

/**
 * `deletes.sweep_begin` (presence-guarded), `sweep_add` and `sweep_cancel` hold the authorisation of one hold
 * release; `unlink` / `rmdir` take a `sweep_id` that must match an approved item exactly, flags included. Under
 * `require_presence = "destructive"` a `sweep_total` delete without one is refused `sweep_required`, so older
 * clients' releases stop working there (deliberate, fail closed).
 */
internal const val DELETES_SWEEP_GUARD_CAPABILITY = "deletes.sweep_guard"

/** `ignore.explain` takes a batch of `paths`. */
internal const val IGNORE_EXPLAIN_BATCH_CAPABILITY = "ignore.explain_batch"

/** `share.create`, only while the provider declares `Capability.Share`. */
internal const val SHARE_CREATE_CAPABILITY = "share.create"

/**
 * The uploads holding a transfer permit now. `count` is all of them, `items` the first
 * [HydrationImpl.RUNNING_ITEMS_CAP] by start, `more` the rest; `started_at_ms` is the current attempt's.
 * Paths are user data: never logged.
 */
internal fun HydrationImpl.RunningUploads.toJson(): JsonObject =
    buildJsonObject {
        put("count", count)
        put("more", more)
        putJsonArray("items") {
            for (item in items) {
                add(
                    buildJsonObject {
                        put("path", item.path)
                        put("started_at_ms", item.startedAtMs)
                        put("bytes_done", item.bytesDone)
                        put("bytes_total", item.bytesTotal)
                    },
                )
            }
        }
    }

/**
 * `items` is capped at [HydrationImpl.BLOCKED_ITEMS_CAP]. `similar_name` carries `sibling` (null when unknown),
 * `blocked_by_parent` carries `parent`.
 */
internal fun HydrationImpl.BlockedUploads.toJson(): JsonObject =
    buildJsonObject {
        put("count", count)
        put("more", more)
        putJsonArray("items") {
            for (item in items) {
                add(
                    buildJsonObject {
                        put("path", item.path)
                        put("reason", item.reason)
                        if (item.parent != null) put("parent", item.parent) else put("sibling", item.sibling)
                    },
                )
            }
        }
    }

/** `bytes` null until measured, `budget_bytes` null without a budget; `stats` once hydration_stats has rows. */
internal fun HydrationImpl.CacheHealth.toJson(): JsonObject =
    buildJsonObject {
        put("bytes", bytes)
        put("budget_bytes", budgetBytes)
        stats?.takeIf { it.paths > 0 }?.let { s ->
            putJsonObject("stats") {
                put("paths", s.paths)
                put("placements", s.placements)
                put("first_at_ms", s.firstAtMs)
                put("last_access_at_ms", s.lastAccessAtMs)
            }
        }
    }

/** `cache` can carry `stats`. */
internal const val CACHE_STATS_CAPABILITY = "hydration.cache_stats"

/** A small `view.invalidated` carries `rows` and `gone`. */
internal const val INVALIDATED_ROWS_CAPABILITY = "hydration.invalidated_rows"

internal const val COMPLETED_LANDED_ETAG_CAPABILITY = "hydration.completed_landed_etag"

/** The reply carries [notificationsStatusJson]. */
internal const val NOTIFICATIONS_STATUS_CAPABILITY = "notifications.status"

/**
 * Every wire `error` is a stable token of `IpcErrorTokens`; a provider failure is `provider_error` with its
 * redacted text in `message`.
 */
internal const val ERROR_TOKENS_CAPABILITY = "error.tokens:v1"

/** A provider reporting no channel is `unsupported`. Never the endpoint: it is a credential. */
internal fun notificationsStatusJson(status: RemoteChangeChannelStatus?): JsonObject =
    buildJsonObject {
        put("state", status?.state?.wireName ?: "unsupported")
        put("last_hint_at_ms", status?.lastHintAtMs)
        put("hints", status?.hints ?: 0L)
        put("expires_at_ms", status?.expiresAtMs)
        put("rotations", status?.rotations ?: 0L)
    }

/** `last_contact_ms` null until the provider answered once. `strict_names` and `skipped` only where they apply. */
internal fun providerHealthJson(
    lastContactMs: Long?,
    strictNames: JsonObject? = null,
    skipped: JsonObject? = null,
): JsonObject =
    buildJsonObject {
        put("last_contact_ms", lastContactMs)
        if (strictNames != null) put("strict_names", strictNames)
        if (skipped != null) put("skipped", skipped)
    }

/** Listing entries the provider leaves out (OneDrive's Personal Vault stub, packages); the caller omits it at all zeros. */
internal fun skippedEntriesJson(
    vault: Long,
    packageEntries: Long,
    remoteItem: Long = 0,
): JsonObject =
    buildJsonObject {
        put("vault", vault)
        put("package", packageEntries)
        put("remote_item", remoteItem)
    }

/**
 * `blocked` counts refused writes and quarantined cloud items (`uploads.blocked` reason `name_incompatible`).
 * Zero is a reading: the mode is on.
 */
internal fun strictNamesStatusJson(
    on: Boolean,
    blocked: Int,
): JsonObject =
    buildJsonObject {
        put("on", on)
        put("blocked", blocked)
    }

/**
 * Cloud objects whose stored size differs from the reported one (reads refused `remote_incomplete`). In memory:
 * forgotten when found whole or changed, 0 after a restart.
 */
internal fun remoteIncompleteJson(count: Int): JsonObject =
    buildJsonObject {
        put("count", count)
    }

/**
 * `since_ms` is the pause's first request; `auto` = a client rule, not a person; `until_ms` only when timed.
 * Also the reply of `daemon.pause` and the body of the `paused` event.
 */
internal fun PauseGate.State.toJson(): JsonObject =
    buildJsonObject {
        put("reason", reason)
        put("since_ms", sinceMs)
        put("auto", auto)
        untilMs?.let { put("until_ms", it) }
    }

/** null once a sign-in through the daemon came after the rejection. */
internal fun rejectionAfterSignIn(
    authRejectedAtMs: Long?,
    signedInAtMs: Long?,
): Long? = authRejectedAtMs?.takeIf { signedInAtMs == null || it > signedInAtMs }

/** The later of the last completed enumeration and successful transfer; failures move neither. */
internal fun lastProviderContactMs(
    enumerationLastSuccessAtMs: Long?,
    lastTransferReachedAtMs: Long?,
): Long? =
    when {
        enumerationLastSuccessAtMs == null -> lastTransferReachedAtMs
        lastTransferReachedAtMs == null -> enumerationLastSuccessAtMs
        else -> maxOf(enumerationLastSuccessAtMs, lastTransferReachedAtMs)
    }

/**
 * `state`: ok, expiring, expired, missing or unknown. `expires_in_ms` null when no expiry is known;
 * `checked_at_ms` null until checked or rejected.
 */
internal fun CredentialHealthMonitor.Reading.toJson(nowMs: Long): JsonObject =
    buildJsonObject {
        put("state", state.wire)
        put("expires_in_ms", expiresInMs(nowMs))
        put("checked_at_ms", checkedAtMs)
    }

/** `folder_name` is suffixed ` (2)`, ... when a live top-level item holds [configuredName]. */
internal fun trashStatusJson(
    rootPath: String,
    configuredName: String,
): JsonObject =
    buildJsonObject {
        put("root_path", rootPath)
        put("folder_name", rootPath.substringAfterLast('/'))
        put("configured_name", configuredName)
    }

/** As `trash`; the suffix also avoids the trash's name. [devices] counts the backup devices listed. */
internal fun backupsStatusJson(
    rootPath: String,
    configuredName: String,
    devices: Int,
): JsonObject =
    buildJsonObject {
        put("root_path", rootPath)
        put("folder_name", rootPath.substringAfterLast('/'))
        put("configured_name", configuredName)
        put("devices", devices)
    }

/**
 * One object per view. `entries` / `skipped` (references without a row) are as of the last listing. `state`:
 * ok, stale (refresh failed, old list served) or unavailable (no list). `truncated`: cut at a cap.
 * `previous_root_path`, kept for the daemon's lifetime, lets a client that was away pair a moved view root by
 * identity. Never asks the provider.
 */
internal fun viewsStatusJson(views: List<ViewStatus>): JsonArray =
    buildJsonArray {
        for (v in views) {
            add(
                buildJsonObject {
                    put("kind", ViewNamespaces.wireName(v.kind))
                    put("root_path", v.rootPath)
                    put("folder_name", v.folderName)
                    put("configured_name", v.configuredName)
                    put("entries", v.entries)
                    put("skipped", v.skipped)
                    put("as_of_ms", v.asOfMs)
                    put("state", v.state.wire)
                    put("truncated", v.truncated)
                    v.previousRootPath?.let { put("previous_root_path", it) }
                },
            )
        }
    }

/**
 * Folders whose uploads are held back over an unreadable rule file (fail closed). Rules are read lazily, so
 * `count` covers only folders touched so far. `items` is capped at [HELD_BACK_ITEMS_CAP].
 */
internal fun ignoreHealthJson(heldBack: List<HeldBackDir>): JsonObject =
    buildJsonObject {
        put(
            "held_back",
            buildJsonObject {
                put("count", heldBack.size)
                put("more", (heldBack.size - HELD_BACK_ITEMS_CAP).coerceAtLeast(0))
                putJsonArray("items") {
                    for (h in heldBack.take(HELD_BACK_ITEMS_CAP)) {
                        add(
                            buildJsonObject {
                                put("dir", h.dir)
                                put("file", h.file)
                                put("reason", h.reason)
                            },
                        )
                    }
                }
            },
        )
    }

internal const val HELD_BACK_ITEMS_CAP = 20

/** Requests per verb that reached a handler (not those the authentication gate took, nor unknown verbs). No paths. */
internal fun ipcStatusJson(requestCounts: Map<String, Long>): JsonObject =
    buildJsonObject {
        put("requests", buildJsonObject { requestCounts.forEach { (verb, n) -> put(verb, n) } })
    }

/**
 * What this daemon serves. Each capability is documented at its constant; of those without one here:
 * `views` / `view_page` only with a view shown; `history.*` only with an open history; `trash.restore`,
 * `trash.list`, `trash.empty` (presence-guarded) and `trash.purge` follow the provider's trash;
 * `quota.refresh:v1` needs an account quota and the quota facility.
 */
@Suppress("LongParameterList") // one flag per optional capability group
internal fun daemonCapabilities(
    profileMode: ProfileMode,
    hydration: Boolean,
    uploadIgnore: Boolean,
    viewNamespaces: ViewNamespaces,
    shareCapable: Boolean,
    // A mirror, or a mount whose history.db did not open, advertises none of the history capabilities.
    historyOpen: Boolean = false,
    // vault.enc present.
    vaultUnlockable: Boolean = false,
    // A mount daemon that can persist the scope.
    scopeSettable: Boolean = false,
    // Internxt: signs an expired session in again with the vaulted password.
    internxtPassword: Boolean = false,
    // The provider's trash verbs.
    trashVerbs: List<String> = emptyList(),
    // quota.refresh, where offered.
    quotaVerbs: List<String> = emptyList(),
): List<String> =
    profileMode.capabilities + NOTIFICATIONS_STATUS_CAPABILITY + ERROR_TOKENS_CAPABILITY +
        (if (hydration) listOf(RUNNING_UPLOADS_CAPABILITY, MATCHES_LOCAL_CAPABILITY, REFUSE_NAME_CAPABILITY, LIST_LIVE_CAPABILITY, LIST_CONTENT_ID_CAPABILITY, HYDRATION_STAT_CAPABILITY, CANCEL_READ_CAPABILITY, HANDLE_STATUS_CAPABILITY, HYDRATION_LOCATE_CAPABILITY, SUBSCRIBE_REPLAY_CAPABILITY, LIST_COMPLETE_CAPABILITY, RMDIR_DISCARD_LOCAL_CAPABILITY, OPEN_READ_ETAG_CAPABILITY, RMDIR_NOT_EMPTY_REASON_CAPABILITY, RMDIR_CHANGED_FIELDS_CAPABILITY, LIST_CHANGED_BY_CAPABILITY, SWEEP_PROGRESS_CAPABILITY, OPEN_WRITE_MTIME_CAPABILITY, CREATE_PARENTS_CAPABILITY, OPEN_READ_SIZE_CAPABILITY, LIST_PAGING_CAPABILITY, PARENT_GONE_CAPABILITY, org.krost.unidrive.hydration.HydrationIpcHandler.PARENT_GONE_RESOLVE, UPLOADS_ATTEMPTS_CAPABILITY, QUEUED_HANDLE_CAPABILITY, OPEN_READ_ASYNC_CAPABILITY, OPEN_READ_STREAM_CAPABILITY, CACHE_STATS_CAPABILITY, INVALIDATED_ROWS_CAPABILITY, COMPLETED_LANDED_ETAG_CAPABILITY, DELETES_SWEEP_GUARD_CAPABILITY) else emptyList()) +
        (if (historyOpen) listOf(HISTORY_ORDER_CAPABILITY, HISTORY_RETRY_CAPABILITY, HISTORY_REPORT_CAPABILITY, HISTORY_REPORT_COUNT_CAPABILITY, HISTORY_SUPERSEDED_CAPABILITY) else emptyList()) +
        (if (uploadIgnore) listOf(IGNORE_EXPLAIN_BATCH_CAPABILITY) else emptyList()) +
        (if (viewNamespaces.isEmpty()) emptyList() else listOf("views", "view_page")) +
        (if (shareCapable) listOf(SHARE_CREATE_CAPABILITY) else emptyList()) +
        trashVerbs + quotaVerbs +
        listOf(ScopeRpcHandler.GET) + (if (scopeSettable) listOf(ScopeRpcHandler.SET) else emptyList()) +
        (if (vaultUnlockable) listOf(VAULT_UNLOCK_CAPABILITY, VAULT_XTRA_CAPABILITY, VAULT_LOCKED_CAPABILITY) else emptyList()) +
        (if (vaultUnlockable && internxtPassword) listOf(VAULT_INTERNXT_PASSWORD_CAPABILITY) else emptyList())

/** `history.list` takes `order`. */
internal const val HISTORY_ORDER_CAPABILITY = "history.order.v1"

/** `history.retry` is answered. */
internal const val HISTORY_RETRY_CAPABILITY = "history.retry.v1"

/** `history.report` is answered. */
internal const val HISTORY_REPORT_CAPABILITY = "history.report.v1"

/** `history.report` takes `count` and `first_paths`, echoed by `history.list`. */
internal const val HISTORY_REPORT_COUNT_CAPABILITY = "history.report.count:v1"

/** `history.list` applies `filters.superseded`. */
internal const val HISTORY_SUPERSEDED_CAPABILITY = "history.superseded.v1"

/** `vault.unlock` / `vault.lock`; exactly where `vault.enc` exists. */
internal const val VAULT_UNLOCK_CAPABILITY = "vault-unlock:v1"

/**
 * `vault.unlock` releases a vaulted X-tra passphrase (`.xtra` entry, `vault xtra-set`) to the daemon; without
 * one the chain falls through to the unlock helper or console.
 */
internal const val VAULT_XTRA_CAPABILITY = "vault-xtra:v1"

/** A locked start answers `vault_locked`, not `unknown_verb`, to documented verbs outside its phase. */
internal const val VAULT_LOCKED_CAPABILITY = "vault-locked:v1"

