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

/** Health objects of `daemon.status` (docs/dev/specs/unidrive-daemon-design.md §4.3); unknown values are `null`. */

internal fun HydrationImpl.UploadHealth.toJson(): JsonObject =
    buildJsonObject {
        put("pending", pending)
        put("in_flight", inFlight)
        put("failed", failed)
        put("oldest_pending_age_ms", oldestPendingAgeMs)
        // A stamp that stops advancing while state.db is busy means the reading is frozen.
        put("as_of_ms", asOfMs)
        put("retrying", retrying)
        put("next_try_at_ms", nextTryAtMs)
        put("cloud_only", cloudOnly)
        if (deferred > 0) put("deferred", deferred)
        if (conflicts > 0) put("conflicts", conflicts)
        if (blocked.count > 0) put("blocked", blocked.toJson())
        if (parentGone.count > 0) put("parent_gone", parentGone.toJson())
        if (running.count > 0) put("running", running.toJson())
    }

internal const val RUNNING_UPLOADS_CAPABILITY = "uploads.running"

internal const val UPLOADS_ATTEMPTS_CAPABILITY = "uploads.attempts"

internal const val MATCHES_LOCAL_CAPABILITY = "hydration.matches_local"

internal const val REFUSE_NAME_CAPABILITY = "hydration.refuse_name"

internal const val LIST_LIVE_CAPABILITY = "hydration.list_live"

internal const val LIST_CONTENT_ID_CAPABILITY = "hydration.list_content_id"

internal const val HYDRATION_STAT_CAPABILITY = "hydration.stat"

internal const val HYDRATION_LOCATE_CAPABILITY = "hydration.locate"

internal const val CANCEL_READ_CAPABILITY = "hydration.cancel_read"

internal const val HANDLE_STATUS_CAPABILITY = "hydration.handle_status"

internal const val SUBSCRIBE_REPLAY_CAPABILITY = "hydration.subscribe_replay"

internal const val LIST_COMPLETE_CAPABILITY = "hydration.list_complete"

internal const val RMDIR_DISCARD_LOCAL_CAPABILITY = "hydration.rmdir_discard_local"

internal const val OPEN_READ_ETAG_CAPABILITY = "hydration.open_read_etag"

internal const val RMDIR_NOT_EMPTY_REASON_CAPABILITY = "hydration.rmdir_not_empty_reason"
internal const val RMDIR_CHANGED_FIELDS_CAPABILITY = "hydration.rmdir_changed_fields"

internal const val LIST_CHANGED_BY_CAPABILITY = "hydration.list_changed_by"

internal const val SWEEP_PROGRESS_CAPABILITY = "hydration.sweep_progress"

internal const val OPEN_WRITE_MTIME_CAPABILITY = "hydration.open_write_mtime"

internal const val CREATE_PARENTS_CAPABILITY = "hydration.create_parents"

internal const val OPEN_READ_SIZE_CAPABILITY = "hydration.open_read_size"

internal const val LIST_PAGING_CAPABILITY = "hydration.list_paging"

internal const val QUEUED_HANDLE_CAPABILITY = "hydration.queued_handle"

internal const val OPEN_READ_ASYNC_CAPABILITY = "hydration.open_read_async"

internal const val OPEN_READ_STREAM_CAPABILITY = "hydration.open_read_stream"

// Under require_presence="destructive", sweep_total deletes without a sweep_id fail closed (sweep_required).
internal const val DELETES_SWEEP_GUARD_CAPABILITY = "deletes.sweep_guard"

internal const val IGNORE_EXPLAIN_BATCH_CAPABILITY = "ignore.explain_batch"

internal const val SHARE_CREATE_CAPABILITY = "share.create"

// Paths are user data: never log this payload.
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

internal const val CACHE_STATS_CAPABILITY = "hydration.cache_stats"

internal const val INVALIDATED_ROWS_CAPABILITY = "hydration.invalidated_rows"

internal const val COMPLETED_LANDED_ETAG_CAPABILITY = "hydration.completed_landed_etag"

internal const val NOTIFICATIONS_STATUS_CAPABILITY = "notifications.status"

internal const val ERROR_TOKENS_CAPABILITY = "error.tokens:v1"

// Never include the push endpoint: it is a credential.
internal fun notificationsStatusJson(status: RemoteChangeChannelStatus?): JsonObject =
    buildJsonObject {
        put("state", status?.state?.wireName ?: "unsupported")
        put("last_hint_at_ms", status?.lastHintAtMs)
        put("hints", status?.hints ?: 0L)
        put("expires_at_ms", status?.expiresAtMs)
        put("rotations", status?.rotations ?: 0L)
    }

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

internal fun strictNamesStatusJson(
    on: Boolean,
    blocked: Int,
): JsonObject =
    buildJsonObject {
        put("on", on)
        put("blocked", blocked)
    }

internal fun remoteIncompleteJson(count: Int): JsonObject =
    buildJsonObject {
        put("count", count)
    }

internal fun PauseGate.State.toJson(): JsonObject =
    buildJsonObject {
        put("reason", reason)
        put("since_ms", sinceMs)
        put("auto", auto)
        untilMs?.let { put("until_ms", it) }
    }

internal fun rejectionAfterSignIn(
    authRejectedAtMs: Long?,
    signedInAtMs: Long?,
): Long? = authRejectedAtMs?.takeIf { signedInAtMs == null || it > signedInAtMs }

internal fun lastProviderContactMs(
    enumerationLastSuccessAtMs: Long?,
    lastTransferReachedAtMs: Long?,
): Long? =
    when {
        enumerationLastSuccessAtMs == null -> lastTransferReachedAtMs
        lastTransferReachedAtMs == null -> enumerationLastSuccessAtMs
        else -> maxOf(enumerationLastSuccessAtMs, lastTransferReachedAtMs)
    }

internal fun CredentialHealthMonitor.Reading.toJson(nowMs: Long): JsonObject =
    buildJsonObject {
        put("state", state.wire)
        put("expires_in_ms", expiresInMs(nowMs))
        put("checked_at_ms", checkedAtMs)
    }

internal fun trashStatusJson(
    rootPath: String,
    configuredName: String,
): JsonObject =
    buildJsonObject {
        put("root_path", rootPath)
        put("folder_name", rootPath.substringAfterLast('/'))
        put("configured_name", configuredName)
    }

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

// Rules are read lazily, so count covers only folders touched so far.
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

internal fun ipcStatusJson(requestCounts: Map<String, Long>): JsonObject =
    buildJsonObject {
        put("requests", buildJsonObject { requestCounts.forEach { (verb, n) -> put(verb, n) } })
    }

@Suppress("LongParameterList")
internal fun daemonCapabilities(
    profileMode: ProfileMode,
    hydration: Boolean,
    uploadIgnore: Boolean,
    viewNamespaces: ViewNamespaces,
    shareCapable: Boolean,
    historyOpen: Boolean = false,
    vaultUnlockable: Boolean = false,
    scopeSettable: Boolean = false,
    internxtPassword: Boolean = false,
    trashVerbs: List<String> = emptyList(),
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

internal const val HISTORY_ORDER_CAPABILITY = "history.order.v1"

internal const val HISTORY_RETRY_CAPABILITY = "history.retry.v1"

internal const val HISTORY_REPORT_CAPABILITY = "history.report.v1"

internal const val HISTORY_REPORT_COUNT_CAPABILITY = "history.report.count:v1"

internal const val HISTORY_SUPERSEDED_CAPABILITY = "history.superseded.v1"

internal const val VAULT_UNLOCK_CAPABILITY = "vault-unlock:v1"

internal const val VAULT_XTRA_CAPABILITY = "vault-xtra:v1"

internal const val VAULT_LOCKED_CAPABILITY = "vault-locked:v1"

