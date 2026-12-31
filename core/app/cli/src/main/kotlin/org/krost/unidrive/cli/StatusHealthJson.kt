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
 * The health objects of the `daemon.status` reply (archive#658; docs/dev/specs/unidrive-daemon-design.md §4.3).
 * A value the daemon does not have is `null` here, never 0 and never a "healthy" default.
 */

/**
 * `uploads`: see [HydrationImpl.UploadHealth] for what each count includes and leaves out. `as_of_ms` (archive#747) is the epoch-milliseconds stamp of the reading: the last good one is served while state.db is busy, so a front-end tells fresh from frozen by the stamp not advancing. `blocked` is present only
 * while there is something blocked by name: absent means none, so a reply with nothing blocked is unchanged.
 */
internal fun HydrationImpl.UploadHealth.toJson(): JsonObject =
    buildJsonObject {
        put("pending", pending)
        put("in_flight", inFlight)
        put("failed", failed)
        put("oldest_pending_age_ms", oldestPendingAgeMs)
        // archive#747: when the counts were taken. The last good reading is served when state.db is busy, so a
        // front-end tells fresh from frozen by the stamp not advancing. Absent when never read.
        put("as_of_ms", asOfMs)
        // archive#1095: uploads in a retry backoff, and when the earliest next attempt starts (null while none waits).
        put("retrying", retrying)
        put("next_try_at_ms", nextTryAtMs)
        // gkrost/unidrive-cli#706: file rows not downloaded (cloud-only placeholders). Not pending transfers: `status --pending` reads it from here.
        put("cloud_only", cloudOnly)
        // Pending uploads held back for space (local_space, remote_space), not counted in failed. Present only while there are
        // some, like `blocked`: a reply with nothing deferred is unchanged.
        if (deferred > 0) put("deferred", deferred)
        // Conflict copies made since this daemon started (a mount edit that lost to a newer cloud version): a since-start count,
        // deliberately not kept across a restart (the copies themselves are files). Present only when some were made.
        if (conflicts > 0) put("conflicts", conflicts)
        if (blocked.count > 0) put("blocked", blocked.toJson())
        if (parentGone.count > 0) put("parent_gone", parentGone.toJson()) // gkrost/unidrive-cli#1104
        if (running.count > 0) put("running", running.toJson())
    }

/** The `daemon.status` capability that says `uploads` names the uploads under way (`uploads.running`, archive#1200). */
internal const val RUNNING_UPLOADS_CAPABILITY = "uploads.running"

/** The `daemon.status` capability that says the daemon answers `hydration.matches_local` (archive#1219). */
internal const val MATCHES_LOCAL_CAPABILITY = "hydration.matches_local"

/** The `daemon.status` capability that says the daemon answers `hydration.refuse_name` (gkrost/unidrive-cli#24). */
internal const val REFUSE_NAME_CAPABILITY = "hydration.refuse_name"

/** The `daemon.status` capability that says `hydration.list` reads a folder from the cloud while the first scan has not brought it in (gkrost/unidrive-cli#27). */
internal const val LIST_LIVE_CAPABILITY = "hydration.list_live"

/**
 * The `daemon.status` capability that says a `hydration.list` file entry carries `content_id` wherever the row names its bytes
 * (gkrost/unidrive-cli#171), so a client tells "no id for this row" from "an engine that sends none".
 */
internal const val LIST_CONTENT_ID_CAPABILITY = "hydration.list_content_id"

/** The `daemon.status` capability that says the daemon answers `hydration.stat` (gkrost/unidrive-cli#415). */
internal const val HYDRATION_STAT_CAPABILITY = "hydration.stat"

/** The `daemon.status` capability that says the daemon answers `hydration.locate` (gkrost/unidrive-cli#632). */
internal const val HYDRATION_LOCATE_CAPABILITY = "hydration.locate"

/**
 * The `daemon.status` capability that says `hydration.cancel` with a `handle_id` ends the `open_read` of that handle and no upload,
 * and that a cancel or a closing connection stops a download nobody waits for (gkrost/unidrive-cli#23).
 */
internal const val CANCEL_READ_CAPABILITY = "hydration.cancel_read"

/** The `daemon.status` capability that says the daemon answers `hydration.handle_status` (gkrost/unidrive-cli#437). */
internal const val HANDLE_STATUS_CAPABILITY = "hydration.handle_status"

/**
 * The `daemon.status` capability that says every hydration event carries `seq` and `hydration.subscribe` replays from a `since_seq`
 * (gkrost/unidrive-cli#437).
 */
internal const val SUBSCRIBE_REPLAY_CAPABILITY = "hydration.subscribe_replay"

/** The `daemon.status` capability that says a `hydration.list` reply carries `complete` and `listed_at_ms` (gkrost/unidrive-cli#445). */
internal const val LIST_COMPLETE_CAPABILITY = "hydration.list_complete"

/** The `daemon.status` capability that says `hydration.rmdir` with `recursive` takes `discard_local` (gkrost/unidrive-cli#445). */
internal const val RMDIR_DISCARD_LOCAL_CAPABILITY = "hydration.rmdir_discard_local"

/**
 * The `daemon.status` capability that says a `hydration.open_read` ok reply carries `etag` wherever the bytes served are the version
 * the row records: the row's etag as `hydration.list` hands it out, which a client may send back as `base_etag` (gkrost/unidrive-cli#707).
 */
internal const val OPEN_READ_ETAG_CAPABILITY = "hydration.open_read_etag"

/** gkrost/unidrive-cli#717: a rmdir refused with not_empty names its `reason` and one `child` in the reply. */
internal const val RMDIR_NOT_EMPTY_REASON_CAPABILITY = "hydration.rmdir_not_empty_reason"

/**
 * The `daemon.status` capability that says a `hydration.list` (and `hydration.stat`) file entry names who last changed the
 * row — `changed_by`, `local` or `remote` — and when the engine saw that change (`changed_at_ms`), wherever the row knows
 * (gkrost/unidrive-cli#849). A row that does not know carries neither field, on an engine with the capability too.
 */
internal const val LIST_CHANGED_BY_CAPABILITY = "hydration.list_changed_by"

/**
 * gkrost/unidrive-cli#851: `hydration.unlink` and `hydration.rmdir` take `sweep_total`, and while a released hold's
 * sweep is under way daemon.status carries the `delete_sweep` object (the sweep's id, total, remaining and start time;
 * counts only, no paths). A client's removal card shows "remaining of total" with an ETA and keeps two sweeps apart.
 */
internal const val SWEEP_PROGRESS_CAPABILITY = "hydration.sweep_progress"

/** gkrost/unidrive-cli#949: `hydration.open_write` takes `mtime_ms`, the client's set time, and stamps the cache copy with it. */
internal const val OPEN_WRITE_MTIME_CAPABILITY = "hydration.open_write_mtime"

/** gkrost/unidrive-cli#445: `hydration.create`, `hydration.open_write_begin` and `hydration.rename` take `create_parents`; `open_write_begin` accepts it and changes nothing. */
internal const val CREATE_PARENTS_CAPABILITY = "hydration.create_parents"

/** gkrost/unidrive-cli#445: the `open_read` ok reply carries `size`, the length of the cache file served. */
internal const val OPEN_READ_SIZE_CAPABILITY = "hydration.open_read_size"

/** gkrost/unidrive-cli#445: `hydration.list` takes `limit` and `cursor` and answers one page in path order with `next_cursor`. */
internal const val LIST_PAGING_CAPABILITY = "hydration.list_paging"

/** gkrost/unidrive-cli#445: the `queued` event carries `handle_id` where the waiting upload has one; the upload's first `uploading` (bytes_done 0) says it took its slot. */
internal const val QUEUED_HANDLE_CAPABILITY = "hydration.queued_handle"

/** gkrost/unidrive-cli#445 item 7: `hydration.open_read` takes `"async":true`, answers `queued` at once and ends with the handle's `completed`. */
internal const val OPEN_READ_ASYNC_CAPABILITY = "hydration.open_read_async"

/** gkrost/unidrive-cli#1407: an async `open_read` with `"stream":true` sends `stream_ready` with the file the download writes, and `completed` ends it as before. */
internal const val OPEN_READ_STREAM_CAPABILITY = "hydration.open_read_stream"

/**
 * gkrost/unidrive-cli#798: `deletes.sweep_begin` (presence-guarded), `deletes.sweep_add` and `deletes.sweep_cancel` hold
 * the authorisation of one release of the client's delete hold, and `hydration.unlink` / `hydration.rmdir` take a
 * `sweep_id` that must match an approved item exactly, flags included. Under `require_presence = "destructive"` a delete
 * marked `sweep_total` without a `sweep_id` is refused `sweep_required`; a client detects the guard through this
 * capability (an older client's release stops working under `destructive` — deliberate, fail closed).
 */
internal const val DELETES_SWEEP_GUARD_CAPABILITY = "deletes.sweep_guard"

/** The `daemon.status` capability that says `ignore.explain` answers a batch of `paths` (gkrost/unidrive-cli#445). */
internal const val IGNORE_EXPLAIN_BATCH_CAPABILITY = "ignore.explain_batch"

/**
 * The `daemon.status` capability that says the daemon answers `share.create` (#615), present only while the provider
 * declares `Capability.Share`: a client shows its share entry for a mount only then.
 */
internal const val SHARE_CREATE_CAPABILITY = "share.create"

/**
 * `uploads.running` (archive#1200): the uploads holding a transfer permit right now, present only while there is one. `count` is all
 * of them, `items` the first [HydrationImpl.RUNNING_ITEMS_CAP] by start time, `more` the rest. Each item: `path`,
 * `started_at_ms` (epoch ms the attempt began), `bytes_done` (as the provider last reported) and `bytes_total` (null while the
 * provider has not said). A retry starts a new attempt, so `started_at_ms` is the current attempt's. Paths are user data:
 * they appear here and nowhere in the log.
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
 * `uploads.blocked`: the entries the drive refuses by their name. `items` is capped (see [HydrationImpl.BLOCKED_ITEMS_CAP]);
 * `more` counts the rest. A `similar_name` item carries `sibling` (the name it conflicts with, null when unknown); a
 * `blocked_by_parent` item carries `parent` (the blocked folder it waits for).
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

/** `cache`: `bytes` is null until the cache directory has been measured, `budget_bytes` null without a budget. `stats` (gkrost/unidrive-cli#606) rides once the hydration_stats table has rows. */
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

/** The `daemon.status` capability that says the `cache` member can carry the hydration_stats `stats` object (gkrost/unidrive-cli#606). */
internal const val CACHE_STATS_CAPABILITY = "hydration.cache_stats"

/** The `daemon.status` capability that says a small `view.invalidated` carries `rows` and `gone` (#1723). */
internal const val INVALIDATED_ROWS_CAPABILITY = "hydration.invalidated_rows"

/** The `daemon.status` capability that says the reply carries [notificationsStatusJson]. */
internal const val NOTIFICATIONS_STATUS_CAPABILITY = "notifications.status"

/**
 * The `daemon.status` capability of contract level 31 (gkrost/unidrive-cli#266): every wire `error` is a stable token of
 * `IpcErrorTokens`, and a provider failure answers `provider_error` with its redacted text in the reply's `message`
 * member instead of in `error`.
 */
internal const val ERROR_TOKENS_CAPABILITY = "error.tokens:v1"

/**
 * `notifications` in `daemon.status` (archive#111): the provider's remote-change push channel. A provider that reports none
 * ([org.krost.unidrive.CloudProvider.remoteChangeChannelStatus] null) is `unsupported`. Never the endpoint: a credential.
 */
internal fun notificationsStatusJson(status: RemoteChangeChannelStatus?): JsonObject =
    buildJsonObject {
        put("state", status?.state?.wireName ?: "unsupported")
        put("last_hint_at_ms", status?.lastHintAtMs)
        put("hints", status?.hints ?: 0L)
        put("expires_at_ms", status?.expiresAtMs)
        put("rotations", status?.rotations ?: 0L)
    }

/** `provider_health`: `last_contact_ms` is null until the provider has answered once since the daemon started. `strict_names` is present only for a provider that runs a strict-name mode (Internxt's `internxt_strict_names`). `skipped` is present only for a provider that reports skipped listing entries and has skipped some (gkrost/unidrive-cli#405). */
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

/**
 * `provider_health.skipped` (gkrost/unidrive-cli#405): the listing entries the provider deliberately leaves out —
 * OneDrive's Personal Vault stub and its package entries — so an operator sees that the drive carries something
 * this engine does not sync, without reading the log. Present only while the counts are not both zero: the
 * provider reports them only once it has listed, and a restart starts at 0.
 */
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
 * `provider_health.strict_names` (issue 29): the provider's strict-name mode (`on`) and how many names it currently
 * blocks (`blocked`) — the writes it refused and the cloud items the gather quarantined, the rows behind
 * `uploads.blocked` whose reason is `name_incompatible`. Zero is a reading, not a default: the mode is on and
 * nothing is blocked now.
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
 * `remote_incomplete` in `daemon.status`: present only while the daemon remembers a cloud object whose stored copy is
 * of a different size than the drive reports (reads of it are refused with `remote_incomplete`). `count` is how many it
 * remembers in this run, without names; an object is forgotten when a read finds it whole or its cloud version
 * (size, hash, modification time) changes, so after a restart the count starts at 0 until a read meets one again.
 */
internal fun remoteIncompleteJson(count: Int): JsonObject =
    buildJsonObject {
        put("count", count)
    }

/**
 * `paused` (archive#778): present only while the daemon is paused. `since_ms` is epoch ms of the first request of the
 * pause; `auto` says whether a rule of the client (true) or a person (false) paused; `until_ms` (epoch ms at which
 * the daemon resumes by itself) is present only for a timed pause. The same object is the reply of
 * `daemon.pause` and the body of the `paused` event.
 */
internal fun PauseGate.State.toJson(): JsonObject =
    buildJsonObject {
        put("reason", reason)
        put("since_ms", sinceMs)
        put("auto", auto)
        untilMs?.let { put("until_ms", it) }
    }

/**
 * archive#813: the credential rejection `credential_health` still has to report: [authRejectedAtMs] unless a sign-in through
 * the daemon loaded new credentials after it ([signedInAtMs]); a rejection of the replaced credentials is history.
 */
internal fun rejectionAfterSignIn(
    authRejectedAtMs: Long?,
    signedInAtMs: Long?,
): Long? = authRejectedAtMs?.takeIf { signedInAtMs == null || it > signedInAtMs }

/**
 * When the provider last answered (epoch ms): the later of the last completed enumeration and the last
 * transfer that succeeded through the daemon. Failures move neither, so an outage keeps the last success.
 */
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
 * `credential_health` (archive#586): `state` is one of `ok`, `expiring`, `expired`, `missing`, `unknown`. `expires_in_ms` is the
 * time left at this reply (0 for `expired`), null when no expiry is known; `checked_at_ms` is when the daemon last
 * checked, or saw the provider reject the credentials, null while it has not checked yet.
 */
internal fun CredentialHealthMonitor.Reading.toJson(nowMs: Long): JsonObject =
    buildJsonObject {
        put("state", state.wire)
        put("expires_in_ms", expiresInMs(nowMs))
        put("checked_at_ms", checkedAtMs)
    }

/**
 * `trash` in `daemon.status`: present only while something is in the provider's trash. [rootPath] is where the read-only
 * folder that shows it is now (`/Papierkorb`), `folder_name` its name on disk (the configured name, suffixed with ` (2)`, ...
 * when a live top-level item already has it) and `configured_name` the name the profile asks for (`trash_folder_name`, or the
 * default), so a client sees at once whether the two differ.
 */
internal fun trashStatusJson(
    rootPath: String,
    configuredName: String,
): JsonObject =
    buildJsonObject {
        put("root_path", rootPath)
        put("folder_name", rootPath.substringAfterLast('/'))
        put("configured_name", configuredName)
    }

/**
 * `backups` in `daemon.status` (docs/dev/specs/unidrive-daemon-design.md section 4.3): present only while the read-only backups
 * folder exists. As `trash`: `root_path`, `folder_name` (suffixed with ` (2)`, ... when a live top-level item or the trash
 * holds the configured name) and `configured_name`; [devices] is how many backup devices are listed in it.
 */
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
 * `views` in `daemon.status`: present only while the profile shows at least one read-only view (Recents, ...), one object
 * per view in kind order. `root_path` is where its folder is now, `folder_name` its name on disk (suffixed with ` (2)`, ...
 * when a live top-level item already has the configured name), `configured_name` the name the profile asks for. `entries` and
 * `skipped` are as of the view's last listing (the entries it showed, the references that had no row to show); nothing is
 * counted before the first listing. `as_of_ms` is when the list was fetched, null while it never was. `state` is `ok`, `stale`
 * (the last refresh failed, the list before it is served) or `unavailable` (no list: never fetched, or the provider has no such
 * view). `truncated` is true while the list was cut (at the view's limit or at a cap of the provider): there are more items
 * than the view shows. `previous_root_path` is present from the root's first move on (a live top-level item took its name
 * while the client was away) and names the path the root had before its last move; it is kept for the daemon's lifetime, so
 * a client that was away pairs the moved view with its old placeholder by identity instead of by name. Nothing here asks the
 * provider.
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
 * `ignore` in `daemon.status` (archive#660): the folders whose uploads are held back because a rule file in them cannot be
 * read (fail closed). `held_back.count` counts the folders found so far: a folder's rules are read when something below
 * it is written or asked about, so a folder nothing was written to is not known yet. `items` is capped
 * ([HELD_BACK_ITEMS_CAP]) and `more` counts the rest; each item names the folder, the rule file and why it cannot be read.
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

/**
 * `ipc` (gkrost/unidrive-cli#460): `requests` holds, per verb, how many requests its handler was given since the daemon
 * started (the [org.krost.unidrive.sync.IpcServer.requestCounts] reading). A verb not asked yet is absent (0); a request
 * the authentication gate answered or refused, or one for an unknown verb, is not counted. Names verbs only, never a path.
 */
internal fun ipcStatusJson(requestCounts: Map<String, Long>): JsonObject =
    buildJsonObject {
        put("requests", buildJsonObject { requestCounts.forEach { (verb, n) -> put(verb, n) } })
    }

/**
 * The `capabilities` array of `daemon.status` (archive#603 U4): what this daemon serves, so a client can check the
 * hosting contract before it sends a verb the profile refuses.
 *
 * `views` is a capability only where the profile shows a view: a daemon without one answers as it always did.
 * `view_page` with it: such a daemon answers view.page for its views.
 * `notifications.status` (archive#111): this reply carries the `notifications` object.
 * `hydration.refuse_name` (gkrost/unidrive-cli#24): the daemon records a client's refusal of a twin.
 * `hydration.list_live` (gkrost/unidrive-cli#27): hydration.list reads a folder from the cloud while the first scan has not brought it in.
 * `hydration.list_content_id` (gkrost/unidrive-cli#171): a hydration.list file entry names its bytes (`content_id`) where the row does.
 * `hydration.stat` (gkrost/unidrive-cli#415): the daemon answers one row without the folder listing.
 * `hydration.cancel_read` (gkrost/unidrive-cli#23): hydration.cancel with a handle_id ends that open_read, and a download nobody waits for stops.
 * `hydration.list_complete`, `hydration.rmdir_discard_local`, `ignore.explain_batch` (gkrost/unidrive-cli#445): hydration.list
 * says whether a folder is listed whole, rmdir takes discard_local, ignore.explain takes paths.
 * `hydration.open_read_etag` (gkrost/unidrive-cli#707): open_read names the etag of the version it served, where it is the row's.
 * `hydration.rmdir_not_empty_reason` (gkrost/unidrive-cli#717): a rmdir refused with not_empty names its reason and one child.
 * `hydration.list_changed_by` (gkrost/unidrive-cli#849): a hydration.list file entry names who last changed the row and when,
 * where the row knows.
 * `hydration.sweep_progress` (gkrost/unidrive-cli#851): unlink/rmdir take `sweep_total` and daemon.status carries `delete_sweep` while a released hold's sweep is under way.
 * `hydration.open_write_mtime` (gkrost/unidrive-cli#949): open_write takes `mtime_ms` and re-stamps the cache copy with it.
 * `hydration.create_parents` and `hydration.open_read_size` (gkrost/unidrive-cli#445): create and rename take `create_parents` (mkdir -p of the folders above), open_read carries `size`.
 * `hydration.list_paging` (gkrost/unidrive-cli#445): hydration.list takes `limit` and `cursor` and answers one page, keyset on path.
 * `hydration.open_read_async` (gkrost/unidrive-cli#445): open_read with `"async":true` answers `queued`; the `completed` event carries the read.
 * `history.order.v1` and `history.retry.v1` (gkrost/unidrive-cli#848): `history.list` takes an `order` member, and a
 * failed upload row can be queued again through `history.retry` — where a history is open to serve them from.
 * `hydration.queued_handle` (gkrost/unidrive-cli#445): the `queued` event names the handle, and `uploading` at 0 bytes marks the start.
 * `trash.restore` (gkrost/unidrive-cli#664): the daemon's provider puts an item of its own trash back where it was;
 * `trash.list` (the same issue): it lists its own trash by original path.
 * `trash.empty` (presence-destructive-verbs-design.md section 3.2): it empties its own trash for good, presence-guarded;
 * `trash.purge`: it deletes named items of its own trash for good (where the provider's API can do that safely).
 * `quota.refresh:v1` (#1319): the daemon reads the account's quota now on request; listed where the provider reports one
 * and the quota facility is on.
 */
@Suppress("LongParameterList") // one flag per optional capability group
internal fun daemonCapabilities(
    profileMode: ProfileMode,
    hydration: Boolean,
    uploadIgnore: Boolean,
    viewNamespaces: ViewNamespaces,
    shareCapable: Boolean,
    // gkrost/unidrive-cli#848: the history verbs serve only where a history is open (a mirror records none, and a
    // mount whose history.db did not open answers unavailable, so neither advertises the capabilities).
    historyOpen: Boolean = false,
    // issue#796: the vault verbs exist (vault.enc present); `vault.unlock` and `vault.lock` answer.
    vaultUnlockable: Boolean = false,
    // gkrost/unidrive-cli#860: scope.set swaps the scope live (a mount daemon that can persist it).
    scopeSettable: Boolean = false,
    // gkrost/unidrive-cli#861: an Internxt daemon keeps its sign-in in the vault and signs an expired session in again.
    internxtPassword: Boolean = false,
    // gkrost/unidrive-cli#664: the capabilities of the provider's own trash: trash.restore (it restores an item), trash.list (it lists its
    // trash by path), trash.empty (it empties the whole trash) and trash.purge (it purges named items).
    trashVerbs: List<String> = emptyList(),
    // #1319: quota.refresh's capability where the provider reports an account quota and the quota facility is on.
    quotaVerbs: List<String> = emptyList(),
): List<String> =
    profileMode.capabilities + NOTIFICATIONS_STATUS_CAPABILITY + ERROR_TOKENS_CAPABILITY +
        (if (hydration) listOf(RUNNING_UPLOADS_CAPABILITY, MATCHES_LOCAL_CAPABILITY, REFUSE_NAME_CAPABILITY, LIST_LIVE_CAPABILITY, LIST_CONTENT_ID_CAPABILITY, HYDRATION_STAT_CAPABILITY, CANCEL_READ_CAPABILITY, HANDLE_STATUS_CAPABILITY, HYDRATION_LOCATE_CAPABILITY, SUBSCRIBE_REPLAY_CAPABILITY, LIST_COMPLETE_CAPABILITY, RMDIR_DISCARD_LOCAL_CAPABILITY, OPEN_READ_ETAG_CAPABILITY, RMDIR_NOT_EMPTY_REASON_CAPABILITY, LIST_CHANGED_BY_CAPABILITY, SWEEP_PROGRESS_CAPABILITY, OPEN_WRITE_MTIME_CAPABILITY, CREATE_PARENTS_CAPABILITY, OPEN_READ_SIZE_CAPABILITY, LIST_PAGING_CAPABILITY, PARENT_GONE_CAPABILITY, org.krost.unidrive.hydration.HydrationIpcHandler.PARENT_GONE_RESOLVE, QUEUED_HANDLE_CAPABILITY, OPEN_READ_ASYNC_CAPABILITY, OPEN_READ_STREAM_CAPABILITY, CACHE_STATS_CAPABILITY, INVALIDATED_ROWS_CAPABILITY, DELETES_SWEEP_GUARD_CAPABILITY) else emptyList()) +
        (if (historyOpen) listOf(HISTORY_ORDER_CAPABILITY, HISTORY_RETRY_CAPABILITY, HISTORY_REPORT_CAPABILITY, HISTORY_REPORT_COUNT_CAPABILITY, HISTORY_SUPERSEDED_CAPABILITY) else emptyList()) +
        (if (uploadIgnore) listOf(IGNORE_EXPLAIN_BATCH_CAPABILITY) else emptyList()) +
        (if (viewNamespaces.isEmpty()) emptyList() else listOf("views", "view_page")) +
        (if (shareCapable) listOf(SHARE_CREATE_CAPABILITY) else emptyList()) +
        trashVerbs + quotaVerbs +
        listOf(ScopeRpcHandler.GET) + (if (scopeSettable) listOf(ScopeRpcHandler.SET) else emptyList()) +
        (if (vaultUnlockable) listOf(VAULT_UNLOCK_CAPABILITY, VAULT_XTRA_CAPABILITY, VAULT_LOCKED_CAPABILITY) else emptyList()) +
        (if (vaultUnlockable && internxtPassword) listOf(VAULT_INTERNXT_PASSWORD_CAPABILITY) else emptyList())

/** The `daemon.status` capability that says `history.list` takes an `order` member (gkrost/unidrive-cli#848). */
internal const val HISTORY_ORDER_CAPABILITY = "history.order.v1"

/** The `daemon.status` capability that says the daemon answers `history.retry` (gkrost/unidrive-cli#848). */
internal const val HISTORY_RETRY_CAPABILITY = "history.retry.v1"

/** The `daemon.status` capability that says the daemon answers `history.report` (gkrost/unidrive-cli#848). */
internal const val HISTORY_REPORT_CAPABILITY = "history.report.v1"

/** The `daemon.status` capability that says `history.report` takes `count` and `first_paths` and `history.list` echoes them (gkrost/unidrive-cli#954). */
internal const val HISTORY_REPORT_COUNT_CAPABILITY = "history.report.count:v1"

/** The `daemon.status` capability that says `history.list` takes `filters.superseded` and applies it (gkrost/unidrive-cli#1111). */
internal const val HISTORY_SUPERSEDED_CAPABILITY = "history.superseded.v1"

/**
 * The `daemon.status` capability that says the daemon answers `vault.unlock` and `vault.lock`
 * (issue#796) — present exactly where `vault.enc` exists, locked or not.
 */
internal const val VAULT_UNLOCK_CAPABILITY = "vault-unlock:v1"

/**
 * The `daemon.status` capability that says this engine releases a vaulted X-tra passphrase (the reserved `.xtra`
 * entry, set with `vault xtra-set`) to the daemon's X-tra wiring on `vault.unlock` (issue#796) — present with
 * [VAULT_UNLOCK_CAPABILITY]. Whether the vault holds one is known only after the unlock: with no `.xtra` entry
 * the chain falls through to the unlock helper or the console.
 */
internal const val VAULT_XTRA_CAPABILITY = "vault-xtra:v1"

/**
 * The `daemon.status` capability that says a locked start of this engine answers `vault_locked` (not `unknown_verb`) to
 * the documented verbs outside its locked phase (gkrost/unidrive-cli#1329, contract level 35) — present with
 * [VAULT_UNLOCK_CAPABILITY].
 */
internal const val VAULT_LOCKED_CAPABILITY = "vault-locked:v1"

