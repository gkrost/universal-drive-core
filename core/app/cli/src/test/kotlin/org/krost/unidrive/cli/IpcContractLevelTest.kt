package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.sync.ProfileMode
import java.nio.file.Files
import java.nio.file.Paths
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * `contract_level` (gkrost/unidrive-cli#445): the IPC surface a client can rely on at each level. The surface is every verb
 * the corpus pins (one `<verb>.ndjson` per verb), every capability the corpus `daemon.status` reply lists and every
 * capability of a profile mode. A change that adds to it appends one entry to [LEVEL_ADDS] and raises
 * [DaemonRuntime.IPC_CONTRACT_LEVEL] to the new count; an entry is never edited or removed, so level N always means the same
 * surface.
 */
class IpcContractLevelTest {
    private val levelAdds: List<Set<String>> = LEVEL_ADDS

    @Test
    fun the_contract_level_is_the_number_of_pinned_levels() {
        assertEquals(
            levelAdds.size,
            DaemonRuntime.IPC_CONTRACT_LEVEL,
            "IPC_CONTRACT_LEVEL must equal the number of entries in LEVEL_ADDS",
        )
        levelAdds.forEachIndexed { i, adds -> assertTrue(adds.isNotEmpty(), "level ${i + 1} adds nothing") }
        val seen = mutableSetOf<String>()
        levelAdds.forEachIndexed { i, adds ->
            val again = adds intersect seen
            assertTrue(again.isEmpty(), "level ${i + 1} adds $again, which an earlier level already has")
            seen += adds
        }
    }

    @Test
    fun the_ipc_surface_is_the_one_its_contract_level_pins() {
        val pinned = levelAdds.flatten().toSet()
        val current = currentSurface()
        assertEquals(
            pinned.sorted(),
            current.sorted(),
            "the IPC surface changed: append what was added as a new entry of LEVEL_ADDS and raise " +
                "DaemonRuntime.IPC_CONTRACT_LEVEL by one (an IPC change is additive, nothing is removed)",
        )
    }

    @Test
    fun daemon_status_corpus_names_the_contract_level() {
        val reply = Json.parseToJsonElement(statusCorpusReply()).jsonObject
        assertEquals(DaemonRuntime.IPC_CONTRACT_LEVEL, reply.getValue("contract_level").jsonPrimitive.int)
    }

    private fun currentSurface(): Set<String> {
        val dir = Paths.get(checkNotNull(javaClass.getResource("/ipc-contract")).toURI())
        val verbs =
            Files.list(dir).use { stream ->
                stream.map { it.fileName.toString() }.filter { it.endsWith(".ndjson") }.toList()
            }.map { "verb:" + it.removeSuffix(".ndjson") }
        // Every capability a corpus reply lists: the plain daemon.status fixture and the sessions that show the capabilities
        // a daemon lists only in some setups (views, share.create).
        val replied =
            Files.walk(dir).use { stream ->
                stream.filter { it.fileName.toString().endsWith(".ndjson") }.toList()
            }.flatMap { file ->
                Files.readAllLines(file).filter { it.isNotBlank() }.mapNotNull { line ->
                    (runCatching { Json.parseToJsonElement(line) }.getOrNull() as? JsonObject)?.get("capabilities")
                }
            }.flatMap { capabilities -> capabilities.jsonArray.map { it.jsonPrimitive.content } }
        val capabilities = replied + ProfileMode.entries.flatMap { it.capabilities }
        // Every top-level member of the `daemon.status` reply: a reply field added without a capability fails this pin too.
        val fields = statusCorpusFieldNames().map { "field:daemon.status.$it" }
        return (verbs + capabilities.map { "capability:$it" } + fields + nameClashFields(dir) + trashEmptyFields(dir)).toSet()
    }

    // Every member a corpus name_clash reply carries besides ok and error (gkrost/unidrive-cli#948).
    private fun nameClashFields(dir: java.nio.file.Path): Set<String> =
        Files.list(dir).use { stream -> stream.filter { it.fileName.toString().startsWith("hydration.") }.toList() }
            .flatMap { Files.readAllLines(it) }
            .mapNotNull { runCatching { Json.parseToJsonElement(it).jsonObject }.getOrNull() }
            .filter { it["error"]?.jsonPrimitive?.content == "name_clash" }
            .flatMap { it.keys - setOf("ok", "error") }
            .map { "field:hydration.name_clash.$it" }
            .toSet()

    // Every member a corpus trash.empty request carries beyond the ones of level 34 (#1808).
    private fun trashEmptyFields(dir: java.nio.file.Path): Set<String> =
        Files.readAllLines(dir.resolve("trash.empty.ndjson"))
            .mapNotNull { runCatching { Json.parseToJsonElement(it).jsonObject }.getOrNull() }
            .filter { it["verb"]?.jsonPrimitive?.content == "trash.empty" }
            .flatMap { it.keys - setOf("verb", "expected_count", "presence") }
            .map { "field:trash.empty.$it" }
            .toSet()

    private fun statusCorpusFieldNames(): Set<String> = Json.parseToJsonElement(statusCorpusReply()).jsonObject.keys

    private fun statusCorpusReply(): String {
        val lines =
            checkNotNull(javaClass.getResourceAsStream("/ipc-contract/daemon.status.ndjson")).bufferedReader().readLines()
                .filter { it.isNotBlank() }
        return lines[1]
    }

    companion object {
        /** What each contract level added, level 1 first. Append only. */
        val LEVEL_ADDS: List<Set<String>> =
            listOf(
                // 1: the surface when contract_level was introduced.
                setOf(
                    "verb:auth.begin", "verb:auth.check", "verb:auth.complete", "verb:auth.login", "verb:auth.logout",
                    "verb:daemon.pause", "verb:daemon.resume", "verb:daemon.shutdown", "verb:daemon.status",
                    "verb:history.list", "verb:history.subscribe", "verb:hydration.cancel", "verb:hydration.close_handle",
                    "verb:hydration.create", "verb:hydration.dehydrate", "verb:hydration.handle_status", "verb:hydration.hydrate",
                    "verb:hydration.last_synced", "verb:hydration.list", "verb:hydration.locate", "verb:hydration.matches_local",
                    "verb:hydration.mkdir", "verb:hydration.open_read", "verb:hydration.open_write",
                    "verb:hydration.open_write_begin", "verb:hydration.refuse_name", "verb:hydration.rename",
                    "verb:hydration.rmdir", "verb:hydration.stat", "verb:hydration.subscribe", "verb:hydration.unlink",
                    "verb:ignore.explain", "verb:metrics.query", "verb:refresh.run", "verb:share.create",
                    "verb:sync.enumerate", "verb:sync.subscribe", "verb:view.page",
                    "capability:enumerate", "capability:hydration", "capability:hydration.cancel_read",
                    "capability:hydration.handle_status", "capability:hydration.list_content_id", "capability:hydration.list_live",
                    "capability:hydration.locate", "capability:hydration.matches_local", "capability:hydration.refuse_name",
                    "capability:hydration.stat", "capability:hydration.subscribe_replay", "capability:mount",
                    "capability:notifications.status", "capability:open_write_create_handle_ids", "capability:pause",
                    "capability:refresh", "capability:status", "capability:uploads.running", "capability:sync", "capability:apply",
                    "capability:sweep", "capability:views", "capability:view_page", "capability:share.create",
                    "field:daemon.status.ok", "field:daemon.status.protocol_version", "field:daemon.status.contract_level",
                    "field:daemon.status.engine_version", "field:daemon.status.engine_build_time_ms",
                    "field:daemon.status.mode", "field:daemon.status.capabilities", "field:daemon.status.uptime_ms",
                    "field:daemon.status.clients_connected", "field:daemon.status.refresh_in_flight",
                    "field:daemon.status.refresh_job_id", "field:daemon.status.sync_paths", "field:daemon.status.provider",
                    "field:daemon.status.provider_name", "field:daemon.status.authenticated",
                    "field:daemon.status.enumeration", "field:daemon.status.poll_interval_ms", "field:daemon.status.uploads",
                    "field:daemon.status.cache", "field:daemon.status.provider_health",
                    "field:daemon.status.credential_health", "field:daemon.status.auth", "field:daemon.status.notifications",
                    "field:daemon.status.ignore", "field:daemon.status.upload_concurrency",
                    "field:daemon.status.transfer_budget", "field:daemon.status.ipc",
                ),
                // 2 (gkrost/unidrive-cli#445): hydration.list says whether a folder is listed whole, rmdir takes discard_local,
                // ignore.explain answers a batch of paths.
                setOf("capability:hydration.list_complete", "capability:hydration.rmdir_discard_local", "capability:ignore.explain_batch"),
                // 3 (gkrost/unidrive-cli#707): hydration.open_read names the etag of the version it served.
                setOf("capability:hydration.open_read_etag"),
                // 4 (gkrost/unidrive-cli#715): daemon.status reports the byte-rate cap of the daemon's transfers.
                setOf("field:daemon.status.bandwidth_limit_kib"),
                // 5 (gkrost/unidrive-cli#717): a rmdir refused with not_empty names its reason and one child.
                setOf("capability:hydration.rmdir_not_empty_reason"),
                // 6 (issue#796): the vault verbs (vault.unlock / vault.lock, ADMIN class) and the
                // capability that names them on a daemon whose vault.enc exists.
                setOf("verb:vault.unlock", "verb:vault.lock", "capability:vault-unlock:v1"),
                // 7 (gkrost/unidrive-cli#849): a hydration.list file entry names who last changed the row
                // (`changed_by`) and when the engine saw it (`changed_at_ms`), where the row knows.
                setOf("capability:hydration.list_changed_by"),
                // 8 (gkrost/unidrive-cli#851): a released hold's drain marks its deletes with `sweep_total`, and while
                // the sweep is under way daemon.status carries the `delete_sweep` object (sweep_id, total, remaining,
                // started_at_ms). Present only then, so the idle corpus reply pins the capability alone.
                setOf("capability:hydration.sweep_progress"),
                // 9 (gkrost/unidrive-cli#848): history.list takes an `order` member (the reply echoes it and says
                // live_keyset), and history.retry queues one failed upload row again; the capabilities name both.
                setOf("verb:history.retry", "capability:history.order.v1", "capability:history.retry.v1"),
                // 10 (gkrost/unidrive-cli#508): daemon.status reports the cold downloads' no-progress limit (`seconds`) and
                // where it came from (`source`: default or config).
                setOf("field:daemon.status.download_stall_timeout"),
                // 11 (gkrost/unidrive-cli#927): hydration.close_read (read class) releases a read handle of the caller's own
                // connection, and a connection holds at most 1,024 handle ids (too_many_handles).
                setOf("verb:hydration.close_read"),
                // 12 (gkrost/unidrive-cli#860): scope.get (read) and scope.set (admin, a mount daemon swaps its scope live), the
                // capabilities that name them, and the scope.changed event.
                setOf("verb:scope.get", "verb:scope.set", "capability:scope.get", "capability:scope.set"),
                // 13 (gkrost/unidrive-cli#848 item 3): history.report lets the mount host report an operation of its own
                // (a journal replay, a placeholder or pin action) as one row of the history, its source named.
                setOf("verb:history.report", "capability:history.report.v1"),
                // 14 (issue#796): the vault carries the X-tra passphrase and vault.unlock releases it to the X-tra wiring;
                // the capability names it on a daemon whose vault.enc exists.
                setOf("capability:vault-xtra:v1"),
                // 15 (gkrost/unidrive-cli#798): presence proofs — presence.challenge issues a bound single-use nonce,
                // presence.enroll stores the anchor, user-presence:v1 is listed once one exists, and daemon.status carries
                // `presence` (the policy and whether an anchor is enrolled).
                setOf("verb:presence.challenge", "verb:presence.enroll", "capability:user-presence:v1", "field:daemon.status.presence"),
                // 16 (gkrost/unidrive-cli#954): history.report takes an optional `count` and `first_paths` (a row that stands for
                // many items), stored as data and echoed by history.list; the capability names them.
                setOf("capability:history.report.count:v1"),
                // 17 (gkrost/unidrive-cli#861): the vault keeps an Internxt profile's sign-in (vault.internxt_password.set /
                // .clear, admin) and the engine signs an expired session in again with it; daemon.status `auth.reason` may say
                // totp_required. The capability names it on an Internxt daemon whose vault.enc exists.
                setOf("verb:vault.internxt_password.set", "verb:vault.internxt_password.clear", "capability:vault-internxt-password:v1"),
                // 18 (gkrost/unidrive-cli#948): a name_clash refusal names the other spelling (`sibling`) and, when the NFC spelling is
                // refused because the decomposed twin holds unsynced bytes, the reason. Members of an existing reply, so no capability.
                setOf("field:hydration.name_clash.sibling", "field:hydration.name_clash.reason"),
                // 19 (gkrost/unidrive-cli#949): hydration.open_write takes `mtime_ms`, the client's set time, and re-stamps the
                // cache copy with it before the upload is queued; an older engine ignores the member, so the capability names it.
                setOf("capability:hydration.open_write_mtime"),
                // 20 (gkrost/unidrive-cli#1111): history.list takes `filters.superseded` (false keeps the rows no later row of the
                // same path has superseded); an older engine ignores the member, so the capability names it.
                setOf("capability:history.superseded.v1"),
                // 21 (gkrost/unidrive-cli#445): hydration.create and hydration.rename take `create_parents` (mkdir -p of the folders
                // above the new path; open_write_begin accepts it and changes nothing), and the open_read ok reply carries `size`;
                // an older engine ignores the member and omits the key, so the capabilities name them.
                setOf("capability:hydration.create_parents", "capability:hydration.open_read_size"),
                // 22 (gkrost/unidrive-cli#664): trash.restore puts an item of the provider's own trash back in the folder it was
                // trashed from; the capability is listed where the provider can.
                setOf("verb:trash.restore", "capability:trash.restore"),
                // 23 (gkrost/unidrive-cli#445): hydration.list takes `limit` and `cursor` and answers one page in path order
                // (keyset on path) with `next_cursor` while more follow; a request without them answers the whole folder as before,
                // and an older engine ignores the members, so the capability names them.
                setOf("capability:hydration.list_paging"),
                // 24 (gkrost/unidrive-cli#445): daemon.status reports the uploads' width (`upload_budget`) and the server's limits
                // (`max_clients`, `max_request_bytes`); fields of the reply, so a client sizes its connections and hand-overs from them.
                setOf("field:daemon.status.upload_budget", "field:daemon.status.max_clients", "field:daemon.status.max_request_bytes"),
                // 25 (gkrost/unidrive-cli#1104): daemon.status `uploads.parent_gone` {count, folders} names the uploads whose cloud
                // folder is gone; the key is absent while there are none, so the capability names it.
                setOf("capability:uploads.parent_gone"),
                // 26 (gkrost/unidrive-cli#607): daemon.status carries `state_rows` ({live, dead}: the EXISTS and DELETED rows of
                // state.db), absent where the daemon has no state.db.
                setOf("field:daemon.status.state_rows"),
                // 27 (gkrost/unidrive-cli#1104): `uploads.parent_gone.resolve {folder, action}` recreates the cloud folder of the uploads
                // refused for it and offers them once, or keeps them local; a mount daemon lists the capability.
                setOf("verb:uploads.parent_gone.resolve", "capability:uploads.parent_gone.resolve"),
                // 28 (gkrost/unidrive-cli#445): the `queued` event carries `handle_id` where the waiting upload has one, and the
                // upload's first `uploading` (bytes_done 0) is sent when it takes its slot; an older engine sends neither, so the
                // capability names them.
                setOf("capability:hydration.queued_handle"),
                // 29 (gkrost/unidrive-cli#664): `trash.list {prefix, limit, cursor}` (read class) lists the provider's own trash by the path
                // the items were trashed from, one page at a time; the capability is listed where the provider has a trash of its own.
                setOf("verb:trash.list", "capability:trash.list"),
                // 30 (gkrost/unidrive-cli#445 item 7): hydration.open_read takes `"async":true`, answers `queued` at once, and the
                // handle's `completed` event carries what the reply would (cache_path, content_id, etag, size) or the failure token;
                // an older engine ignores the member and answers when the bytes are ready, so the capability names it.
                setOf("capability:hydration.open_read_async"),
                // 31 (gkrost/unidrive-cli#266): the error/message split — every wire `error` is a stable token of the
                // registry (IpcErrorTokens) and a provider failure answers `provider_error` with its redacted text in
                // the reply's new `message` member, which no IPC client reads; the capability names it.
                setOf("capability:error.tokens:v1"),
                // 32 (gkrost/unidrive-cli#606): daemon.status `cache.stats` {paths, placements, first_at_ms, last_access_at_ms} reports
                // the hydration_stats satellite table's aggregate; the member is absent while the table has no rows, so the capability names it.
                setOf("capability:hydration.cache_stats"),
                // 33 (gkrost/unidrive-cli#798): the held-delete sweep token — deletes.sweep_begin (presence-guarded,
                // the proof binds count and items_hash), deletes.sweep_add, deletes.sweep_cancel, and a `sweep_id` on
                // hydration.unlink / hydration.rmdir that must match an approved item exactly, flags included; under
                // require_presence = "destructive" a marked delete without one is refused sweep_required.
                setOf("verb:deletes.sweep_begin", "verb:deletes.sweep_add", "verb:deletes.sweep_cancel", "capability:deletes.sweep_guard"),
                // 34 (presence-destructive-verbs-design.md section 3.2): `trash.empty {expected_count}` (admin class,
                // presence-destructive) empties the provider's own trash through the daemon's live provider and answers
                // emptied/queued with the count, and `trash.purge {ids}` (admin class, presence-destructive, the proof bound to
                // the ids) purges the named items of it and answers purged with count and skipped; both capabilities are listed
                // where the provider has a trash of its own. The same level adds the `total` member of trash.list's reply.
                setOf("verb:trash.empty", "capability:trash.empty", "verb:trash.purge", "capability:trash.purge"),
                // 35 (gkrost/unidrive-cli#1329): a daemon that started locked answers every documented verb outside its locked
                // phase `vault_locked` (registered in IpcErrorTokens) instead of `unknown_verb`, until its provider tail serves;
                // vault-locked:v1 is listed with vault-unlock:v1. Other wire changes of the same wave are recorded here too,
                // "shared with #1329", without a raise of their own.
                // Shared with #1329: refresh.run's `invalid_reset` / `invalid_force_delete` (gkrost/unidrive-cli#1334) and
                // sync.enumerate's `invalid_reset` (gkrost/unidrive-cli#1348) for a top-level flag that is not a JSON boolean.
                // Shared too: the read scope's provider budget (gkrost/unidrive-cli#1119) — a read-scope connection past it is
                // refused `rate_limited` with `retry_after_ms` (auth/read-budget.ndjson). A refusal at the gate adds no verb,
                // capability or daemon.status member the surface below computes, so like the other refusal tokens it rides the
                // unreleased level without a raise of its own.
                // Also (gkrost/unidrive-cli#1494): the optional `stale_marker: true` member of the success lines of
                // vault.internxt_password.set and .clear, present when the vault write committed but its stale sealing marker
                // stayed. An optional reply member of an existing verb: the surface below does not compute it, and a client that
                // does not know it ignores it, so it adds no entry and no raise.
                setOf("capability:vault-locked:v1"),
                // 36 (gkrost/unidrive-cli#1407, stage 3): an async `hydration.open_read` takes `"stream":true` and sends the `stream_ready`
                // event ({path, handle_id, staging_path, size}) while the download runs, so a client reads the prefix of the file the
                // download writes before `completed`; a read whose download starts over after bytes were visible ends `version_changed`,
                // and `stream` that is not a flag, or is true without `async`, is refused `invalid_stream`.
                setOf("capability:hydration.open_read_stream"),
                // 37 (gkrost/universal-drive-core#1450): the pin rules of a mount profile, `hydration.pin` and `hydration.unpin`
                // (write class): a stored rule that sets is_pinned and downloads what it matches; a pin past the cache budget names
                // the budget and the overshoot in its reply.
                setOf("verb:hydration.pin", "verb:hydration.unpin"),
                // 38 (#1319): `quota.refresh` (read class) fetches the account quota now, unless the last fetch attempt is
                // younger than 30 s, and answers daemon.status's `quota` object with `from_cache`; the snapshot it fetches is the
                // one daemon.status serves. The capability is listed where the provider reports an account quota.
                setOf("verb:quota.refresh", "capability:quota.refresh:v1"),
                // 39 (#968; owner 2026-12-17: #968, #1324 and #1413 item 1 ship at this level with one raise, each adding its
                // own entries here): `hydration.set_times {path, mtime_ms}` (write class) sets a file's modification time in the
                // cloud without an upload and records it, so the next hydration.list lists it; the capability is listed where the
                // provider changes a time in place (OneDrive, S3), and elsewhere the verb answers `unsupported`.
                // #1324 at the same level: `daemon.log_level` reads, sets and resets the log level per logger group (a level finer
                // than info reverts after its ttl), `daemon.diag` runs a flight recording, a native-memory summary or a heap trim
                // in-process; both admin class, both capabilities listed on every daemon.
                setOf(
                    "verb:hydration.set_times", "capability:hydration.set_times",
                    "verb:daemon.log_level", "capability:daemon.log_level:v1", "verb:daemon.diag", "capability:daemon.diag:v1",
                ) +
                    // #850 at level 39 too (owner decision 2026-12-20): `versions.list {path, id}` (read class) and `versions.restore
                    // {path, version_id, id}` (admin, presence-destructive), listed where the provider keeps versions of its own.
                    setOf("verb:versions.list", "capability:versions.list", "verb:versions.restore", "capability:versions.restore"),
                // 40 (#1445): the byte-rate cap each direction runs at, its own or the shared one.
                setOf("field:daemon.status.download_limit_kib", "field:daemon.status.upload_limit_kib"),
                // 41 (#1808): `trash.empty` takes `expected_bytes` and refuses a trash whose files hold another sum `trash_changed`,
                // then with `file_bytes`; an older daemon ignores the member.
                setOf("field:trash.empty.expected_bytes"),
                // 42 (#1723): a `view.invalidated` of a small change carries `rows` (hydration.list entries) and `gone`; an older
                // engine sends the paths alone, so the capability names them.
                setOf("capability:hydration.invalidated_rows"),
                // 43 (gkrost/universal-drive-core#1850): `open_write_begin` stages its file beside the cache and only `open_write`
                // commits it (the staged path the reply names is what the hand-over takes); `uploads.attempts` lists the accepted
                // and the recoverable begun writes, and `uploads.attempts.drop` drops one by id and revision (write class).
                setOf("verb:uploads.attempts", "verb:uploads.attempts.drop", "capability:uploads.attempts"),
                // 44 (gkrost/universal-drive-core#1853): a `not_empty` refusal names the fields that differ in `changed_fields`.
                setOf("capability:hydration.rmdir_changed_fields"),
                // 45 (#1849): a landed or skipped upload's `completed` event names `landed_etag` (and `content_id` where provided)
                // from the upload response itself, never from a post-read of the row.
                setOf("capability:hydration.completed_landed_etag"),
            )
    }
}
