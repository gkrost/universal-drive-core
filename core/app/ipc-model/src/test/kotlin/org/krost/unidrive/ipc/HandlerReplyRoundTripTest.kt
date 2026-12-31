package org.krost.unidrive.ipc

import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#266 I6b: the replies of the share, trash, scope, history and sign-in handlers read and write byte for
 * byte the lines the golden corpus pins (verb fixtures, sessions and the CLI transcripts).
 */
class HandlerReplyRoundTripTest {
    private val corpus: Path = Paths.get(checkNotNull(System.getProperty("ipcContractCorpus")) { "ipcContractCorpus not set" })

    private fun repliesOf(verb: String): List<String> {
        val files = Files.walk(corpus).use { s -> s.filter { it.toString().endsWith(".ndjson") }.toList() }
        return files.flatMap { f ->
            Files.readAllLines(f).filter { it.isNotBlank() }.chunked(2).filter { it.size == 2 }
                .filter { (request, _) -> verbOf(request) == verb }
                .map { it[1] }
        }
    }

    private fun verbOf(request: String): String? =
        ((IpcWire.json.parseToJsonElement(request) as? JsonObject)?.get("verb") as? JsonPrimitive)?.contentOrNull

    private fun keys(line: String): Set<String> = (IpcWire.json.parseToJsonElement(line) as JsonObject).keys

    private fun errorOf(line: String): String? = ((IpcWire.json.parseToJsonElement(line) as JsonObject)["error"] as? JsonPrimitive)?.contentOrNull

    private fun isRefusal(line: String) = (IpcWire.json.parseToJsonElement(line) as JsonObject)["ok"].toString() == "false"

    private fun roundTrip(
        verb: String,
        pick: (String) -> DeserializationStrategy<IpcLine>?,
    ): Int {
        val lines = repliesOf(verb)
        assertTrue(lines.isNotEmpty(), "$verb has corpus lines")
        val typed =
            lines.count { line ->
                val strategy = pick(line) ?: return@count false
                assertEquals(line, IpcWire.json.decodeFromString(strategy, line).encode(), "round trip of $line")
                true
            }
        assertTrue(typed > 0, "$verb has a typed corpus line")
        return typed
    }

    private fun plainRefusal(line: String): DeserializationStrategy<IpcLine>? =
        ErrorReply.serializer().takeIf { isRefusal(line) && setOf("ok", "error", "message").containsAll(keys(line)) }

    @Test
    fun share_create_replies_round_trip_byte_for_byte() {
        roundTrip("share.create") { plainRefusal(it) ?: ShareCreatedReply.serializer() }
        assertEquals("""{"ok":true,"url":"https://x.test/s/1"}""", ShareCreatedReply(url = "https://x.test/s/1").encode())
    }

    @Test
    fun trash_restore_replies_round_trip_byte_for_byte() {
        val count = roundTrip("trash.restore") { plainRefusal(it) ?: TrashRestoredReply.serializer() }
        assertTrue(count >= 3)
        assertEquals("""{"ok":true,"result":"restored","path":null}""", TrashRestoredReply(path = null).encode())
        assertEquals("""{"ok":true,"result":"restored","path":"/a b"}""", TrashRestoredReply(path = "/a b").encode())
    }

    @Test
    fun trash_list_replies_round_trip_byte_for_byte() {
        roundTrip("trash.list") { plainRefusal(it) ?: TrashListReply.serializer() }
        assertEquals(
            """{"ok":true,"items":[{"id":"1","name":"a","is_folder":false,"original_path":null,"deleted_at_ms":null,"size":null,"parent_live":null}],"total":1,"next_cursor":null}""",
            TrashListReply(items = listOf(TrashListItem("1", "a", false, null, null, null, null)), total = 1, nextCursor = null).encode(),
        )
    }

    @Test
    fun trash_empty_replies_round_trip_byte_for_byte() {
        val typed =
            roundTrip("trash.empty") {
                // A presence refusal (verb, enrolled) is the gate's, not this handler's: not typed here.
                plainRefusal(it) ?: when {
                    !isRefusal(it) -> TrashEmptyReply.serializer()
                    errorOf(it) == "trash_changed" -> TrashChangedReply.serializer()
                    else -> null
                }
            }
        assertTrue(typed >= 3)
        assertEquals("""{"ok":true,"result":"emptied","count":2}""", TrashEmptyReply(result = "emptied", count = 2).encode())
        assertEquals("""{"ok":false,"error":"trash_changed","count":2}""", TrashChangedReply(count = 2).encode())
        assertEquals("""{"ok":false,"error":"trash_changed","count":2,"file_bytes":0}""", TrashChangedReply(count = 2, fileBytes = 0).encode())
    }

    @Test
    fun trash_purge_replies_round_trip_byte_for_byte() {
        val typed =
            roundTrip("trash.purge") {
                plainRefusal(it) ?: when {
                    !isRefusal(it) -> TrashPurgedReply.serializer()
                    errorOf(it) == "not_in_trash" -> TrashNotInTrashReply.serializer()
                    else -> null
                }
            }
        assertTrue(typed >= 3)
        assertEquals("""{"ok":true,"result":"purged","count":1,"skipped":1}""", TrashPurgedReply(count = 1, skipped = 1).encode())
        assertEquals("""{"ok":false,"error":"not_in_trash","ids":["a"]}""", TrashNotInTrashReply(ids = listOf("a")).encode())
    }

    // #1319: quota.refresh answers daemon.status's `quota` object and `from_cache`, or only `ok` for a provider without an account quota.
    @Test
    fun quota_refresh_replies_round_trip_byte_for_byte() {
        val typed = roundTrip("quota.refresh") { QuotaRefreshReply.serializer() }
        assertTrue(typed >= 4)
        assertEquals("""{"ok":true}""", QuotaRefreshReply().encode())
        assertEquals(
            """{"ok":true,"quota":{"used_bytes":1},"from_cache":false}""",
            QuotaRefreshReply(quota = IpcWire.json.parseToJsonElement("""{"used_bytes":1}"""), fromCache = false).encode(),
        )
    }

    // #1324: daemon.log_level answers every group, daemon.diag the action's outcome; both refuse plainly (unsupported with a message).
    @Test
    fun diagnostics_replies_round_trip_byte_for_byte() {
        assertTrue(roundTrip("daemon.log_level") { plainRefusal(it) ?: LogLevelReply.serializer() } >= 4)
        assertTrue(roundTrip("daemon.diag") { plainRefusal(it) ?: DiagReply.serializer() } >= 4)
        assertEquals(
            """{"ok":true,"groups":[{"group":"sync","level":"trace","configured":"info","revert_at_ms":7}]}""",
            LogLevelReply(groups = listOf(LogLevelGroupState("sync", "trace", "info", 7L))).encode(),
        )
        assertEquals("""{"ok":true,"action":"nmt","report":"r"}""", DiagReply(action = "nmt", report = "r").encode())
    }

    // #968: hydration.set_times answers the time the cloud now holds, or a plain refusal.
    @Test
    fun set_times_replies_round_trip_byte_for_byte() {
        roundTrip("hydration.set_times") { plainRefusal(it) ?: SetTimesReply.serializer() }
        assertEquals("""{"ok":true,"mtime_ms":1588748889000}""", SetTimesReply(mtimeMs = 1_588_748_889_000L).encode())
    }

    @Test
    fun scope_get_and_set_replies_round_trip_byte_for_byte() {
        roundTrip("scope.get") { plainRefusal(it) ?: ScopeGetReply.serializer() }
        val count =
            roundTrip("scope.set") {
                when {
                    plainRefusal(it) != null -> plainRefusal(it)
                    isRefusal(it) && "effect" in keys(it) -> ScopeRefusedReply.serializer()
                    isRefusal(it) -> ScopeVersionConflictReply.serializer()
                    else -> ScopeSetReply.serializer()
                }
            }
        assertTrue(count >= 8)
        val effect = ScopeEffectWire(listOf("/x"), 2, emptyList(), ScopeRemoveLocally(1, 2, 3), ScopeUnsynced(1, listOf("/y")), true)
        assertEquals(
            """{"ok":false,"error":"unsynced_in_removed_scope","effect":{"leaving":["/x"],"leaving_more":2,"entering":[],"remove_locally":{"folders":1,"placeholders":2,"offline_copies":3},"unsynced":{"count":1,"paths":["/y"]},"re_enumerate":true}}""",
            ScopeRefusedReply(effect = effect).encode(),
        )
        assertEquals("""{"ok":true,"included":[],"version":"v","excluded":[]}""", ScopeGetReply(included = emptyList(), version = "v", excluded = emptyList()).encode())
    }

    @Test
    fun history_list_replies_round_trip_byte_for_byte() {
        val count =
            roundTrip("history.list") {
                when {
                    plainRefusal(it) != null -> plainRefusal(it)
                    isRefusal(it) -> HistoryUnavailableReply.serializer()
                    else -> HistoryListReply.serializer()
                }
            }
        assertTrue(count >= 20)
        assertTrue(repliesOf("history.list").any { "\"live_keyset\":true" in it }, "a reply that echoes a non-default order is pinned")
        assertEquals(
            """{"ok":true,"rows":[],"order":{"field":"size","direction":"asc"},"live_keyset":false,"next_cursor":null,"tail_seq":0,"incomplete":false}""",
            HistoryListReply(rows = emptyList(), order = HistoryOrderWire("size", "asc"), liveKeyset = false, nextCursor = null, tailSeq = 0, incomplete = false).encode(),
        )
    }

    @Test
    fun history_retry_report_and_subscribe_replies_round_trip_byte_for_byte() {
        for (verb in listOf("history.retry", "history.report")) {
            roundTrip(verb) {
                when {
                    plainRefusal(it) != null -> plainRefusal(it)
                    isRefusal(it) -> RequestRefusalReply.serializer()
                    "accepted" in keys(it) -> HistoryRetryAcceptedReply.serializer()
                    else -> HistoryRecordedReply.serializer()
                }
            }
        }
        roundTrip("history.subscribe") { plainRefusal(it) ?: if (isRefusal(it)) HistoryUnavailableReply.serializer() else HistorySubscribedReply.serializer() }
        assertEquals("""{"ok":false,"error":"not_found","request_id":"r"}""", RequestRefusalReply(error = "not_found", requestId = "r").encode())
        assertEquals("""{"ok":false,"error":"invalid_request"}""", RequestRefusalReply(error = "invalid_request").encode())
    }

    @Test
    fun history_row_omits_the_host_members_of_an_engine_row_and_writes_the_unmeasured_ones_as_null() {
        val engine = HistoryRowWire("o", "upload", "/p", 1, null, null, null, null, null, null, "running", null, null, null, null, null)
        assertEquals(
            """{"operation_id":"o","direction":"upload","path":"/p","queued_at_ms":1,"started_at_ms":null,"finished_at_ms":null,"queue_wait_ms":null,"transfer_ms":null,"bytes_total":null,"bytes_done":null,"result":"running","error_class":null,"error_message":null,"attempts":null,"max_attempts":null,"next_try_at_ms":null}""",
            IpcWire.encode(HistoryRowWire.serializer(), engine),
        )
        val host = engine.copy(source = "windows-host", count = 3, firstPaths = listOf("/a"))
        assertTrue(IpcWire.encode(HistoryRowWire.serializer(), host).endsWith(""","source":"windows-host","count":3,"first_paths":["/a"]}"""))
    }

    @Test
    fun sign_in_replies_round_trip_byte_for_byte() {
        for (verb in listOf("auth.login", "auth.check", "auth.complete", "auth.begin")) {
            val lines = repliesOf(verb)
            lines.forEach { line ->
                val strategy: DeserializationStrategy<IpcLine> =
                    when {
                        plainRefusal(line) != null -> plainRefusal(line)!!
                        "retry_after_seconds" in keys(line) -> SignInPendingReply.serializer()
                        "handle" in keys(line) -> return@forEach // begin's provider-supplied members are not a fixed shape
                        else -> SignedInReply.serializer()
                    }
                assertEquals(line, IpcWire.json.decodeFromString(strategy, line).encode(), "round trip of $line")
            }
        }
        assertTrue(repliesOf("auth.login").any { "\"account\":" in it })
        assertEquals("""{"ok":true,"profile":"p","status":"authenticated"}""", SignedInReply(profile = "p").encode())
        assertEquals("""{"ok":true,"profile":"p","status":"pending","retry_after_seconds":5}""", SignInPendingReply(profile = "p", retryAfterSeconds = 5).encode())
    }

    @Test
    fun typed_replies_never_carry_a_raw_unicode_line_break() {
        val nel = "a\u0085b\u2028c"
        for (line in listOf(TrashRestoredReply(path = nel).encode(), ShareCreatedReply(url = nel).encode(), ErrorReply(error = "provider_error", message = nel).encode())) {
            assertTrue(line.none { it == '\u0085' || it == '\u2028' || it == '\u2029' || it == '\n' }, "one line: $line")
        }
        val row = HistoryRowWire("o", "upload", nel, 1, null, null, null, null, null, null, "running", null, nel, null, null, null)
        assertTrue(IpcWire.encode(HistoryRowWire.serializer(), row).none { it == '\u0085' || it == '\u2028' })
    }
}
