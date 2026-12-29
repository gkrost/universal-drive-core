package org.krost.unidrive.sync

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * The read scope's provider budget (gkrost/unidrive-cli#1119) at the gate ([IpcAuth.Session.gate]), over a real socket:
 * a read-scope client past its budget is refused `rate_limited` with `retry_after_ms`, a full-scope client is never
 * counted, the budget is per connection **and per token** (a reconnect shares the token's windows; a restarted daemon
 * has a new token and a fresh budget), and every other verb is answered exactly as before. The requests here are the
 * real wire lines (a locate names `remote_ids`, as the handler reads it). The windows themselves are unit-tested in
 * [IpcReadBudgetTest]; the corpus pins the refusal's line (auth/read-budget.ndjson).
 */
class IpcReadBudgetGateTest {
    private lateinit var dir: Path
    private lateinit var profileDir: Path
    private lateinit var socketPath: Path
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val servers = CopyOnWriteArrayList<IpcServer>()

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("ipc-read-budget")
        profileDir = Files.createDirectories(dir.resolve("p"))
        socketPath = dir.resolve("d.sock")
    }

    @AfterTest
    fun tearDown() {
        servers.forEach { runCatching { it.close() } }
        scope.cancel()
        dir.toFile().deleteRecursively()
    }

    private val endpoint get() = IpcEndpoint(socketPath, profileDir, "p1")

    private fun startServer() {
        IpcAuth.issue(profileDir, "p1", "test-engine")
        val auth =
            IpcAuth(
                "p1",
                IpcAuth.readToken(IpcAuth.tokenFile(profileDir, IpcAuth.Scope.FULL)),
                IpcAuth.readToken(IpcAuth.tokenFile(profileDir, IpcAuth.Scope.READ)),
                "test-engine",
            )
        val server = IpcServer(socketPath, auth = auth)
        server.registerHandler("hydration.locate") { _, _ -> """{"ok":true,"rows":[]}""" }
        server.registerHandler("hydration.open_read") { _, _ -> """{"ok":true,"served":true}""" }
        server.registerHandler("trash.list") { _, _ -> """{"ok":true,"items":[],"total":0}""" }
        server.registerHandler("scope.get") { _, _ -> """{"ok":true,"scope":{"included":[]}}""" }
        server.registerHandler("hydration.list") { _, _ -> """{"ok":true,"entries":[]}""" }
        server.start(scope)
        servers.add(server)
    }

    // A restart of the same profile: new tokens (a fresh read token is a fresh per-token budget), same socket path.
    private fun restartServer() {
        servers.removeAt(0).close()
        startServer()
    }

    private fun SocketChannel.send(line: String) {
        val b = ByteBuffer.wrap((line + "\n").toByteArray(Charsets.UTF_8))
        while (b.hasRemaining()) write(b)
    }

    private fun SocketChannel.line(timeoutMs: Long = 5_000): String {
        val out = java.io.ByteArrayOutputStream()
        val deadline = System.currentTimeMillis() + timeoutMs
        val one = ByteBuffer.allocate(1)
        while (System.currentTimeMillis() < deadline) {
            one.clear()
            when (read(one)) {
                -1 -> error("the server closed the connection")
                0 -> Thread.sleep(2)
                else -> {
                    if (one.get(0) == '\n'.code.toByte()) return out.toString(Charsets.UTF_8)
                    out.write(one.get(0).toInt())
                }
            }
        }
        error("no reply within ${timeoutMs}ms; got so far: $out")
    }

    private fun SocketChannel.ask(line: String): String = send(line).let { line() }

    private fun obj(s: String): JsonObject = Json.parseToJsonElement(s).jsonObject

    private fun errorOf(reply: String): String = obj(reply).getValue("error").jsonPrimitive.content

    private fun retryAfterMsOf(reply: String): Long = obj(reply).getValue("retry_after_ms").jsonPrimitive.content.toLong()

    private fun reader(): SocketChannel =
        IpcAuthClient.connect(endpoint, IpcAuth.Scope.READ).also { it.configureBlocking(false) }

    private fun writer(): SocketChannel =
        IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL).also { it.configureBlocking(false) }

    private val openRead = """{"verb":"hydration.open_read","path":"/a.txt"}"""

    private val trashList = """{"verb":"trash.list","limit":10}"""

    // The real locate request line: the ids ride in `remote_ids`, as HydrationIpcHandler.locateReply reads them
    // (request.strings("remote_ids")) and the corpus fixture hydration.locate.ndjson spells them.
    private fun locate(ids: Int) = """{"verb":"hydration.locate","remote_ids":[${(1..ids).joinToString(",") { "\"r-$it\"" }}]}"""

    // Invariant: policy off (no presence set here) and the budget leave every other verb untouched — the verbs the
    // budget does not count are answered by their handlers as before, however often they are asked, and a refusal of
    // the counted verbs never changes another verb's answer.
    @Test
    fun policy_off_and_the_budget_leave_every_other_verb_untouched() {
        startServer()
        reader().use { ch ->
            repeat(IpcReadBudget.OPEN_READ_PER_MINUTE + 10) {
                assertEquals("""{"ok":true,"entries":[]}""", ch.ask("""{"verb":"hydration.list","prefix":"/"}"""))
                assertEquals("""{"ok":true,"scope":{"included":[]}}""", ch.ask("""{"verb":"scope.get"}"""))
            }
            // Spend the open_read budget: the untouched verbs still answer as before, and never rate_limited.
            repeat(IpcReadBudget.OPEN_READ_PER_MINUTE) { assertEquals("""{"ok":true,"served":true}""", ch.ask(openRead)) }
            assertEquals("rate_limited", errorOf(ch.ask(openRead)))
            assertEquals("""{"ok":true,"entries":[]}""", ch.ask("""{"verb":"hydration.list","prefix":"/"}"""))
            assertEquals("""{"ok":true,"scope":{"included":[]}}""", ch.ask("""{"verb":"scope.get"}"""))
        }
    }

    // Invariant: the budget counts the real wire — a locate of 600 remote_ids (the member the handler reads) is served.
    @Test
    fun a_locate_of_600_remote_ids_is_served() {
        startServer()
        reader().use { ch ->
            assertEquals("""{"ok":true,"rows":[]}""", ch.ask(locate(600)), "the budget-sized request is served")
        }
    }

    // Invariant: the budget counts the real wire — a single locate whose 601 remote_ids alone exceed the budget is
    // refused at the gate with the whole window to wait, before any handler runs.
    @Test
    fun a_locate_of_601_remote_ids_is_refused_with_rate_limited() {
        startServer()
        reader().use { ch ->
            val refused = ch.ask(locate(601))
            assertEquals("rate_limited", errorOf(refused))
            assertEquals(IpcReadBudget.WINDOW_MS, retryAfterMsOf(refused), "a fresh window answers the whole window")
            assertEquals("""{"ok":true,"entries":[]}""", ch.ask("""{"verb":"hydration.list","prefix":"/"}"""))
        }
    }

    // Invariant: a read-scope client past the locate budget is refused rate_limited with a retry_after_ms, and the
    // connection stays open and authenticated (a retry within the remaining budget still reaches its handler).
    @Test
    fun a_read_scope_client_past_the_locate_budget_is_refused_with_rate_limited() {
        startServer()
        reader().use { ch ->
            assertEquals("""{"ok":true,"rows":[]}""", ch.ask(locate(600)), "the budget-sized request is served")
            val refused = ch.ask(locate(1))
            assertEquals("rate_limited", errorOf(refused))
            assertTrue(retryAfterMsOf(refused) in 1L..IpcReadBudget.WINDOW_MS, "retry_after_ms is the window's remainder")
            // The refusal is a reply, not a close: the connection is still served within the remaining budget.
            assertEquals("""{"ok":true,"entries":[]}""", ch.ask("""{"verb":"hydration.list","prefix":"/"}"""))
        }
    }

    // Invariant: a read-scope client past the open_read budget is refused rate_limited on the 31st download.
    @Test
    fun a_read_scope_client_past_the_open_read_budget_is_refused() {
        startServer()
        reader().use { ch ->
            repeat(IpcReadBudget.OPEN_READ_PER_MINUTE) {
                assertEquals("""{"ok":true,"served":true}""", ch.ask(openRead))
            }
            val refused = ch.ask(openRead)
            assertEquals("rate_limited", errorOf(refused))
            assertTrue(retryAfterMsOf(refused) in 1L..IpcReadBudget.WINDOW_MS, "retry_after_ms is the window's remainder")
        }
    }

    // Invariant: trash.list is provider-bound (a request lists the provider's whole trash and resolves its folders,
    // whatever `limit` says), so a read-scope client past its budget is refused like the other counted verbs.
    @Test
    fun a_read_scope_client_past_the_trash_list_budget_is_refused() {
        startServer()
        reader().use { ch ->
            repeat(IpcReadBudget.TRASH_LIST_PER_MINUTE) {
                assertEquals("""{"ok":true,"items":[],"total":0}""", ch.ask(trashList))
            }
            val refused = ch.ask(trashList)
            assertEquals("rate_limited", errorOf(refused))
            assertTrue(retryAfterMsOf(refused) in 1L..IpcReadBudget.WINDOW_MS, "retry_after_ms is the window's remainder")
            assertEquals("""{"ok":true,"entries":[]}""", ch.ask("""{"verb":"hydration.list","prefix":"/"}"""))
        }
    }

    // Invariant: a full-scope client is not affected — the mount's own locate, open_read and trash.list calls are
    // never counted, however many a minute.
    @Test
    fun a_full_scope_client_is_not_affected() {
        startServer()
        writer().use { ch ->
            assertEquals("""{"ok":true,"rows":[]}""", ch.ask(locate(601)), "a single request past the read budget is served")
            repeat(IpcReadBudget.OPEN_READ_PER_MINUTE + 10) {
                assertEquals("""{"ok":true,"served":true}""", ch.ask(openRead))
            }
            repeat(IpcReadBudget.TRASH_LIST_PER_MINUTE + 10) {
                assertEquals("""{"ok":true,"items":[],"total":0}""", ch.ask(trashList))
            }
            assertEquals("""{"ok":true,"rows":[]}""", ch.ask(locate(600)), "still served after what would refuse a read client")
        }
    }

    // Invariant: the budget is per connection — each connection carries its own windows beside the token's, and a
    // refusal never corrupts another connection. With the per-token layer (decision D2) two connections of one read
    // token share the token's window, so the wire-visible bound for the counted verbs is the token's (its own test
    // above); what this pins is that the refusal leaves both connections open and independent, and every verb the
    // budget does not count stays served on both. (IpcReadBudgetTest.the_budget_is_per_connection pins the
    // connection windows' isolation at the unit level; this class's red check of the first commit — the windows
    // moved to one shared field — ran against that commit.)
    @Test
    fun the_budget_is_per_connection() {
        startServer()
        reader().use { first ->
            reader().use { second ->
                repeat(IpcReadBudget.OPEN_READ_PER_MINUTE) {
                    assertEquals("""{"ok":true,"served":true}""", first.ask(openRead))
                }
                assertEquals("rate_limited", errorOf(first.ask(openRead)))
                assertEquals("rate_limited", errorOf(second.ask(openRead)), "the read token's shared window is spent")
                assertEquals("""{"ok":true,"entries":[]}""", first.ask("""{"verb":"hydration.list","prefix":"/"}"""))
                assertEquals("""{"ok":true,"entries":[]}""", second.ask("""{"verb":"hydration.list","prefix":"/"}"""))
                assertEquals("""{"ok":true,"scope":{"included":[]}}""", second.ask("""{"verb":"scope.get"}"""))
            }
        }
    }

    // Invariant: the budget is per token — the windows of the read token survive a reconnect, so dropping the socket
    // and re-handshaking buys no fresh budget (counting per connection only, the red mutation, serves the second
    // connection's first download here).
    @Test
    fun the_budget_is_per_token_across_reconnects() {
        startServer()
        reader().use { first ->
            repeat(IpcReadBudget.OPEN_READ_PER_MINUTE) {
                assertEquals("""{"ok":true,"served":true}""", first.ask(openRead))
            }
            assertEquals("rate_limited", errorOf(first.ask(openRead)))
        }
        // A new connection, the same daemon, the same read token: the token's window still holds the spend.
        reader().use { second ->
            val refused = second.ask(openRead)
            assertEquals("rate_limited", errorOf(refused), "the reconnect shares the read token's windows")
            assertTrue(retryAfterMsOf(refused) in 1L..IpcReadBudget.WINDOW_MS)
            assertEquals("""{"ok":true,"entries":[]}""", second.ask("""{"verb":"hydration.list","prefix":"/"}"""))
        }
    }

    // Invariant: two tokens do not share a budget — the per-token windows belong to the daemon's read token, and a
    // restarted daemon has a new one (IpcAuth.issue writes new tokens), so the second token starts with an empty
    // window however much the first spent. A holder shared daemon-independently (a global) fails this.
    @Test
    fun two_tokens_do_not_share_a_budget() {
        startServer()
        reader().use { first ->
            repeat(IpcReadBudget.OPEN_READ_PER_MINUTE) {
                assertEquals("""{"ok":true,"served":true}""", first.ask(openRead))
            }
            assertEquals("rate_limited", errorOf(first.ask(openRead)))
        }
        restartServer() // new tokens, new daemon process state — the review's `two_tokens_do_not_share_a_budget`
        reader().use { second ->
            assertEquals(
                """{"ok":true,"served":true}""",
                second.ask(openRead),
                "the new read token's budget is fresh",
            )
        }
    }

    // Invariant: scope.get keeps its ten seconds — the budget never counts it (the 10 s listing cache is the
    // handler's, unchanged), so a read client that asks the scope repeatedly is served as before.
    @Test
    fun scope_get_keeps_its_ten_seconds() {
        startServer()
        reader().use { ch ->
            repeat(2 * IpcReadBudget.OPEN_READ_PER_MINUTE + 1) {
                assertEquals("""{"ok":true,"scope":{"included":[]}}""", ch.ask("""{"verb":"scope.get"}"""))
            }
        }
    }
}
