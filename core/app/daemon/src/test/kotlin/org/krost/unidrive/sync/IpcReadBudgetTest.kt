package org.krost.unidrive.sync

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * The read scope's provider budget ([IpcReadBudget]) over a fake clock: the window rule, what a request costs, and the
 * isolation of the holders. The requests are the real wire lines — a locate names `remote_ids`, as the handler reads
 * it. The gate's behaviour over a socket is [IpcReadBudgetGateTest]'s; there the windows are held per connection and
 * per read token (decision D2), and one holder here stands for either.
 */
class IpcReadBudgetTest {
    private var nowNanos = 1_000_000_000L

    private fun connection() = IpcReadBudget.Connection { nowNanos }

    private fun advanceMs(ms: Long) {
        nowNanos += ms * 1_000_000L
    }

    private fun locate(ids: Int) = """{"verb":"hydration.locate","remote_ids":[${(1..ids).joinToString(",") { "\"r-$it\"" }}]}"""

    private val openRead = """{"verb":"hydration.open_read","path":"/a.txt"}"""

    private val trashList = """{"verb":"trash.list","limit":10}"""

    // The gate's pass path: check, and spend when it fits (the refusal path checks without spending).
    private fun IpcReadBudget.Connection.passes(verb: String?, line: String): Boolean {
        val wait = trySpend(verb, line)
        check(wait == null) { "expected $verb to fit, got a wait of $wait" }
        return true
    }

    // Invariant: while the budget is not past, every verb is answered exactly as before it — the three counted verbs
    // within their budget go on, and no other verb is ever counted (policy off and the budget leave every other verb
    // untouched is the gate-level form of this, IpcReadBudgetGateTest).
    @Test
    fun within_the_budget_every_verb_goes_on_exactly_as_before() {
        val connection = connection()
        assertTrue(connection.passes("hydration.open_read", openRead))
        assertTrue(connection.passes("hydration.locate", locate(600)), "a window holds exactly the locate budget")
        assertTrue(connection.passes("trash.list", trashList))
        repeat(IpcReadBudget.OPEN_READ_PER_MINUTE - 1) {
            assertTrue(connection.passes("hydration.open_read", openRead))
        }
        val untouched =
            listOf("daemon.status", "hydration.list", "scope.get", "hydration.subscribe", "metrics.query", "history.list", "hydration.unlink")
        for (verb in untouched) {
            repeat(IpcReadBudget.OPEN_READ_PER_MINUTE + 10) {
                assertEquals(null, connection.check(verb, """{"verb":"$verb"}"""), "$verb is never budget-counted")
            }
        }
        assertEquals(null, connection.check(null, """{"no":"verb"}"""))
    }

    // Invariant: the budget counts the ids a locate names — the real wire member, `remote_ids` — so a window past the
    // 600 refuses the next id, and after the window restarts the same request fits again.
    @Test
    fun a_read_scope_client_past_the_locate_budget_is_refused_with_rate_limited() {
        val connection = connection()
        assertTrue(connection.passes("hydration.locate", locate(600)))
        advanceMs(1_000)
        val wait = connection.check("hydration.locate", locate(1))
        assertTrue(wait != null && wait in 1L..IpcReadBudget.WINDOW_MS, "past the id budget the next locate waits, got $wait")
        advanceMs(IpcReadBudget.WINDOW_MS + 1_000)
        assertEquals(null, connection.check("hydration.locate", locate(600)), "the restarted window fits the budget again")
    }

    // Invariant: a single request whose remote ids alone exceed the budget can never fit a window; it is refused with
    // the whole window to wait (the line the corpus pins, auth/read-budget.ndjson), and the refusal spends nothing.
    @Test
    fun a_locate_past_the_budget_in_one_request_waits_a_whole_window() {
        val connection = connection()
        assertEquals(IpcReadBudget.WINDOW_MS, connection.check("hydration.locate", locate(601)))
        assertEquals(null, connection.check("hydration.locate", locate(600)), "nothing was spent on the refusal")
        connection.passes("hydration.locate", locate(600))
        val wait = connection.check("hydration.locate", locate(601))
        assertTrue(wait != null && wait in 1L..IpcReadBudget.WINDOW_MS, "a 601-id locate never fits again, got $wait")
    }

    // Invariant: each open_read costs one of the window's 30; the 31st waits, and the restarted window serves again.
    @Test
    fun a_read_scope_client_past_the_open_read_budget_is_refused() {
        val connection = connection()
        repeat(IpcReadBudget.OPEN_READ_PER_MINUTE) {
            assertTrue(connection.passes("hydration.open_read", openRead))
        }
        val wait = connection.check("hydration.open_read", openRead)
        assertTrue(wait != null && wait in 1L..IpcReadBudget.WINDOW_MS, "past the download budget the next open_read waits, got $wait")
        advanceMs(IpcReadBudget.WINDOW_MS + 1)
        assertEquals(null, connection.check("hydration.open_read", openRead))
    }

    // Invariant: trash.list is provider-bound (the whole trash, listed and resolved per request), so each request
    // costs one of the window's 30 — this slice's conservative default, not the owner's; the 31st waits.
    @Test
    fun a_read_scope_client_past_the_trash_list_budget_is_refused() {
        val connection = connection()
        repeat(IpcReadBudget.TRASH_LIST_PER_MINUTE) {
            assertTrue(connection.passes("trash.list", trashList))
        }
        val wait = connection.check("trash.list", trashList)
        assertTrue(wait != null && wait in 1L..IpcReadBudget.WINDOW_MS, "past the listing budget the next trash.list waits, got $wait")
        advanceMs(IpcReadBudget.WINDOW_MS + 1)
        assertEquals(null, connection.check("trash.list", trashList))
    }

    // #850: versions.list asks the provider per request; it has a window of its own, beside trash.list's.
    @Test
    fun a_read_scope_client_past_the_versions_list_budget_is_refused() {
        val connection = connection()
        val versionsList = """{"verb":"versions.list","path":"/a.txt"}"""
        repeat(IpcReadBudget.VERSIONS_LIST_PER_MINUTE) {
            assertTrue(connection.passes("versions.list", versionsList))
        }
        val wait = connection.check("versions.list", versionsList)
        assertTrue(wait != null && wait in 1L..IpcReadBudget.WINDOW_MS, "past the budget the next versions.list waits, got $wait")
        assertEquals(null, connection.check("trash.list", trashList), "trash.list keeps its own window")
        advanceMs(IpcReadBudget.WINDOW_MS + 1)
        assertEquals(null, connection.check("versions.list", versionsList))
    }

    // Invariant: the refusal says when the budget takes the verb again — the remainder of the spent window, so waiting
    // the named milliseconds is enough.
    @Test
    fun retry_after_ms_is_the_rest_of_the_spent_window() {
        val connection = connection()
        assertTrue(connection.passes("hydration.open_read", openRead))
        repeat(IpcReadBudget.OPEN_READ_PER_MINUTE - 1) {
            assertTrue(connection.passes("hydration.open_read", openRead))
        }
        advanceMs(30_000)
        assertEquals(
            30_000L,
            connection.check("hydration.open_read", openRead),
            "30 s into a 60 s window the wait is the other 30 s",
        )
        advanceMs(29_999)
        assertEquals(1L, connection.check("hydration.open_read", openRead))
        advanceMs(1)
        assertEquals(null, connection.check("hydration.open_read", openRead))
    }

    // Invariant: the budget is per connection — one connection's holder cannot spend another's, and the per-daemon
    // count (the first commit's red mutation) would refuse the second holder's first request here. The per-token
    // holder is deliberately one shared holder for all of a token's connections (its own invariant,
    // IpcReadBudgetGateTest.the_budget_is_per_token_across_reconnects).
    @Test
    fun the_budget_is_per_connection() {
        val first = connection()
        val second = connection()
        repeat(IpcReadBudget.OPEN_READ_PER_MINUTE + 1) {
            first.trySpend("hydration.open_read", openRead)
        }
        assertEquals(null, second.check("hydration.open_read", openRead))
        assertTrue(first.passes("hydration.locate", locate(600)))
        assertEquals(null, second.check("hydration.locate", locate(600)))
        assertTrue(first.check("hydration.locate", locate(1)) != null, "the first holder's own window stays past")
    }

    // Invariant: a locate the request line cannot read as a remote_ids array costs nothing — the handler refuses it
    // (missing_remote_ids), never the budget.
    @Test
    fun a_locate_without_remote_ids_is_not_counted() {
        val connection = connection()
        repeat(10) {
            assertEquals(null, connection.trySpend("hydration.locate", """{"verb":"hydration.locate"}"""))
            assertEquals(null, connection.trySpend("hydration.locate", """{"verb":"hydration.locate","remote_ids":"r-1"}"""))
            assertEquals(null, connection.trySpend("hydration.locate", """{"verb":"hydration.locate","remote_ids":[]}"""))
            assertEquals(null, connection.trySpend("hydration.locate", """{"verb":"hydration.locate","ids":["r-1","r-2"]}"""))
            assertEquals(null, connection.trySpend("hydration.locate", "not json"))
        }
        assertEquals(null, connection.check("hydration.locate", locate(600)), "nothing was spent on the refusals")
    }
}
