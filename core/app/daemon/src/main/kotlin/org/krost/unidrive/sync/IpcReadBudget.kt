package org.krost.unidrive.sync

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject

/**
 * gkrost/unidrive-cli#1119: the read scope's provider budget. Four READ verbs make the daemon call the provider with
 * the profile's credentials on a client's say-so: `hydration.locate` (every remote id of a request is a provider call,
 * up to 5,000 of them), `hydration.open_read` (a download into the cache), `trash.list` (a request lists the provider's
 * whole trash and resolves its folders, whatever its `limit` says) and `scope.get {list_excluded:true}` — the last
 * already bounded by its handler to one root listing per 10 s, and never counted here. `quota.refresh` (#1319) is bounded the
 * same way, by its monitor's floor (one fetch per 30 s for the whole daemon), and is not counted either. A read scope past its budget is
 * refused `rate_limited` with the `retry_after_ms` it should wait; a full-scope connection (the mount, `daemon stop`)
 * is never counted. The windows are held twice (decision D2, per connection and per token): once on the connection,
 * once on the daemon's read token — so a client that drops the socket and re-handshakes buys no fresh budget, and the
 * read token's total spend stays bounded, however many connections it fans out over. A restarted daemon has a new
 * token and a fresh budget. One client over its budget cannot spend another token's, as with the slots of
 * [IpcClientSlots].
 *
 * The numbers are decision D2 of docs/dev/specs/security-workflow-plan.md as the plan words it, and wait for the
 * owner's recorded decision: about 600 `locate` ids and 30 `open_read` a minute, beside the 10 s of `scope.get`. The
 * `trash.list` number has no plan default; 30 is this slice's conservative choice, not the owner's. Pure functions
 * over an injected clock, so the windows are testable without a socket.
 */
internal object IpcReadBudget {
    /** `locate` remote ids one window may spend; one id is one provider call. */
    const val LOCATE_IDS_PER_MINUTE = 600

    /** `open_read` downloads one window may spend. */
    const val OPEN_READ_PER_MINUTE = 30

    /** `trash.list` listings one window may spend (this slice's conservative default, not the owner's decision). */
    const val TRASH_LIST_PER_MINUTE = 30
    const val VERSIONS_LIST_PER_MINUTE = 30

    /** The spend window; a counter older than this restarts empty. */
    const val WINDOW_MS = 60_000L
    private const val WINDOW_NANOS = WINDOW_MS * 1_000_000L

    private const val LOCATE = "hydration.locate"
    private const val OPEN_READ = "hydration.open_read"
    private const val TRASH_LIST = "trash.list"
    private const val VERSIONS_LIST = "versions.list"

    // The wire member of a locate's ids: HydrationIpcHandler.locateReply reads request.strings("remote_ids") and the
    // corpus fixture hydration.locate.ndjson spells it (ipc-write-protocol.md: members besides remote_ids are
    // ignored). :app:daemon must not depend on :app:hydration (checkModuleEdges), so the name lives here once, and the
    // corpus row auth/read-budget.ndjson pins the real shape end to end.
    private const val LOCATE_IDS_MEMBER = "remote_ids"

    /** One counter: when its window opened (nanos of the injected clock) and what the window has spent. */
    data class Window(val startNanos: Long, val spent: Int)

    /**
     * Null while a request of [cost] fits [limit] beside what [window] has spent at [nowNanos]; otherwise the
     * milliseconds (at least 1) until it fits again. A request whose cost alone exceeds [limit] never fits and waits a
     * whole window ([WINDOW_MS], the same line a fresh window answers with, so a client can pin it); `cost <= 0` never
     * counts — a `locate` without remote ids reaches its own refusal, not the budget's.
     */
    fun over(
        window: Window?,
        limit: Int,
        cost: Int,
        nowNanos: Long,
    ): Long? {
        if (cost <= 0) return null
        val fresh = window == null || nowNanos - window.startNanos >= WINDOW_NANOS
        if (fresh) return if (cost > limit) WINDOW_MS else null
        if (window.spent + cost > limit) return (WINDOW_MS - (nowNanos - window.startNanos) / 1_000_000L).coerceAtLeast(1L)
        return null
    }

    /** [window] after spending [cost] at [nowNanos]: a window older than [WINDOW_MS] restarts, otherwise the spend adds. */
    fun spent(
        window: Window?,
        cost: Int,
        nowNanos: Long,
    ): Window =
        if (window == null || nowNanos - window.startNanos >= WINDOW_NANOS) Window(nowNanos, cost) else window.copy(spent = window.spent + cost)

    /** The number of remote ids the `hydration.locate` request [line] names; 0 when it carries no array (the handler refuses it instead). */
    fun locateIds(line: String): Int {
        val request = runCatching { Json.parseToJsonElement(line) as? JsonObject }.getOrNull() ?: return 0
        return (request[LOCATE_IDS_MEMBER] as? JsonArray)?.size ?: 0
    }

    /**
     * One holder of the three counters. [IpcAuth.Session] holds one per connection, and [IpcAuth] holds one for the
     * daemon's read token — the per-token layer every connection that authenticated with that token spends,
     * reconnects included. The connection's holder is written by its session's reader thread alone; the token's is
     * shared by several readers, so [trySpend] checks and spends under this holder's lock.
     */
    class Connection(private val nanoTime: () -> Long) {
        private val lock = Any()
        private var locate: Window? = null
        private var openRead: Window? = null
        private var trashList: Window? = null
        private var versionsList: Window? = null

        /**
         * Null while [verb] fits this holder's windows — nothing is spent yet; otherwise the milliseconds until it
         * fits again (`retry_after_ms`). Only the provider-bound read verbs count: [LOCATE] with the remote ids
         * the [line] names, [OPEN_READ], [TRASH_LIST] and [VERSIONS_LIST] one per request. Every other verb is answered exactly as
         * before the budget.
         */
        fun check(
            verb: String?,
            line: String,
        ): Long? {
            val now = nanoTime()
            return when (verb) {
                LOCATE -> {
                    val cost = locateIds(line)
                    if (cost <= 0) null else over(locate, LOCATE_IDS_PER_MINUTE, cost, now)
                }
                OPEN_READ -> over(openRead, OPEN_READ_PER_MINUTE, 1, now)
                TRASH_LIST -> over(trashList, TRASH_LIST_PER_MINUTE, 1, now)
                VERSIONS_LIST -> over(versionsList, VERSIONS_LIST_PER_MINUTE, 1, now)
                else -> null
            }
        }

        /** Spends [verb] on this holder's windows; the caller has seen [check] answer null for the same request. */
        fun spend(
            verb: String?,
            line: String,
        ) {
            val now = nanoTime()
            when (verb) {
                LOCATE -> {
                    val cost = locateIds(line)
                    if (cost > 0) locate = spent(locate, cost, now)
                }
                OPEN_READ -> openRead = spent(openRead, 1, now)
                TRASH_LIST -> trashList = spent(trashList, 1, now)
                VERSIONS_LIST -> versionsList = spent(versionsList, 1, now)
                else -> {}
            }
        }

        /** [check] and [spend] in one step under this holder's lock: null = fits and is spent, otherwise the wait. */
        fun trySpend(
            verb: String?,
            line: String,
        ): Long? =
            synchronized(lock) {
                val wait = check(verb, line)
                if (wait == null) spend(verb, line)
                wait
            }
    }
}
