package org.krost.unidrive.sync

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject

/**
 * Per-connection and per-token rate-limit windows for provider-bound READ verbs on read-scope connections.
 * Full-scope connections are exempt; see docs/dev/specs/security-workflow-plan.md (decision D2).
 */
internal object IpcReadBudget {
    const val LOCATE_IDS_PER_MINUTE = 600

    const val OPEN_READ_PER_MINUTE = 30

    const val TRASH_LIST_PER_MINUTE = 30
    const val VERSIONS_LIST_PER_MINUTE = 30

    const val WINDOW_MS = 60_000L
    private const val WINDOW_NANOS = WINDOW_MS * 1_000_000L

    private const val LOCATE = "hydration.locate"
    private const val OPEN_READ = "hydration.open_read"
    private const val TRASH_LIST = "trash.list"
    private const val VERSIONS_LIST = "versions.list"

    // Mirrored here because :app:daemon must not depend on :app:hydration (checkModuleEdges).
    private const val LOCATE_IDS_MEMBER = "remote_ids"

    data class Window(val startNanos: Long, val spent: Int)

    /** Returns null if [cost] fits within [limit], or ms to wait (at least 1). Requests with `cost <= 0` are ignored. */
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

    fun spent(
        window: Window?,
        cost: Int,
        nowNanos: Long,
    ): Window =
        if (window == null || nowNanos - window.startNanos >= WINDOW_NANOS) Window(nowNanos, cost) else window.copy(spent = window.spent + cost)

    fun locateIds(line: String): Int {
        val request = runCatching { Json.parseToJsonElement(line) as? JsonObject }.getOrNull() ?: return 0
        return (request[LOCATE_IDS_MEMBER] as? JsonArray)?.size ?: 0
    }

    /** Holds budget windows for one connection or (via synchronized [trySpend]) the shared read token. */
    class Connection(private val nanoTime: () -> Long) {
        private val lock = Any()
        private var locate: Window? = null
        private var openRead: Window? = null
        private var trashList: Window? = null
        private var versionsList: Window? = null

        /** Null if [verb] fits without spending; otherwise `retry_after_ms`. */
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
