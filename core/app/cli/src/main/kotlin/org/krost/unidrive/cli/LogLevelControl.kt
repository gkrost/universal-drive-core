package org.krost.unidrive.cli

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.LoggerContext
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import org.krost.unidrive.ipc.LogLevelGroupState
import org.slf4j.LoggerFactory

internal class LogLevelControl(
    private val scope: CoroutineScope,
    private val nowMs: () -> Long = System::currentTimeMillis,
    private val context: LoggerContext? = LoggerFactory.getILoggerFactory() as? LoggerContext,
) {
    private val engine = LogLevelPolicy.GROUPS.getValue(LogLevelPolicy.ENGINE_GROUP).single()
    private val configured: Level = context?.getLogger(engine)?.let { it.level ?: it.effectiveLevel } ?: Level.toLevel(LogLevelPolicy.DEFAULT)

    private class Timer(
        val job: Job,
        val revertAtMs: Long,
        val generation: Long,
    )

    private val timers = mutableMapOf<String, Timer>()
    private var generation = 0L

    val available: Boolean get() = context != null

    @Synchronized
    fun state(): List<LogLevelGroupState> =
        LogLevelPolicy.GROUPS.map { (group, loggers) ->
            val effective = context?.getLogger(loggers.first())?.effectiveLevel ?: configured
            LogLevelGroupState(group, effective.levelStr.lowercase(), configured.levelStr.lowercase(), timers[group]?.revertAtMs)
        }

    @Synchronized
    fun set(
        group: String,
        level: String,
        ttlMs: Long?,
    ) {
        val wanted = Level.toLevel(level.uppercase())
        cancelTimer(group)
        apply(group, wanted)
        val bound = ttlMs ?: if (LogLevelPolicy.isFinerThanInfo(level)) LogLevelPolicy.DEFAULT_TTL_MS else null
        if (bound != null) {
            val mine = ++generation
            val job =
                scope.launch {
                    delay(bound)
                    revertFromTimer(group, mine)
                }
            timers[group] = Timer(job, nowMs() + bound, mine)
        }
    }

    @Synchronized
    fun reset(group: String?) {
        (group?.let(::listOf) ?: LogLevelPolicy.GROUPS.keys).forEach { g ->
            cancelTimer(g)
            apply(g, if (g == LogLevelPolicy.ENGINE_GROUP) configured else null)
        }
    }

    @Synchronized
    private fun revertFromTimer(
        group: String,
        mine: Long,
    ) {
        if (timers[group]?.generation != mine) return
        timers.remove(group)
        apply(group, if (group == LogLevelPolicy.ENGINE_GROUP) configured else null)
    }

    private fun cancelTimer(group: String) {
        timers.remove(group)?.job?.cancel()
    }

    private fun apply(
        group: String,
        level: Level?,
    ) {
        val ctx = context ?: return
        LogLevelPolicy.GROUPS.getValue(group).forEach { ctx.getLogger(it).level = level }
    }
}
