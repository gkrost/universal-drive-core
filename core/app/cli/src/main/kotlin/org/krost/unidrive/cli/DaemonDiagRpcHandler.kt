package org.krost.unidrive.cli

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.longOrNull
import org.krost.unidrive.ipc.DiagReply
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.IpcWire
import org.krost.unidrive.ipc.LogLevelReply
import org.krost.unidrive.sync.IpcServer
import java.nio.file.Path

internal class DaemonDiagRpcHandler(
    private val levels: LogLevelControl,
    private val diagnostics: DaemonDiagnostics,
) {
    fun logLevel(json: String): String {
        val request = parse(json) ?: return error(IpcErrorTokens.InvalidRequest)
        if (!levels.available) return ErrorReply(error = IpcErrorTokens.Unsupported.token, message = "the logging backend is not logback").encode()
        val group = request.string("group")
        val action = request.string("action")
        if (action == null && "action" in request) return error(IpcErrorTokens.InvalidAction)
        val malformedGroup = group == null && "group" in request
        when (action ?: "get") {
            "get" -> Unit
            "set" -> {
                if (malformedGroup) return error(IpcErrorTokens.UnknownGroup)
                val g = group ?: return error(IpcErrorTokens.MissingGroup)
                if (g !in LogLevelPolicy.GROUPS) return error(IpcErrorTokens.UnknownGroup)
                val raw = request.string("level") ?: return error(IpcErrorTokens.MissingLevel)
                val level = LogLevelPolicy.wireLevel(raw) ?: return error(IpcErrorTokens.InvalidLevel)
                val ttl = request["ttl_ms"]
                val ttlMs = ttl?.let { (it as? JsonPrimitive)?.takeUnless { p -> p.isString }?.longOrNull }
                if (ttl != null && (ttlMs == null || ttlMs !in LogLevelPolicy.MIN_TTL_MS..LogLevelPolicy.MAX_TTL_MS)) return error(IpcErrorTokens.InvalidTtlMs)
                levels.set(g, level, ttlMs)
            }
            "reset" -> {
                if (malformedGroup || (group != null && group !in LogLevelPolicy.GROUPS)) return error(IpcErrorTokens.UnknownGroup)
                levels.reset(group)
            }
            else -> return error(IpcErrorTokens.InvalidAction)
        }
        return LogLevelReply(groups = levels.state()).encode()
    }

    fun diag(json: String): String {
        val request = parse(json) ?: return error(IpcErrorTokens.InvalidRequest)
        val action = request.string("action") ?: return error(IpcErrorTokens.MissingAction)
        val outcome =
            when (action) {
                "nmt" -> diagnostics.nativeMemory()
                "trim" -> diagnostics.trimNativeHeap()
                "jfr" -> {
                    val given = request["duration_ms"]
                    val durationMs = if (given == null) DEFAULT_JFR_MS else (given as? JsonPrimitive)?.takeUnless { it.isString }?.longOrNull
                    if (durationMs == null || durationMs !in MIN_JFR_MS..MAX_JFR_MS) return error(IpcErrorTokens.InvalidDurationMs)
                    diagnostics.startRecording(durationMs)
                }
                else -> return error(IpcErrorTokens.InvalidAction)
            }
        return when (outcome) {
            is DaemonDiagnostics.Outcome.Report -> DiagReply(action = action, report = outcome.text).encode()
            is DaemonDiagnostics.Outcome.Recording -> DiagReply(action = action, jfrPath = outcome.path.toString(), stopsAtMs = outcome.stopsAtMs).encode()
            is DaemonDiagnostics.Outcome.Unsupported -> ErrorReply(error = IpcErrorTokens.Unsupported.token, message = outcome.reason).encode()
            DaemonDiagnostics.Outcome.Busy -> error(IpcErrorTokens.Busy)
        }
    }

    private fun parse(json: String): JsonObject? = runCatching { IpcWire.json.parseToJsonElement(json) as? JsonObject }.getOrNull()

    private fun JsonObject.string(name: String): String? = (this[name] as? JsonPrimitive)?.takeIf { it.isString }?.content

    private fun error(token: IpcErrorTokens) = ErrorReply(error = token.token).encode()

    companion object {
        const val LOG_LEVEL_VERB = "daemon.log_level"
        const val DIAG_VERB = "daemon.diag"

        const val LOG_LEVEL_CAPABILITY = "daemon.log_level:v1"
        const val DIAG_CAPABILITY = "daemon.diag:v1"

        const val DEFAULT_JFR_MS = 60_000L
        const val MIN_JFR_MS = 1_000L
        const val MAX_JFR_MS = 600_000L
    }
}

internal fun registerDiagnosticsVerbs(
    server: IpcServer,
    profileDir: Path,
    serveScope: CoroutineScope,
): List<String> {
    val levels = LogLevelControl(serveScope)
    val diagnostics = JvmDaemonDiagnostics(profileDir.resolve("diag"))
    val handler = DaemonDiagRpcHandler(levels, diagnostics)
    server.registerHandler(DaemonDiagRpcHandler.LOG_LEVEL_VERB) { _, json -> handler.logLevel(json) }
    server.registerHandler(DaemonDiagRpcHandler.DIAG_VERB) { _, json -> handler.diag(json) }
    serveScope.coroutineContext[Job]?.invokeOnCompletion {
        levels.reset(null)
        diagnostics.close()
    }
    return listOf(DaemonDiagRpcHandler.LOG_LEVEL_CAPABILITY, DaemonDiagRpcHandler.DIAG_CAPABILITY)
}
