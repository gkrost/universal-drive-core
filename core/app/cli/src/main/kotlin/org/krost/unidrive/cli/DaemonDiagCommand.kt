package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.put
import org.krost.unidrive.ipc.IpcWire
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthException
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcServer
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import java.util.concurrent.Callable

@Command(
    name = "log-level",
    description = [
        "Read, set or reset the running daemon's log level per logger group (engine, daemon, sync, hydration, providers, http). " +
            "A level finer than info returns to the configured level after --minutes (default 10, at most 60). Owner-only.",
    ],
    mixinStandardHelpOptions = true,
)
class DaemonLogLevelCommand : Callable<Int> {
    @ParentCommand
    lateinit var daemonCmd: DaemonCommand

    @Parameters(index = "0", arity = "0..1", paramLabel = "<group>", description = ["The logger group to set or reset"])
    var group: String? = null

    @Parameters(index = "1", arity = "0..1", paramLabel = "<level>", description = ["error, warn, info, debug or trace"])
    var level: String? = null

    @Option(names = ["--minutes"], description = ["How long the level holds before it returns to the configured one (1-60)"])
    var minutes: Long? = null

    @Option(names = ["--reset"], description = ["Return <group>, or every group, to the configured level now"])
    var reset: Boolean = false

    @Option(names = ["--json"], description = ["Print the daemon's reply as one JSON object"])
    var json: Boolean = false

    override fun call(): Int {
        val request =
            buildJsonObject {
                put("verb", DaemonDiagRpcHandler.LOG_LEVEL_VERB)
                when {
                    reset -> put("action", "reset")
                    level != null -> put("action", "set")
                    group != null -> {
                        System.err.println("Error: give a level after the group (error, warn, info, debug, trace), or --reset")
                        return 2
                    }
                    else -> put("action", "get")
                }
                group?.let { put("group", it) }
                if (!reset) level?.let { put("level", it) }
                minutes?.let { put("ttl_ms", it * 60_000L) }
            }
        val reply = askDaemon(daemonCmd.parent, request.toString()) ?: return 1
        if (json) {
            println(reply)
            return if (okOf(reply)) 0 else 1
        }
        val obj = parseObject(reply)
        if (!okOf(reply)) return refused(obj)
        println("%-10s %-6s %-11s %s".format("GROUP", "LEVEL", "CONFIGURED", "REVERTS"))
        for (g in (obj?.get("groups") as? JsonArray).orEmpty()) {
            val o = g as? JsonObject ?: continue
            val revert = (o["revert_at_ms"] as? JsonPrimitive)?.contentOrNull?.toLongOrNull()?.let { java.time.Instant.ofEpochMilli(it).toString() } ?: "-"
            println("%-10s %-6s %-11s %s".format(o.text("group"), o.text("level"), o.text("configured"), revert))
        }
        return 0
    }
}

@Command(
    name = "diag",
    description = [
        "Run a diagnostic inside the running daemon: jfr (a flight recording into the profile folder's diag/), nmt (the " +
            "native-memory summary; needs -XX:NativeMemoryTracking=summary) or trim (return freed native heap; glibc on Linux). Owner-only.",
    ],
    mixinStandardHelpOptions = true,
)
class DaemonDiagCommand : Callable<Int> {
    @ParentCommand
    lateinit var daemonCmd: DaemonCommand

    @Parameters(index = "0", paramLabel = "<action>", description = ["jfr, nmt or trim"])
    lateinit var action: String

    @Option(names = ["--seconds"], description = ["jfr: how long the recording runs (1-600, default 60)"])
    var seconds: Long? = null

    @Option(names = ["--json"], description = ["Print the daemon's reply as one JSON object"])
    var json: Boolean = false

    override fun call(): Int {
        val request =
            buildJsonObject {
                put("verb", DaemonDiagRpcHandler.DIAG_VERB)
                put("action", action)
                seconds?.let { put("duration_ms", it * 1_000L) }
            }
        val reply = askDaemon(daemonCmd.parent, request.toString(), timeoutMs = DIAG_TIMEOUT_MS) ?: return 1
        if (json) {
            println(reply)
            return if (okOf(reply)) 0 else 1
        }
        val obj = parseObject(reply)
        if (!okOf(reply)) return refused(obj)
        val path = obj?.text("jfr_path")
        if (path != null) {
            println("Recording to $path until ${obj.text("stops_at_ms").toLongOrNull()?.let { java.time.Instant.ofEpochMilli(it) } ?: "its end"}.")
        } else {
            println(obj?.text("report").orEmpty())
        }
        return 0
    }
}

private const val DIAG_TIMEOUT_MS = 30_000L

private fun askDaemon(
    main: Main,
    line: String,
    timeoutMs: Long = DAEMON_STATUS_TIMEOUT_MS,
): String? {
    val profile = main.resolveCurrentProfile()
    val socket = IpcServer.defaultSocketPath(profile.name)
    if (profileLockHolder(main.providerConfigDir()) != ProfileLockHolder.DAEMON || !java.nio.file.Files.exists(socket)) {
        System.err.println("Error: no daemon runs for profile '${profile.name}'; start it with: unidrive -p ${profile.name} daemon run")
        return null
    }
    return try {
        when (val reply = ipcRequest(IpcEndpoint(socket, main.providerConfigDir(), profile.name), IpcAuth.Scope.FULL, line, timeoutMs)) {
            is IpcReply.Line -> reply.text
            IpcReply.Closed -> null.also { System.err.println("Error: the daemon closed the connection without a reply") }
            IpcReply.TimedOut -> null.also { System.err.println("Error: the daemon did not answer within ${timeoutMs / 1000} s") }
            IpcReply.NotWritten -> null.also { System.err.println("Error: the request could not be written to the daemon socket") }
        }
    } catch (e: IpcAuthException) {
        System.err.println("Error: daemon IPC authentication failed: ${e.message}")
        null
    } catch (e: java.io.IOException) {
        System.err.println("Error: daemon socket unreachable: ${e.message}")
        null
    }
}

private fun parseObject(reply: String): JsonObject? = runCatching { IpcWire.json.parseToJsonElement(reply) as? JsonObject }.getOrNull()

private fun okOf(reply: String): Boolean = parseObject(reply)?.get("ok")?.toString() == "true"

private fun JsonObject.text(name: String): String = (this[name] as? JsonPrimitive)?.contentOrNull ?: "-"

private fun refused(obj: JsonObject?): Int {
    val token = obj?.text("error") ?: "no reply"
    val message = obj?.get("message")?.let { (it as? JsonPrimitive)?.contentOrNull }
    val hint = if (token == "unknown_verb") " (the daemon is older than IPC contract level 39; restart it on this engine)" else ""
    System.err.println("Error: $token${message?.let { ": $it" } ?: ""}$hint")
    return 1
}
