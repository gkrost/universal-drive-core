package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcAuthException
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.IpcLineClient
import org.krost.unidrive.sync.IpcLineRead
import org.krost.unidrive.sync.IpcServer
import picocli.CommandLine
import picocli.CommandLine.Command
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import java.nio.channels.ByteChannel
import java.nio.file.Files

/** Thin client for the daemon's `refresh.run` IPC verb. */
@Command(
    name = "refresh",
    description = [
        "Update state.db with remote changes via the running daemon's refresh.run RPC. " +
            "Resumes from the last sync cursor; use --reset to re-enumerate from scratch.",
    ],
    mixinStandardHelpOptions = true,
)
class RefreshCommand : Runnable, CommandLine.IExitCodeGenerator {
    private var refusedExitCode: Int = 0

    override fun getExitCode(): Int = refusedExitCode

    @ParentCommand
    lateinit var parent: Main

    @Parameters(
        index = "0",
        arity = "0..1",
        paramLabel = "<profile>",
        description = ["Profile name (alternative to the global -p option)"],
    )
    var profilePositional: String? = null

    @Option(
        names = ["--reset"],
        description = [
            "Clear state.db on the daemon and re-enumerate the full cloud tree. " +
                "Recovers from poisoned delta cursors (e.g. when the cloud was modified " +
                "while sync was offline and the cursor returned only the recent delta). " +
                "Asks first (--yes for scripts); state.db is copied aside first, as " +
                "state-before-reset-<UTC time>.db next to it.",
        ],
    )
    var reset: Boolean = false

    @Option(names = ["-y", "--yes"], description = ["With --reset: do not ask first (state.db is still copied aside)"])
    var yes: Boolean = false

    override fun run() {
        applyPositionalProfile(parent, profilePositional)
        val profile = parent.resolveCurrentProfile()
        val socketPath = IpcServer.defaultSocketPath(profile.name)

        // Check before autospawn so a declined reset does not start a daemon.
        if (reset) {
            StateReset.refusal("refresh", profile.name, yes)?.let {
                System.err.println("unidrive refresh: $it")
                refusedExitCode = 1
                return
            }
        }

        // Suppress probe stderr; locked state is reported once below with this command's prefix.
        DaemonAutospawn.ensureDaemonRunning(
            profileName = profile.name,
            configDir = parent.providerConfigDir(),
            probe = { name, socket -> DaemonAutospawn.daemonAnswers(name, socket, parent.providerConfigDir(), err = {}) },
        )
        if (!Files.exists(socketPath)) {
            System.err.println(
                "unidrive refresh: daemon for profile '${profile.name}' is not running.",
            )
            System.err.println(
                "Start it first: `unidrive -p ${profile.name} daemon run` (in another terminal).",
            )
            System.exit(1)
            return
        }

        // Backup via SQLite before refresh.run resets state.db; log to stderr so stdout stays pure JSON events.
        if (reset) {
            val backup =
                try {
                    StateReset.backup(parent.providerConfigDir().resolve("state.db"))
                } catch (e: java.io.IOException) {
                    System.err.println("unidrive refresh: state.db could not be copied aside (${e.message}); nothing was reset.")
                    refusedExitCode = 1
                    return
                }
            if (backup != null) System.err.println("unidrive refresh: state.db copied to $backup before the reset.")
        }

        try {
            val endpoint = IpcEndpoint(socketPath, parent.providerConfigDir(), profile.name)
            // Obtain presence proof before opening the connection so prompts do not hold a socket open.
            val request = CliPresence.attachIfGuarded(endpoint, refreshRunLine(reset))
            val exit =
                IpcAuthClient.connect(endpoint, IpcAuth.Scope.FULL).use { channel ->
                    runRefresh(channel, { println(it) }, { System.err.println(it) }, request, profile.name)
                }
            if (exit != 0) System.exit(exit)
        } catch (e: LifecycleError) {
            System.err.println("unidrive refresh: ${e.message}")
            System.exit(1)
        } catch (e: IpcAuthException) {
            System.err.println("unidrive refresh: ${e.message}")
            System.exit(1)
        } catch (e: java.io.IOException) {
            System.err.println("unidrive refresh: failed to communicate with daemon: ${e.message}")
            System.err.println("Daemon may have crashed. Restart with: `unidrive -p ${profile.name} daemon run`.")
            System.exit(1)
        }
    }

}


/** Runs subscribe, `refresh.run`, and streams events until `refresh.done`. Returns 0 only on ok. */
internal fun runRefresh(
    channel: ByteChannel,
    out: (String) -> Unit,
    err: (String) -> Unit,
    request: String,
    profile: String,
): Int {
    val lines = IpcLineClient(channel)

    lines.writeLine("""{"verb":"sync.subscribe"}""")
    var subscribed: String
    do {
        subscribed = (lines.readLine() as? IpcLineRead.Line)?.text ?: return daemonClosed(err)
    } while (subscribed.asJsonObjectOrNull()?.containsKey("event") == true)
    if (isVaultLocked(subscribed)) return daemonLocked(err, profile)

    lines.writeLine(request)
    val events = RefreshEvents(out, err, profile)
    while (true) {
        val line = (lines.readLine() as? IpcLineRead.Line)?.text ?: return daemonClosed(err)
        events.onLine(line)?.let { return it }
    }
}

internal fun refreshRunLine(reset: Boolean): String = if (reset) """{"verb":"refresh.run","reset":true}""" else """{"verb":"refresh.run"}"""

private class RefreshEvents(
    private val out: (String) -> Unit,
    private val err: (String) -> Unit,
    private val profile: String,
) {
    private var replied = false
    private var jobId: String? = null

    // Buffer events arriving before the reply until we know our jobId.
    private val early = ArrayList<Pair<String, kotlinx.serialization.json.JsonObject>>()

    fun onLine(line: String): Int? {
        val json = line.asJsonObjectOrNull()
        if (json != null && json.containsKey("event")) {
            if (!replied) early.add(line to json) else return accept(line, json)
            return null
        }
        if (replied) return null
        replied = true
        if (json?.isOkReply() != true) {
            if (isVaultLocked(line)) return daemonLocked(err, profile)
            err("unidrive refresh: daemon rejected refresh.run: $line")
            return 1
        }
        jobId = (json["job_id"] as? JsonPrimitive)?.content
        for ((l, j) in early) accept(l, j)?.let { return it }
        return null
    }

    private fun accept(
        line: String,
        json: kotlinx.serialization.json.JsonObject,
    ): Int? {
        val eventJob = (json["job_id"] as? JsonPrimitive)?.content
        if (eventJob != null && jobId != null && eventJob != jobId) return null
        out(line)
        if ((json["event"] as? JsonPrimitive)?.content != "refresh.done") return null
        if (json.isOkReply()) return 0
        if ((json["error"] as? JsonPrimitive)?.content == "busy") {
            err("unidrive refresh: a refresh is already running, so nothing was reset; try again when it has finished.")
        }
        return 1
    }
}

private fun isVaultLocked(line: String): Boolean = (line.asJsonObjectOrNull()?.get("error") as? JsonPrimitive)?.content == "vault_locked"

private fun daemonLocked(
    err: (String) -> Unit,
    profile: String,
): Int {
    err("unidrive refresh: ${lockedDaemonMessage(profile)}")
    return 1
}

private fun daemonClosed(err: (String) -> Unit): Int {
    err("unidrive refresh: daemon shut down before refresh completed")
    return 1
}
