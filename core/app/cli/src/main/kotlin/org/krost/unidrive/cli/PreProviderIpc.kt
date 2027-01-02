package org.krost.unidrive.cli

import java.nio.file.Files
import java.nio.file.Path
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import org.krost.unidrive.io.ndjsonString
import org.krost.unidrive.ipc.OkReply
import org.krost.unidrive.sync.ConfigValueException
import org.krost.unidrive.sync.GuessBackoff
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.PresencePolicy
import org.krost.unidrive.sync.PresenceProofs
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.RawGeneral
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.telemetry.TransferHistory
import org.slf4j.LoggerFactory

internal class PreProviderIpc(
    val server: IpcServer,
    val serveJob: Job,
    val serveScope: CoroutineScope,
    val vaultRpc: VaultRpcHandler,
    val hydrationLink: DaemonHydrationLink,
    var transferHistory: TransferHistory?,
    var historyRpc: HistoryRpcHandler?,
    val socketBoundEarly: Boolean,
    val shutDownWhileLocked: Boolean,
) {
    lateinit var presence: PresenceProofs
}

internal fun presenceSettings(
    main: Main,
    profile: ProfileInfo,
): PresenceSettings =
    try {
        PresenceSettings.of(main.rawGeneral(), profile.rawProvider, profile.name)
    } catch (e: ConfigValueException) {
        System.err.println("Error: ${e.message}")
        kotlin.system.exitProcess(main.MODE_REFUSAL_EXIT)
    }

internal class PresenceSettings(
    val policy: PresencePolicy = PresencePolicy.OFF,
    val nonces: () -> ByteArray = { IpcAuth.randomBytes(PresenceProofs.NONCE_BYTES) },
    val nowNanos: () -> Long = System::nanoTime,
) {
    companion object {
        fun of(
            general: RawGeneral,
            provider: RawProvider? = null,
            profile: String = "",
        ): PresenceSettings = PresenceSettings(PresencePolicy.effective(general.require_presence, provider?.require_presence, profile))
    }
}

private val preProviderLog = LoggerFactory.getLogger(DaemonRuntime::class.java)

// Documented verbs answer vault_locked while locked (logged once per verb); unknown verbs stay unknown_verb.
private fun lockedPhaseReply(): (String) -> String? {
    val refused = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()
    return { verb ->
        if (verb in IpcAuth.VERB_CLASSES) {
            if (refused.add(verb)) preProviderLog.info("IPC: verb '{}' refused by the phase gate (repeats of this verb are not logged)", verb)
            VaultRpcHandler.VAULT_LOCKED
        } else {
            null
        }
    }
}

internal class PreProviderHooks(
    val registerIpcServer: (IpcServer) -> Unit,
    val statusHandler: () -> (suspend () -> String)?,
    val startedAtMs: () -> Long,
    val setStartedAtMs: (Long) -> Unit,
    val close: () -> Unit,
    val awaitShutdown: suspend () -> Unit,
    val noteShutdownRequester: (String?) -> Unit,
)

internal suspend fun servePreProviderIpc(
    ipcTokenDir: Path,
    profileName: String,
    socketPath: Path,
    profileMode: ProfileMode,
    vault: DaemonVault?,
    presenceSettings: PresenceSettings,
    hooks: PreProviderHooks,
): PreProviderIpc {
    val ipcAuth = IpcAuth.issueOrReport(ipcTokenDir, profileName, BuildInfo.versionString())
    // Shared wrong-passphrase backoff for vault and presence verbs.
    val guessBackoff = GuessBackoff()
    val presence =
        PresenceProofs(
            ipcTokenDir.resolve(PresenceProofs.ANCHOR_FILE), profileName, presenceSettings.policy,
            vault?.passphraseMatches, presenceSettings.nonces, presenceSettings.nowNanos, backoff = guessBackoff,
        )
    ipcAuth.presence = presence

    Files.createDirectories(socketPath.parent)
    val server = IpcServer(socketPath, auth = ipcAuth)
    hooks.registerIpcServer(server)

    // Dedicated SupervisorJob so close() returns promptly without waiting on infinite child flows.
    val serveJob = SupervisorJob()
    val serveScope = serveScopeOf(kotlin.coroutines.coroutineContext, serveJob)
    val hydrationLink = DaemonHydrationLink()
    var transferHistory: TransferHistory? = null
    var historyRpc: HistoryRpcHandler? = null
    if (CoroutineDebug.enabled()) {
        CoroutineDebug.install()
        CoroutineDebug.watchForDumpRequests(ipcTokenDir, serveScope)
    }

    val vaultRpc = VaultRpcHandler(vault, backoff = guessBackoff)
    server.registerHandler("daemon.status") { _, _ ->
        hooks.statusHandler()?.invoke()
            ?: lockedDaemonStatusJson(
                modeJson = ndjsonString(profileMode.wireName),
                capabilitiesJson = presence.withCapability(lockedCapabilitiesJson(profileMode)),
                presenceJson = presence.statusJson(),
                uptimeMs = System.currentTimeMillis() - hooks.startedAtMs(),
                clientsConnected = server.clientCount,
                ipcJson = ipcStatusJson(server.requestCounts()).toString(),
            )
    }
    server.registerHandler("vault.unlock") { _, json -> vaultRpc.unlockVerb(json) }
    server.registerHandler("vault.lock") { _, _ -> vaultRpc.lockVerb() }
    server.registerHandler(VaultRpcHandler.INTERNXT_PASSWORD_SET) { _, json -> vaultRpc.internxtPasswordSetVerb(json) }
    server.registerHandler(VaultRpcHandler.INTERNXT_PASSWORD_CLEAR) { _, json -> vaultRpc.internxtPasswordClearVerb(json) }
    server.registerHandler(PresenceProofs.CHALLENGE) { connId, json -> presence.challengeVerb(json, connId) }
    server.registerHandler(PresenceProofs.ENROLL) { _, json -> presence.enroll(json) }
    server.registerHandler("daemon.shutdown") { connId, _ ->
        // Capture client identity before the connection closes after the reply.
        val askedBy = server.clientOf(connId)?.let { client -> "$client (scope ${server.scopeOf(connId) ?: "unknown"})" }
        hooks.noteShutdownRequester(askedBy)
        server.scheduleAfterReply(connId) { hooks.close() }
        OkReply().encode()
    }

    var socketBoundEarly = false
    var shutDownWhileLocked = false
    val gate = vault?.gate
    if (gate != null && gate.locked) {
        server.unregisteredVerbReply = lockedPhaseReply()
        server.start(serveScope)
        socketBoundEarly = true
        hooks.setStartedAtMs(System.currentTimeMillis())
        System.err.println("daemon locked, waiting for vault.unlock: ${gate.startReason}")
        preProviderLog.info("daemon: started locked ({}); profiles that read vaulted fields wait for vault.unlock", gate.startReason)
        val unlockArrived = CompletableDeferred<Unit>()
        val shutdownArrived = CompletableDeferred<Unit>()
        serveScope.launch { gate.awaitUnlock(); unlockArrived.complete(Unit) }
        serveScope.launch { hooks.awaitShutdown(); shutdownArrived.complete(Unit) }
        shutDownWhileLocked =
            kotlinx.coroutines.selects.select {
                unlockArrived.onAwait { false }
                shutdownArrived.onAwait { true }
            }
        if (shutDownWhileLocked) preProviderLog.info("daemon: shutting down while locked")
    }
    return PreProviderIpc(
        server, serveJob, serveScope, vaultRpc, hydrationLink, transferHistory, historyRpc, socketBoundEarly, shutDownWhileLocked,
    ).also { it.presence = presence }
}
