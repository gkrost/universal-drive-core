package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.IpcServer
import org.slf4j.LoggerFactory

private val log = LoggerFactory.getLogger("org.krost.unidrive.cli.MountPinVerbs")

/**
 * gkrost/universal-drive-core#1450: registers `hydration.pin` and `hydration.unpin`. A mirror daemon (no [pins]) answers
 * both with `wrong_mode`, as it answers every hydration verb.
 */
internal fun registerPinVerbs(
    server: IpcServer,
    pins: MountPins?,
    gate: org.krost.unidrive.engine.ScopeWriteGate,
) {
    val wrongMode = org.krost.unidrive.ipc.ErrorReply(error = org.krost.unidrive.ipc.IpcErrorTokens.WrongMode.token).encode()
    // They write rows' is_pinned: held across a scope change (#860), as the hydration verbs that write rows are.
    server.registerHandler(MountPins.PIN) { _, json -> pins?.let { gate.write { it.pin(json) } } ?: wrongMode }
    server.registerHandler(MountPins.UNPIN) { _, json -> pins?.let { gate.write { it.unpin(json) } } ?: wrongMode }
}

/**
 * The cache at a mount daemon's start (archive#450): what a stopped daemon left in the hydration cache (staging temp
 * files, the copies of synced files read through the mount) is trimmed to the budget. #1450: the stored pin rules are
 * logged and applied first, so the sweep keeps the pinned copies, and the pinned files without a copy are downloaded after it.
 */
internal fun launchCacheStart(
    serveScope: CoroutineScope,
    io: CoroutineDispatcher,
    sweep: suspend () -> Unit,
    pins: MountPins?,
): kotlinx.coroutines.Job =
    serveScope.launch {
        // archive#678: blocking walk; off the event loop so it cannot delay a stop.
        val toDownload =
            withContext(io) {
                val newly = startStep("applying the stored pin rules at start failed") { pins?.applyAtStart() }.orEmpty()
                startStep("hydration cache sweep at start failed") { sweep() }
                newly
            }
        pins?.download(toDownload)
    }

private inline fun <T> startStep(
    what: String,
    body: () -> T,
): T? =
    try {
        body()
    } catch (e: CancellationException) {
        throw e
    } catch (
        @Suppress("TooGenericExceptionCaught") e: Exception,
    ) {
        LogPath.warn(log, "$what ({})", e.nameAndStatus(), LogPath.atDebug(e))
        null
    }
