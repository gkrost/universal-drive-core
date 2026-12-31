package org.krost.unidrive.cli

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.TrashRestoreOutcome
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.TrashRestoredReply
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.restoreTrashItem
import org.krost.unidrive.sync.IpcServer
import org.slf4j.LoggerFactory

/**
 * The `trash.restore` verb (gkrost/unidrive-cli#664): put one item of the provider's own trash back in the folder it was
 * trashed from, what `trash restore --remote` does, served by the daemon's live provider. Write class
 * ([org.krost.unidrive.sync.IpcAuth.VERB_CLASSES]): the item moves in the cloud on the caller's say-so.
 *
 * - The request names the trash item's `id`, the one `trash list --remote` prints (on Internxt the item's own remote id, the
 *   one a client last saw on the row).
 * - The reply is `{"ok":true,"result":"restored","path":...}` (path null when the provider cannot name it), or a refusal
 *   whose `error` says why nothing moved: `not_in_trash`, `parent_gone` (the folder it came from is trashed or gone; the
 *   engine checks that itself, nothing is restored anywhere else), `name_taken`, `unsupported` (the provider declares no
 *   [Capability.RemoteTrashRestore]; `daemon.status` then does not list the capability), `missing_id`, or `provider_error`
 *   with the redacted message.
 * - A restore is learned like any remote change: the daemon runs [afterRestore] off the reply (a mount enumerates until a pass
 *   that began after the restore has succeeded, so the restored rows land, and only then a `view.invalidated` names them).
 */
class TrashRestoreRpcHandler(
    private val provider: CloudProvider,
    private val afterRestore: suspend (path: String?) -> Unit = {},
    private val launcher: CoroutineScope? = null,
    private val io: CoroutineDispatcher = Dispatchers.IO,
) {
    // The restore is the provider's own code: whatever it throws is provider_error with the redacted message, so the daemon
    // keeps serving (cancellation is rethrown first).
    @Suppress("TooGenericExceptionCaught")
    suspend fun handle(jsonRequest: String): String {
        val body = jsonRequest.asJsonObjectOrNull()
        val id =
            (body?.get("id") as? JsonPrimitive)?.takeIf { it.isString }?.content?.takeIf { it.isNotEmpty() }
                ?: return ErrorReply(error = "missing_id").encode()
        val outcome =
            try {
                withContext(io) { restoreTrashItem(provider, id) }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val reason = e.message?.let(UrlRedaction::redact) ?: e.javaClass.simpleName
                return ErrorReply(error = IpcErrorTokens.ProviderError.token, message = reason).encode()
            }
        if (outcome !is TrashRestoreOutcome.Restored) return ErrorReply(error = outcome.wire).encode()
        if (launcher != null) launcher.launch { afterRestore(outcome.path) } else afterRestore(outcome.path)
        return TrashRestoredReply(path = outcome.path).encode()
    }

    companion object {
        /** The verb, and the `daemon.status` capability that says the daemon's provider can serve it. */
        const val VERB = "trash.restore"
    }
}

private val log = LoggerFactory.getLogger("org.krost.unidrive.cli.TrashRestoreRpcHandler")

/**
 * Registers `trash.restore`, `trash.list`, `trash.empty`, `trash.purge` and the `versions.*` verbs (#850) on [server] for every provider (one without the
 * capability answers `unsupported`) and answers the capabilities `daemon.status` lists: `trash.restore` where the provider
 * declares [Capability.RemoteTrashRestore], `trash.list`, `trash.empty` and `trash.purge` where it declares
 * [Capability.RemoteTrash]. After a completed `trash.empty` or a `trash.purge` the daemon runs [afterTrashDeleted] off the
 * reply (the quota refresh). After a restore a mount daemon ([enumerate] non-null) enumerates until a pass that began
 * after the restore has succeeded, so the restored rows land in the state, then publishes `view.invalidated` for the restored
 * path and its folder (see [trashRestoreFollowUp]); a mirror daemon learns the restore at its next reconcile.
 */
internal fun registerTrashRestoreVerb(
    server: IpcServer,
    provider: CloudProvider,
    serveScope: CoroutineScope,
    publish: (HydrationEvent) -> Unit,
    enumerate: (suspend () -> Boolean)?,
    afterTrashDeleted: suspend () -> Unit = {},
): List<String> {
    val handler = TrashRestoreRpcHandler(provider, afterRestore = trashRestoreFollowUp(publish, enumerate), launcher = serveScope)
    server.registerHandler(TrashRestoreRpcHandler.VERB) { _, json -> handler.handle(json) }
    val lister = TrashListRpcHandler(provider)
    server.registerHandler(TrashListRpcHandler.VERB) { _, json -> lister.handle(json) }
    val emptier = TrashEmptyRpcHandler(provider, afterEmpty = afterTrashDeleted, launcher = serveScope)
    server.registerHandler(TrashEmptyRpcHandler.VERB) { _, json -> emptier.handle(json) }
    val purger = TrashPurgeRpcHandler(provider, afterPurge = afterTrashDeleted, launcher = serveScope)
    server.registerHandler(TrashPurgeRpcHandler.VERB) { _, json -> purger.handle(json) }
    val versions = VersionsRpcHandler(provider, afterRestore = trashRestoreFollowUp(publish, enumerate), launcher = serveScope)
    server.registerHandler(VersionsRpcHandler.LIST) { _, json -> versions.list(json) }
    server.registerHandler(VersionsRpcHandler.RESTORE) { _, json -> versions.restore(json) }
    val capabilities = provider.capabilities()
    return listOfNotNull(
        VersionsRpcHandler.LIST.takeIf { Capability.RemoteVersions in capabilities },
        VersionsRpcHandler.RESTORE.takeIf { Capability.RemoteVersions in capabilities },
        TrashRestoreRpcHandler.VERB.takeIf { Capability.RemoteTrashRestore in capabilities },
        TrashListRpcHandler.VERB.takeIf { Capability.RemoteTrash in capabilities },
        TrashEmptyRpcHandler.VERB.takeIf { Capability.RemoteTrash in capabilities },
        TrashPurgeRpcHandler.VERB.takeIf { Capability.RemoteTrash in capabilities },
    )
}

/**
 * What a daemon does once a restore landed. A mount ([enumerate] non-null; true when a pass that began in this call finished
 * successfully, false when the profile was busy, the daemon is paused or the pass failed) keeps the restored paths pending until
 * such a pass has run, then publishes one invalidation for them. A pass already running when the restore landed may have read
 * the folder before it, so it never counts: the follow-up asks again, backing off from [retryMs], which also waits out a pause
 * until the resume. Restores landing meanwhile join the one pending refresh; one that lands during a pass is published after the
 * pass that follows it.
 */
internal fun trashRestoreFollowUp(
    publish: (HydrationEvent) -> Unit,
    enumerate: (suspend () -> Boolean)?,
    retryMs: Long = RESTORE_REFRESH_RETRY_MS,
): suspend (String?) -> Unit {
    if (enumerate == null) return {}
    val lock = Any()
    val pending = LinkedHashMap<String, Long>() // path -> the restore (sequence number) that named it
    var fullSince = 0L // the sequence number of the first restore that could not name its path; 0 when none is pending
    var sequence = 0L
    var draining = false
    return { path ->
        val joined =
            synchronized(lock) {
                val invalidation = restoredInvalidation(path)
                sequence++
                if (invalidation.full) {
                    if (fullSince == 0L) fullSince = sequence
                } else {
                    invalidation.paths.forEach { pending[it] = sequence }
                }
                draining.also { draining = true }
            }
        if (!joined) {
            var released = false
            try {
                var wait = retryMs
                while (!released) {
                    val upTo = synchronized(lock) { sequence }
                    val ran =
                        try {
                            enumerate()
                        } catch (e: CancellationException) {
                            throw e
                        } catch (@Suppress("TooGenericExceptionCaught") e: Exception) {
                            LogPath.warn(log, "enumerate after a trash restore failed ({})", e.nameAndStatus(), LogPath.atDebug(e))
                            false
                        }
                    if (!ran) {
                        delay(wait)
                        wait = (wait * 2).coerceAtMost(RESTORE_REFRESH_RETRY_CAP_MS)
                        continue
                    }
                    wait = retryMs
                    val event =
                        synchronized(lock) {
                            val full = fullSince in 1..upTo
                            val paths = pending.filterValues { it <= upTo }.keys.toList()
                            paths.forEach { pending.remove(it) }
                            if (full) fullSince = 0L
                            if (pending.isEmpty() && fullSince == 0L) {
                                draining = false
                                released = true
                            }
                            if (full) HydrationEvent.ViewInvalidated(paths = emptyList(), full = true) else HydrationEvent.ViewInvalidated(paths = paths)
                        }
                    publish(event)
                }
            } finally {
                if (!released) synchronized(lock) { draining = false }
            }
        }
    }
}

private const val RESTORE_REFRESH_RETRY_MS = 1_000L
private const val RESTORE_REFRESH_RETRY_CAP_MS = 30_000L

/** The restored path and the folder it is in; a restore whose path the provider could not name invalidates the whole view. */
internal fun restoredInvalidation(path: String?): HydrationEvent.ViewInvalidated =
    if (path == null) {
        HydrationEvent.ViewInvalidated(paths = emptyList(), full = true)
    } else {
        HydrationEvent.ViewInvalidated(paths = listOf(path, path.substringBeforeLast('/').ifEmpty { "/" }).distinct())
    }
