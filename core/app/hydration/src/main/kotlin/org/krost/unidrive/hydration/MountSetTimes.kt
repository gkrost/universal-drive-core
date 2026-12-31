package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.engine.CachePaths
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.SetTimesReply
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.time.Instant

/**
 * `hydration.set_times`: a time a client sets on an in-sync file reaches the cloud without the bytes being sent again,
 * guarded by the row's write token so it never lands on a version the engine has not seen. Requests run one at a time,
 * so two changes of one file do not race each other's token. Replies: docs/dev/specs/ipc-write-protocol.md section 3.1.
 */
class MountSetTimes internal constructor(
    private val db: StateDatabase,
    private val provider: CloudProvider,
    private val paused: () -> Boolean,
    private val uploadPending: (String) -> Boolean,
    private val readOnly: (String) -> Boolean,
    private val excluded: (String) -> Boolean,
    private val emit: (HydrationEvent) -> Unit,
) {
    constructor(hydration: HydrationImpl, provider: CloudProvider, emit: (HydrationEvent) -> Unit) : this(
        hydration.stateDb,
        provider,
        { hydration.pause.isPaused },
        hydration::hasUploadSlot,
        hydration.mount::isReadOnlyPath,
        { hydration.mount.isExcludedPath(it) },
        emit,
    )

    private val log = LoggerFactory.getLogger(MountSetTimes::class.java)
    private val oneAtATime = Mutex()

    /** The `hydration.set_times` capability is listed only then. */
    val supported: Boolean get() = Capability.SetModifiedTime in provider.capabilities()

    suspend fun handle(json: String): String {
        val request = HydrationRequest.parse(json) ?: return refusal(IpcErrorTokens.MissingPath)
        val raw = request.string("path") ?: return refusal(IpcErrorTokens.MissingPath)
        val path = PathNormalizer.nfc(raw).takeIf { isLogicalPath(it) } ?: return refusal(IpcErrorTokens.InvalidPath)
        if (!request.given("mtime_ms")) return refusal(IpcErrorTokens.MissingMtimeMs)
        val mtimeMs = clientSetTimeOf(request).first ?: return refusal(IpcErrorTokens.InvalidMtimeMs)
        return oneAtATime.withLock { setTimes(path, mtimeMs) }
    }

    private suspend fun setTimes(
        path: String,
        mtimeMs: Long,
    ): String {
        if (paused()) return refusal(IpcErrorTokens.Paused)
        val row = db.getEntry(path) ?: return refusal(IpcErrorTokens.UnknownPath)
        refusalOf(path, row)?.let { return refusal(it) }
        // Only where the listing carries the time set: S3's row holds Last-Modified (its provider compares).
        if (provider.listsSettableTime && row.remoteModified?.toEpochMilli() == mtimeMs) return SetTimesReply(mtimeMs = mtimeMs).encode()
        val item =
            when (val answer = ask(path, row, mtimeMs)) {
                is Asked.Changed -> answer.item
                is Asked.Refused -> return answer.reply
            }
        record(path, row, item)?.let { why -> log.info("set_times of '{}': {}; the next listing brings what the cloud holds", LogPath.of(path), why) }
        emit(HydrationEvent.ViewInvalidated(paths = listOf(path)))
        return SetTimesReply(mtimeMs = (item.modified ?: Instant.ofEpochMilli(mtimeMs)).toEpochMilli()).encode()
    }

    // Null when the time can be set.
    private fun refusalOf(
        path: String,
        row: SyncEntry,
    ): IpcErrorTokens? =
        when {
            row.isFolder -> IpcErrorTokens.PathIsFolder
            readOnly(path) -> IpcErrorTokens.ReadOnly
            excluded(path) -> IpcErrorTokens.Excluded
            // Not in the cloud yet, or an edit or upload pending: the upload carries the time.
            row.remoteId == null || row.editBase != null || uploadPending(path) -> IpcErrorTokens.Busy
            else -> null
        }

    private sealed interface Asked {
        class Changed(val item: CloudItem) : Asked

        class Refused(val reply: String) : Asked
    }

    @Suppress("TooGenericExceptionCaught") // whatever the provider's own code throws is provider_error, redacted
    private suspend fun ask(
        path: String,
        row: SyncEntry,
        mtimeMs: Long,
    ): Asked =
        try {
            when (val answer = provider.setModifiedTime(checkNotNull(row.remoteId), row.remotePath ?: path, Instant.ofEpochMilli(mtimeMs), row.writeToken)) {
                is CapabilityResult.Success -> Asked.Changed(answer.value)
                is CapabilityResult.Unsupported -> Asked.Refused(refusal(IpcErrorTokens.Unsupported))
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: RemoteConflictException) {
            log.info("set_times of '{}': the cloud holds another version than the row records", LogPath.of(path))
            Asked.Refused(refusal(IpcErrorTokens.Conflict))
        } catch (e: Exception) {
            log.warn("set_times of '{}' failed at the provider: {}", LogPath.of(path), e.javaClass.simpleName)
            log.debug("set_times of '{}' failed at the provider: {}", CachePaths.forLog(path), UrlRedaction.redact(e.message ?: e.javaClass.simpleName))
            Asked.Refused(ErrorReply(error = IpcErrorTokens.ProviderError.token, message = UrlRedaction.redact(e.message ?: e.javaClass.simpleName)).encode())
        }

    // The row takes the item as now reported, unless it moved on meanwhile or the item names other bytes: then the next
    // listing brings it. Null when recorded, else why.
    private fun record(
        path: String,
        before: SyncEntry,
        item: CloudItem,
    ): String? =
        db.batch {
            val now = db.getEntry(path)?.takeIf { sameVersion(it, before) } ?: return@batch "the row moved on meanwhile"
            if (item.hash != null && before.remoteHash != null && item.hash != before.remoteHash) return@batch "the cloud's item names other bytes than the row records"
            val updated =
                now.copy(
                    remoteModified = item.modified ?: now.remoteModified,
                    remoteVersion = item.version ?: now.remoteVersion,
                    remoteHash = item.hash ?: now.remoteHash,
                )
            // The bytes are those this machine sent: the upload's digest moves to the new version.
            val digest = now.uploadDigest?.takeIf { it.versionKey == now.remoteVersionKey }?.copy(versionKey = updated.remoteVersionKey)
            db.upsertEntry(updated.copy(uploadDigest = digest).stampedLocal(), keepMarks = true)
            null
        }

    // Same version as [before], no edit since.
    private fun sameVersion(
        now: SyncEntry,
        before: SyncEntry,
    ): Boolean = now.remoteId == before.remoteId && now.remoteVersionKey == before.remoteVersionKey && now.editBase == null

    private fun refusal(token: IpcErrorTokens): String = ErrorReply(error = token.token).encode()

    companion object {
        const val VERB = "hydration.set_times"
    }
}
