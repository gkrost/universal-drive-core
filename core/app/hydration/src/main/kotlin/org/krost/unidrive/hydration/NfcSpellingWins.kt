package org.krost.unidrive.hydration

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import org.krost.unidrive.ipc.NameClashReply
import org.krost.unidrive.sync.PathNormalizer

/**
 * Of two names differing only in NFC/NFD form, the NFC spelling wins: a create, open_write or open_write_begin naming it
 * replaces an earlier decomposed twin, and every `name_clash` names its `sibling`. A twin holding bytes the cloud has
 * not seen is not replaced (`reason: unsynced_bytes`).
 *
 * State changes only when the verb commits: before it, only reads and a permit for the verb's claim
 * ([NameSpellings.claim]), which swaps the spelling provisionally. A create whose row is still the twin's is repeated
 * after the twin is deleted. A folder is never settled.
 */
internal class NfcSpellingWins(
    private val spellings: NameSpellings,
    private val hydration: Hydration,
) {
    /** Scope of the old object's delete; none: nothing is deleted. */
    @Volatile var scope: CoroutineScope? = null

    /**
     * The NFC upload of a name the cloud held decomposed landed: the old object goes, outside the event's dispatch,
     * without touching the NFC file.
     */
    fun landed(event: HydrationEvent) {
        if (event !is HydrationEvent.Completed || !event.ok || event.direction != HydrationEvent.Completed.Direction.UPLOAD) return
        if (!spellings.hasStale(event.path)) return
        val stale = spellings.takeStale(event.path) ?: return
        scope?.launch { hydration.deleteStaleSpelling(stale.remotePath, stale.remoteId, event.path) }
    }

    /** [reason] is added when the clash is not a plain one. */
    fun clashReply(
        rawPath: String,
        reason: String? = null,
    ): String {
        return NameClashReply(error = HydrationError.NAME_CLASH_TOKEN, sibling = spellings.siblingOf(rawPath), reason = reason).encode()
    }

    /** Runs [verb], settling an earlier decomposed twin around it. */
    suspend fun around(
        verbName: String,
        rawPath: String?,
        verb: suspend () -> String,
    ): String {
        val creates =
            when (verbName) {
                "hydration.create" -> true
                "hydration.open_write", "hydration.open_write_begin" -> false
                else -> return verb()
            }
        val raw = rawPath ?: return verb()
        val nfcPath = PathNormalizer.nfc(raw)
        if (!permitted(raw, nfcPath)) return verb()
        refusal(raw, nfcPath)?.let { return it }
        spellings.permit(nfcPath)
        try {
            val reply = verb()
            if (!creates || !reply.contains(PATH_EXISTS)) return reply
            // The row is the twin's, its bytes all in the cloud: delete, then create again.
            return if (hydration.unlink(nfcPath) is UnlinkResult.Ok) verb() else clashReply(raw, UNSYNCED_BYTES)
        } finally {
            spellings.endPermit(nfcPath)
        }
    }

    // An NFC spelling of a file used under another spelling, with nothing clashing above.
    private suspend fun permitted(
        raw: String,
        nfcPath: String,
    ): Boolean {
        if (raw != nfcPath.trimEnd('/')) return false
        val twin = spellings.leafRecord(raw) ?: return false
        if (twin == raw || spellings.clashes(raw.substringBeforeLast('/'))) return false
        return (hydration.stat(nfcPath) as? StatResult.Ok)?.entry?.isFolder != true
    }

    private fun refusal(
        raw: String,
        nfcPath: String,
    ): String? = if (hydration.holdsUnsyncedBytesAt(nfcPath)) clashReply(raw, UNSYNCED_BYTES) else null

    companion object {
        const val UNSYNCED_BYTES = "unsynced_bytes"
        private const val PATH_EXISTS = "\"error\":\"path_exists\""
    }
}
