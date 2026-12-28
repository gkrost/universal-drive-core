package org.krost.unidrive.internxt

import org.krost.unidrive.internxt.model.FolderContentResponse
import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory

/**
 * The report lines of the check against a lagging trash (#1353): a row the sync stream reports live that its folder
 * no longer holds live is delivered as deleted, and that decision used to be silent. One line per reaped row names
 * the stream's answer and the folder view's, and the way the row comes back. Once per row and run, the way the shard
 * hash reports are (archive#940): a poll's rewind window re-delivers a row until the index catches up, so later
 * reports of the same row go to DEBUG. The set of rows reported is bounded, and reaching the bound is said once, so
 * the rows after it are not silently missing from the reports. Size check and add run under one lock.
 */
internal class LaggedReapReports {
    // The lines are the poll's own reporting; they carry the provider's logger.
    private val log = LoggerFactory.getLogger(InternxtProvider::class.java)

    private val reported = HashSet<String>()
    private var capReported = false

    @Volatile
    internal var cap: Int = MAX_REPORTS

    /**
     * Marks every row of one parent that [heldLive] does not hold as reaped in [gone] and reports each: the folder
     * view's answer — not held at all, or held only as the tombstone its fields name — beside the stream's live
     * answer, with the row's [names] entry for the grep. One pass over the folder view's rows before the loop: a
     * mass trash of one large folder must not turn the check's one-pass membership test into a scan per reaped row.
     */
    fun reaped(
        gone: MutableSet<String>,
        uuids: List<String>,
        names: Map<String, String?>,
        heldLive: Set<String>,
        content: FolderContentResponse,
    ) {
        val fileRows = content.files.associateBy { it.uuid }
        val childRows = content.children.associateBy { it.uuid }
        for (uuid in uuids) {
            // Held only as a tombstone is as gone as not held at all: the folder view says the item left the folder.
            if (uuid in heldLive) continue
            gone += uuid
            val file = fileRows[uuid]
            val child = childRows[uuid]
            val folderAnswer =
                when {
                    file != null -> "its folder holds it as status=${file.status} deleted=${file.deleted} removed=${file.removed}"
                    child != null -> "its folder holds it as status=${child.status} deleted=${child.deleted} removed=${child.removed}"
                    else -> "its folder does not hold it"
                }
            val message =
                "row {} ({}): the sync stream reports it live; {}; delivered as deleted; " +
                    "it returns only when the item changes again or a full gather lists it"
            if (first(uuid)) {
                LogPath.info(log, message, uuid, names[uuid]?.let { LogPath.hashed(it) } ?: "no name", folderAnswer)
            } else {
                log.debug(message, uuid, names[uuid] ?: "no name", folderAnswer)
            }
        }
    }

    private fun first(uuid: String): Boolean {
        var capReachedNow = false
        val first =
            synchronized(reported) {
                when {
                    uuid in reported -> false
                    reported.size < cap -> reported.add(uuid)
                    else -> {
                        capReachedNow = !capReported
                        capReported = true
                        false
                    }
                }
            }
        if (capReachedNow) {
            log.info(
                "The lagging-trash check reported {} rows in this run; reports of further reaped rows are logged at DEBUG only",
                cap,
            )
        }
        return first
    }

    companion object {
        // Upper bound of rows remembered here, the bound the shard hash reports keep (archive#940).
        private const val MAX_REPORTS = 4096
    }
}
