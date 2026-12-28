package org.krost.unidrive.engine

import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import java.nio.file.Path

/**
 * gkrost/unidrive-cli#976: a provider with stable ids (Internxt, OneDrive) that hands out [items] in pages of [pageSize] and
 * counts what it hands out, for the equivalence baseline of the mount's enumeration before the merge is fed in chunks.
 *
 * Retained entries are measured without heap sampling: an item the provider has handed out in this pass and the merge has not
 * yet written to state.db is held somewhere by the engine. [sample] reads that number (items delivered in the pass minus the
 * rows written since the pass began, through [mergedRows]); every page request samples, and a test samples once more after
 * the last page from the gather's per-page progress callback. [peakInFlight] is the largest sample of the pass. The measure
 * holds on a fresh database whose every delivered item becomes one row (a plain tree).
 */
internal class CountingPagedProvider : CloudProvider {
    override val allowsDuplicateNames = false

    // What every pass lists, page by page, and the page size.
    var items: List<CloudItem> = emptyList()
    var pageSize: Int = 2

    // The completeness the last page of a pass reports (DeltaPage.complete).
    var complete = true

    // The 0-based page of a pass whose request throws [failure] instead of answering (a gather that ends early).
    var failAtPage: Int? = null
    var failure: Exception? = null

    // False: a delta handed a stored cursor is incremental (Internxt); a null cursor or a reset lists the whole drive.
    var fullListing = false

    // Rows written to state.db so far; set by the test (db.getEntryCount()).
    var mergedRows: () -> Int = { 0 }

    // The cursor each pass started from (null: a full listing), in order.
    val passCursors = mutableListOf<String?>()
    var pages = 0
        private set
    var delivered = 0
        private set
    var peakInFlight = 0
        private set
    private var passDelivered = 0
    private var mergedAtPassStart = 0
    private var passes = 0

    /** The items of this pass held by the engine and not yet merged; raises [peakInFlight]. */
    fun sample(): Int {
        val inFlight = passDelivered - (mergedRows() - mergedAtPassStart)
        if (inFlight > peakInFlight) peakInFlight = inFlight
        return inFlight
    }

    fun resetCounters() {
        pages = 0
        delivered = 0
        peakInFlight = 0
        passCursors.clear()
    }

    override val id = "counting"
    override val displayName = "counting"
    override var isAuthenticated = true

    override fun capabilities(): Set<Capability> = emptySet()

    override suspend fun authenticate() {}

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: ScanContext?,
    ): DeltaPage {
        // A continuation cursor of this fake reads `page:<offset>`; anything else starts a new pass.
        val offset = cursor?.takeIf { it.startsWith(PAGE) }?.removePrefix(PAGE)?.toInt()
        if (offset == null) {
            passes++
            passCursors += cursor
            passDelivered = 0
            mergedAtPassStart = mergedRows()
        }
        val start = offset ?: 0
        val pageIndex = start / pageSize
        sample()
        if (pageIndex == failAtPage) throw checkNotNull(failure)
        val end = minOf(start + pageSize, items.size)
        val page = items.subList(start, end).toList()
        pages++
        delivered += page.size
        passDelivered += page.size
        val more = end < items.size
        return DeltaPage(
            items = page,
            cursor = if (more) "$PAGE$end" else "done-$passes",
            hasMore = more,
            complete = complete || more,
        )
    }

    override val deltaIsFullListing: Boolean get() = fullListing

    override suspend fun listChildren(path: String): List<CloudItem> = error("not used")

    override suspend fun getMetadata(path: String): CloudItem = error("not used")

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long = error("not used")

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem = error("not used")

    override suspend fun delete(
        remotePath: String,
        ifMatchETag: String?,
    ) = error("not used")

    override suspend fun createFolder(path: String): CloudItem = error("not used")

    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem = error("not used")

    override suspend fun quota(): QuotaInfo = error("not used")

    private companion object {
        const val PAGE = "page:"
    }
}
