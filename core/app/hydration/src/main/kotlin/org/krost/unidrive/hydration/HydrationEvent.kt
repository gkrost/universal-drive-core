package org.krost.unidrive.hydration

/**
 * Hydration state-change events emitted as a Flow by the SPI, for the clients of `hydration.subscribe`. The wire line of each
 * is in docs/dev/specs/ipc-write-protocol.md section 4.
 */
sealed class HydrationEvent {
    abstract val path: String

    data class Hydrating(override val path: String) : HydrationEvent()
    /**
     * [fetched]: the provider was asked for this (a download, an upload, a created folder); false when a read was
     * served from a warm cache and no network was touched. In-process only: the wire event does not carry it.
     * Default false — the conservative side (a missed proof only delays the next poll to the plain interval; a
     * false proof cuts the enumerate back-off short). Sites that touched the network say so explicitly.
     */
    data class Hydrated(override val path: String, val bytes: Long, val fetched: Boolean = false) : HydrationEvent()
    data class Dehydrated(override val path: String) : HydrationEvent()
    data class Failed(
        override val path: String,
        val error: HydrationError,
        /**
         * Upload attempts only: whether the daemon will retry this upload on
         * its own (true — the client can show "waiting/retrying" and need do
         * nothing) or has given up for good (false — the row stays visibly
         * failed until a client re-submit or a daemon restart replays it).
         * Null (absent on the wire) for non-upload failures, keeping the
         * pre-existing event shape byte-identical there.
         */
        val retryScheduled: Boolean? = null,
    ) : HydrationEvent()

    /**
     * An upload accepted into the queue while the transfer budget is busy; also sent again when a pause aborts a running
     * transfer. Always followed by hydrating/failed. The first `uploading` (bytes_done 0) marks slot acquisition.
     */
    data class Queued(override val path: String, val handleId: String? = null) : HydrationEvent()

    /**
     * Emitted instead of hydrating/hydrated when a write matches `exclude_patterns`: kept local-only and never uploaded.
     * Followed by [Completed] with [HydrationError.Excluded].
     */
    data class Skipped(override val path: String) : HydrationEvent()

    /**
     * Correlated completion of a handle-scoped `open_read` or `open_write` (including crash-recovery replay).
     * Verbs whose reply is already the result (hydrate, dehydrate) emit none.
     */
    data class Completed(
        override val path: String,
        val handleId: String,
        val direction: Direction,
        val ok: Boolean,
        /** Stable wire token for typed errors, provider message for Generic. Null on success. */
        val error: HydrationError? = null,
        /** Landed upload row as of slot release; null for downloads, failures, kept-both conflicts, or unreadable rows. */
        val entry: ListResult.Entry? = null,
        /** True when an upload sent nothing because the cloud already held those bytes. */
        val skipped: Boolean = false,
        /** In-process only: the emitter reads [entry] after the upload slot is released. */
        val wantsEntry: Boolean = false,
        /** Result served by an async `open_read`, sent like its synchronous reply fields on success. */
        val served: OpenResult.Ok? = null,
        /** In-process only: identifies the async read coroutine that sent this, vs a sync read sharing the handle id. */
        val readTag: Any? = null,
        val landedEtag: String? = null,
        val landedContentId: String? = null,
    ) : HydrationEvent() {
        enum class Direction { DOWNLOAD, UPLOAD }
    }

    /** Byte progress of an `open_write` upload, coalesced; providers without progress reporting never emit it. */
    data class Uploading(
        override val path: String,
        val handleId: String,
        val bytesDone: Long,
        val bytesTotal: Long,
        /** In-process only: marks the once-per-slot start so it stays replayable. */
        val slotStart: Boolean = false,
    ) : HydrationEvent()

    /**
     * Byte progress of a running `open_read` or `hydrate` ([handleId] null), sent about twice a second while active.
     * [bytesTotal] is 0 when unknown. Warm-cache reads emit none.
     */
    data class Downloading(
        override val path: String,
        val handleId: String?,
        val bytesDone: Long,
        val bytesTotal: Long,
    ) : HydrationEvent()

    /**
     * Sent once per streamed `open_read` (`"stream":true`) while downloading (never on cache hit). [stagingPath] is an
     * unverified prefix: read `[offset, offset+length)` only once the file is that long, dehydrate on `ok:false`, and
     * switch to `cache_path` on `completed`. [size] is 0 when unknown.
     */
    data class StreamReady(
        override val path: String,
        val handleId: String,
        val stagingPath: String,
        val size: Long,
    ) : HydrationEvent()

    /**
     * Emitted after [org.krost.unidrive.sync.SyncEngine.enumerateRemoteIntoState] mutates `state.db`.
     * [path] is always empty.
     */
    data class ViewInvalidated(
        /** Affected paths, or empty when [full] is true. */
        val paths: List<String>,
        /** True when changed paths exceeded [VIEW_INVALIDATED_PATH_CAP]; drop all cache entries. */
        val full: Boolean = false,
        /** Optional remote rename hints (old → new); ignoring them and reconciling from [paths] is always correct. */
        val moved: List<Moved> = emptyList(),
        /** Rows attached for some of [paths] ([ChangedRows]). */
        val rows: List<ListResult.Entry> = emptyList(),
        /** Paths without a row. A path in neither [rows] nor [gone] must be listed again. */
        val gone: List<String> = emptyList(),
        /** In-process only: true when a folder in [paths] stands for its own row rather than its children. */
        val namesRows: Boolean = false,
    ) : HydrationEvent() {
        override val path: String get() = ""

        data class Moved(
            val from: String,
            val to: String,
        )
    }

    /** Daemon paused, or its pause metadata changed while paused; same fields as `daemon.status.paused`. */
    data class Paused(
        val reason: String,
        /** Epoch ms of the first pause request; kept across reason changes. */
        val sinceMs: Long,
        /** True when paused by a client rule, false when paused manually. */
        val auto: Boolean,
        /** Epoch ms for automatic resume, or null until `daemon.resume`. */
        val untilMs: Long? = null,
    ) : HydrationEvent() {
        override val path: String get() = ""
    }

    /** Pause ended (not sent if `daemon.resume` found the daemon running). [reason] is [TIMEOUT] on expiry, else null. */
    data class Resumed(
        val reason: String? = null,
    ) : HydrationEvent() {
        override val path: String get() = ""

        companion object {
            const val TIMEOUT = "timeout"
        }
    }

    /** `scope.set` changed the profile's synced folders. [included] empty means the whole drive. */
    data class ScopeChanged(
        val included: List<String>,
        val version: String,
    ) : HydrationEvent() {
        override val path: String get() = ""
    }

    companion object {
        /** Maximum number of individual paths emitted before collapsing to `full:true`. */
        const val VIEW_INVALIDATED_PATH_CAP = 256
    }
}

/**
 * True when this event proves that the provider answered: a transfer that touched the network succeeded. A warm-cache
 * read ([HydrationEvent.Hydrated.fetched] false) proves nothing, and a download's [HydrationEvent.Completed] repeats
 * the [HydrationEvent.Hydrated] before it, so only an upload's counts here.
 */
fun HydrationEvent.provesProviderReachable(): Boolean =
    when (this) {
        is HydrationEvent.Hydrated -> fetched
        is HydrationEvent.Completed -> ok && direction == HydrationEvent.Completed.Direction.UPLOAD
        else -> false
    }

/**
 * True for an event that ends a transfer's story and that a subscriber cannot rebuild from later events: a
 * [HydrationEvent.Completed], and a [HydrationEvent.Failed] the daemon will not retry. The subscriber queue never drops
 * these on overflow; it drops progress and state events first.
 */
fun HydrationEvent.isTerminalForSubscriber(): Boolean =
    when (this) {
        is HydrationEvent.Completed -> true
        is HydrationEvent.Failed -> retryScheduled != true
        else -> false
    }
