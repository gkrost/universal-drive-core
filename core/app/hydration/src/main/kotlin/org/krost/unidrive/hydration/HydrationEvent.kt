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
     * An upload submitted through `open_write` was accepted into the daemon's
     * upload queue but has not started transferring yet (the daemon-wide
     * per-provider transfer budget is busy). A client shows the file as
     * waiting until hydrating/failed arrives. Always followed by one of those. Sent again when a pause
     * aborts a transfer that was running (archive#778): the upload is back in the queue, not failed.
     * [handleId] names the handle the waiting upload belongs to (additive; absent when there is none), so a client
     * can tell which of its handles waits. The upload's own first `uploading` (bytes_done 0) says it took its slot:
     * a client starts its settle clock there, not at hand-over.
     */
    data class Queued(override val path: String, val handleId: String? = null) : HydrationEvent()

    /**
     * Emitted instead of the hydrating/hydrated pair when a write lands on a
     * path matched by the profile's exclude_patterns: the content is accepted
     * and kept local-only — it is deliberately never uploaded, so the row must
     * never present as in-sync. Followed by a [Completed] with
     * [HydrationError.Excluded] so the client's handle correlation still
     * terminates.
     */
    data class Skipped(override val path: String) : HydrationEvent()

    /**
     * Correlated completion of a handle-scoped transfer. Emitted when the work
     * behind an `open_read` (download) or `open_write` (upload, including the
     * crash-recovery replay) finishes — [handleId] is the client's own handle id,
     * so a write-back client can mark a file in sync (or surface the failure)
     * without guessing from the uncorrelated hydrating/hydrated/failed stream.
     * Verbs whose reply already IS the result (hydrate, dehydrate) emit no
     * Completed.
     *
     * Wire shape (NDJSON line on `hydration.subscribe`):
     *   - success: `{"event":"completed","path":"/a","handle_id":"h1","direction":"upload","ok":true}`
     *   - failure: `{"event":"completed","path":"/a","handle_id":"h1","direction":"upload","ok":false,"error":"<token>"}`
     *   - success of an upload that landed (additive): `…,"ok":true,"entry":{<the `hydration.stat` entry of the row>}`, and
     *     `"skipped":true` beside it when the cloud already held these bytes and nothing was sent
     *   - success of an async `open_read` (gkrost/unidrive-cli#445): `…,"direction":"download","ok":true,"cache_path":"…"`
     *     and `content_id`, `etag`, `size`, `excluded` as the synchronous reply carries them
     */
    data class Completed(
        override val path: String,
        /** The client-supplied handle id the transfer was started under. */
        val handleId: String,
        val direction: Direction,
        val ok: Boolean,
        /** Failure token (stable wire token for typed errors, provider message for Generic). Null on success. */
        val error: HydrationError? = null,
        /**
         * An upload that landed: the row as state.db holds it once the upload's slot is released, in the shape of
         * `hydration.stat`, so a client need not re-read it. Null for a download, a failure, a kept-both conflict
         * (the row at [path] is then the cloud's version, not the edit) and when the row cannot be read.
         */
        val entry: ListResult.Entry? = null,
        /** An upload that sent nothing because the cloud already held these bytes (the entry is then the unchanged row). */
        val skipped: Boolean = false,
        /** In-process only, never on the wire: the emitter reads [entry] when it sends the event, after the slot is released. */
        val wantsEntry: Boolean = false,
        /**
         * gkrost/unidrive-cli#445 item 7: the read an async `open_read` served, sent as the members its synchronous reply carries
         * (`cache_path`, `content_id`, `etag`, `size`, `excluded`) on a success. Null for every other completed.
         */
        val served: OpenResult.Ok? = null,
        /** In-process only, never on the wire: the async read (#445 item 7) whose coroutine sent this, so it is told from a synchronous read's of the same handle id. */
        val readTag: Any? = null,
        val landedEtag: String? = null,
        val landedContentId: String? = null,
    ) : HydrationEvent() {
        enum class Direction { DOWNLOAD, UPLOAD }
    }

    /**
     * Byte progress of a client-written upload, correlated to the open_write
     * handle like [Completed]. Coalesced to at most a few per second per file
     * (providers that cannot report progress simply never emit this — the
     * stream only carries the hydrating/hydrated pair and the Completed).
     */
    data class Uploading(
        override val path: String,
        val handleId: String,
        val bytesDone: Long,
        val bytesTotal: Long,
        /** The once-per-slot start of an upload ([announceUploadStart]); not on the wire, it only makes the event replayable. */
        val slotStart: Boolean = false,
    ) : HydrationEvent()

    /**
     * gkrost/unidrive-cli#23: byte progress of a running download of `open_read` (correlated to its handle like [Completed])
     * or `hydrate` ([handleId] null, absent on the wire). Sent about twice a second per waiting request while bytes come
     * down, also when none arrived since the last one; [bytesTotal] is 0 when the size is unknown. A read served from the
     * cache sends none. The download ends with [Completed] (open_read) or [Hydrated] / [Failed].
     */
    data class Downloading(
        override val path: String,
        val handleId: String?,
        val bytesDone: Long,
        val bytesTotal: Long,
    ) : HydrationEvent()

    /**
     * #1407: the staging file of a streamed `open_read` (`"stream":true`) is there to be read. Sent once per handle while the
     * download runs, never for a read served from the cache. [stagingPath] is the file the download is writing, a prefix of the
     * file: the client reads `[offset, offset+length)` once the file is that long (the `downloading` event's `bytes_done` says how
     * far it is, about twice a second) and never past its length. The bytes have not passed the size and hash checks: if the
     * handle's `completed` is `ok:false` the client dehydrates what it served. On `completed` it reads `cache_path` instead.
     * [size] is the size the row holds (0: unknown).
     *
     * Wire shape (NDJSON line on `hydration.subscribe` stream):
     *   `{"event":"stream_ready","path":"/a/big.iso","handle_id":"h1","staging_path":"C:\\cache\\big.iso.hydrating-….part.unidrive-tmp","size":65536}`
     */
    data class StreamReady(
        override val path: String,
        val handleId: String,
        val stagingPath: String,
        val size: Long,
    ) : HydrationEvent()

    /**
     * Emitted after [org.krost.unidrive.sync.SyncEngine.enumerateRemoteIntoState] mutates
     * `state.db` (upserts and/or reaps rows). Signals subscribed FUSE co-daemons to drop
     * stale `readdir`/`getattr` cache entries.
     *
     * [path] is always the empty string — this event is not tied to a single path.
     */
    data class ViewInvalidated(
        /** Affected paths, or empty when [full] is true. */
        val paths: List<String>,
        /** True when the changed-path count exceeded [VIEW_INVALIDATED_PATH_CAP]; co-daemon should invalidate all cache entries. */
        val full: Boolean = false,
        /**
         * archive#595: the remote renames behind some of [paths] (old path → new path). A
         * co-daemon may move its placeholder instead of deleting and recreating it,
         * keeping hydration state and pins; ignoring this and reconciling from
         * [paths] is always correct.
         */
        val moved: List<Moved> = emptyList(),
        /** #1723: the rows of some of [paths] ([ChangedRows]). */
        val rows: List<ListResult.Entry> = emptyList(),
        /** Those of [paths] without a row. A path in neither list is for the client to list again. */
        val gone: List<String> = emptyList(),
        /** In-process only: a folder in [paths] is there for its own row. False: for what it holds, so the client lists it again. */
        val namesRows: Boolean = false,
    ) : HydrationEvent() {
        override val path: String get() = ""

        data class Moved(
            val from: String,
            val to: String,
        )
    }

    /**
     * The daemon was paused, or its pause changed reason, `auto` or end instant while paused (archive#778): `daemon.status`
     * carries the same object as `paused`. [path] is always the empty string — this event is not tied to a path.
     *
     * Wire shape (NDJSON line on `hydration.subscribe` and `sync.subscribe`; `until_ms` only for a timed pause):
     *   `{"event":"paused","reason":"metered","since_ms":1700000000000,"auto":true,"until_ms":1700003600000}`
     */
    data class Paused(
        val reason: String,
        /** Epoch ms of the first request of this pause; a later change of reason keeps it. */
        val sinceMs: Long,
        /** True when a rule of the client paused, false when a person did. */
        val auto: Boolean,
        /** Epoch ms at which the daemon resumes by itself; null for a pause that lasts until `daemon.resume`. */
        val untilMs: Long? = null,
    ) : HydrationEvent() {
        override val path: String get() = ""
    }

    /**
     * The pause ended (archive#778). Not sent for a `daemon.resume` that found the daemon running. [reason] is
     * [TIMEOUT] when the end instant of a timed pause came, null when `daemon.resume` ended it.
     *
     * Wire shape (NDJSON line on `hydration.subscribe` and `sync.subscribe`): `{"event":"resumed"}`, or
     * `{"event":"resumed","reason":"timeout"}` for a timed pause that ran out.
     */
    data class Resumed(
        val reason: String? = null,
    ) : HydrationEvent() {
        override val path: String get() = ""

        companion object {
            const val TIMEOUT = "timeout"
        }
    }

    /**
     * gkrost/unidrive-cli#860: `scope.set` changed the profile's synced folders while the daemon runs. [included] is the new
     * set (empty = the whole drive) and [version] the one `scope.get` answers now. Not tied to a path.
     *
     * Wire shape (on `hydration.subscribe` and `sync.subscribe`): `{"event":"scope.changed","included":["/A"],"version":"84c4d41062c7af73"}`
     */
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
