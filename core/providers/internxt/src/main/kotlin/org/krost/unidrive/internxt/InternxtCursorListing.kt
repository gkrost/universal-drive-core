package org.krost.unidrive.internxt

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.CloudItem
import org.krost.unidrive.ProviderException
import org.krost.unidrive.internxt.model.FilesSyncResponse
import org.krost.unidrive.internxt.model.FoldersSyncResponse
import org.krost.unidrive.internxt.model.InternxtFile
import org.krost.unidrive.internxt.model.InternxtFolder
import org.krost.unidrive.internxt.model.InternxtJson
import org.krost.unidrive.internxt.model.SyncPage
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.util.Base64

// The cursor listing of a full enumeration: `GET /files/sync` and `/folders/sync`, a keyset on (updated_at, uuid).
// The first request of a stream names `updatedAt`, later ones only the `nextCursor`. Seen: about 1 s for 1,000
// folders and 2.5-6 s for 1,000 files a page, against 25-56 s for an offset page that the gateway cuts at about two
// minutes; and it resumes from the last cursor.
//
// A cursor is a property of the query. Seen: one folder cursor answered 408 after about 115 s on every attempt. So two
// same failures in a row on one cursor leave it for an `updatedAt` a little before it, without the status filter, as
// the official client got past it ([pageStreamWithFallback]).

private val log = org.slf4j.LoggerFactory.getLogger("org.krost.unidrive.internxt.CursorListing")

/** The first page of a stream asks for everything changed since this instant: the beginning of time. */
internal const val SYNC_LISTING_START: String = "1970-01-01T00:00:00.000Z"

/** A full enumeration needs the live items only. A cursor is only good for the status it was issued for. */
internal const val SYNC_LISTING_STATUS: String = "EXISTS"

/** The statuses by which a server says it has no such endpoint. Only on the first page of a stream. */
private val ENDPOINT_MISSING_STATUSES = setOf(404, 405, 501)

/** The first page names [updatedAt]; a page that continues names the [cursor] alone, with the same status and limit. A null [status] asks for every status. */
internal fun syncQueryParams(
    updatedAt: String?,
    cursor: String?,
    status: String?,
    limit: Int,
): Map<String, String> {
    val params = linkedMapOf<String, String>()
    if (status != null) params["status"] = status
    params["limit"] = limit.toString()
    if (cursor != null) {
        params["cursor"] = cursor
    } else if (updatedAt != null) {
        params["updatedAt"] = updatedAt
    }
    return params
}

/**
 * A row of an unfiltered page without `status`. The models default it to `EXISTS`, which would stage trashed or
 * deleted items as live.
 */
internal class SyncRowWithoutStatus(
    val stream: String,
    val uuid: String?,
) : ProviderException("A row of the unfiltered $stream listing (uuid ${uuid ?: "unknown"}) has no status, so it cannot be told whether it is live")

// Read from the raw JSON, past the models' default.
private fun requireRowStatus(
    stream: String,
    body: String,
) {
    val rows = InternxtJson.parseToJsonElement(body).jsonObject[stream]?.jsonArray.orEmpty()
    for (row in rows) {
        val fields: JsonObject = row.jsonObject
        val status = fields["status"] as? JsonPrimitive
        if (status == null || !status.isString) {
            throw SyncRowWithoutStatus(stream, fields["uuid"]?.jsonPrimitive?.contentOrNull)
        }
    }
}

// An item that cannot be decoded (no uuid) fails the page: a silently lost item would read as a deletion.
/** [rowsCarryStatus]: an unfiltered page, so each row must name its status. */
internal fun parseFilesSyncPage(
    body: String,
    rowsCarryStatus: Boolean = false,
): SyncPage<InternxtFile> {
    if (rowsCarryStatus) requireRowStatus("files", body)
    val page = InternxtJson.decodeFromString<FilesSyncResponse>(body)
    return SyncPage(page.files.orEmpty(), page.nextCursor?.takeIf { it.isNotBlank() })
}

internal fun parseFoldersSyncPage(
    body: String,
    rowsCarryStatus: Boolean = false,
): SyncPage<InternxtFolder> {
    if (rowsCarryStatus) requireRowStatus("folders", body)
    val page = InternxtJson.decodeFromString<FoldersSyncResponse>(body)
    return SyncPage(page.folders.orEmpty(), page.nextCursor?.takeIf { it.isNotBlank() })
}

/** Same failures in a row on one cursor before the stream leaves it. */
internal const val FAILURES_BEFORE_FALLBACK: Int = 2

/** How far before the cursor's instant the stream continues: the official client's margin. */
internal const val FALLBACK_REWIND_SECONDS: Long = 120

/** The failure a cursor can cause: 408 or 5xx (the gateway's 524, a watchdog cut as 503). Null for any other. */
internal fun failureKindOf(statusCode: Int): String? =
    when {
        statusCode == 408 -> "408"
        statusCode >= 500 -> "5xx"
        else -> null
    }

/** The last failure of a stream, kept in the scan marker so that two attempts, or a restart between them, count as in a row. */
@Serializable
internal data class StreamFailure(
    val cursor: String,
    val kind: String,
    val count: Int,
)

/**
 * Where one stream stands: the cursor to ask for next, or finished. Neither: not started.
 *
 * [unfiltered]: the stream left a cursor it could not get an answer for and no longer asks for the live items only.
 * Its cursors carry no status, they are sent without one, and its pages hold rows of every status. Until its first
 * page is stored it has no cursor, and [since] is the `updatedAt` that page is asked for.
 *
 * [failure]: the last failure of this stream on [cursor], if any.
 */
@Serializable
internal data class StreamPosition(
    val cursor: String? = null,
    val done: Boolean = false,
    val unfiltered: Boolean = false,
    val since: String? = null,
    val failure: StreamFailure? = null,
)

/** This position after a request on its cursor failed with [kind]: the count goes up when it is the same failure again. */
internal fun StreamPosition.failedWith(kind: String): StreamPosition {
    val failed = cursor ?: return this
    val again = failure?.takeIf { it.cursor == failed && it.kind == kind }
    return copy(failure = StreamFailure(failed, kind, (again?.count ?: 0) + 1))
}

private val QUERY_INSTANT: DateTimeFormatter = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)

/** The `updatedAt` of a [cursor] (the server issues base64 of a JSON object with `updatedAt`, `uuid` and, when filtered, `status`), null when it cannot be read. */
internal fun instantOfCursor(cursor: String): Instant? =
    runCatching {
        val bytes = runCatching { Base64.getDecoder().decode(cursor) }.getOrElse { Base64.getUrlDecoder().decode(cursor) }
        val fields = InternxtJson.parseToJsonElement(String(bytes, Charsets.UTF_8)).jsonObject
        fields["updatedAt"]?.jsonPrimitive?.contentOrNull?.let { Instant.parse(it) }
    }.getOrNull()

/**
 * The position from which a stream that gave up [cursor] continues: a little before the instant of the cursor, no
 * status filter. The rows between that instant and the cursor were stored already and arrive again, which the
 * listing absorbs by uuid. Null when the cursor cannot be read, and the stream then keeps resuming it.
 */
internal fun unfilteredPositionAfter(cursor: String): StreamPosition? {
    val instant = instantOfCursor(cursor) ?: return null
    val since = instant.minusSeconds(FALLBACK_REWIND_SECONDS).coerceAtLeast(Instant.EPOCH).truncatedTo(ChronoUnit.MILLIS)
    return StreamPosition(unfiltered = true, since = QUERY_INSTANT.format(since))
}

/**
 * What the page boundary persists as the scan marker: the strategy, the status the cursors belong to, the
 * instant the enumeration began, and the position of both streams. The two streams are strictly sequential
 * inside themselves and independent of each other, so each has its own cursor.
 */
@Serializable
internal data class CursorMarker(
    val strategy: String,
    val status: String,
    val startedAt: String,
    val folders: StreamPosition,
    val files: StreamPosition,
)

internal const val CURSOR_MARKER_STRATEGY: String = "cursor"

// JSON, not a delimited string: a cursor may hold any character, and the offset marker (`files|folders`) stays apart.
private val markerJson = Json { encodeDefaults = true }

internal fun cursorMarker(
    startedAt: String,
    folders: StreamPosition,
    files: StreamPosition,
): String {
    val marker = CursorMarker(CURSOR_MARKER_STRATEGY, SYNC_LISTING_STATUS, startedAt, folders, files)
    return markerJson.encodeToString(CursorMarker.serializer(), marker)
}

/** The cursor listing's marker, else null (start from scratch). A half-readable one is never trusted. */
internal fun decodeCursorMarker(raw: String?): CursorMarker? {
    if (raw.isNullOrBlank()) return null
    val marker =
        try {
            markerJson.decodeFromString<CursorMarker>(raw)
        } catch (_: IllegalArgumentException) {
            return null
        }
    if (marker.strategy != CURSOR_MARKER_STRATEGY || marker.status != SYNC_LISTING_STATUS) return null
    if (runCatching { Instant.parse(marker.startedAt) }.isFailure) return null
    if (!marker.folders.isReadable() || !marker.files.isReadable()) return null
    return marker
}

// Damage is not guessed at.
private fun StreamPosition.isReadable(): Boolean {
    if (cursor?.isBlank() == true) return false
    if (awaitsFirstUnfilteredPage() && !hasStartingInstant()) return false
    return failure == null || (failure.cursor.isNotBlank() && failure.kind.isNotBlank() && failure.count >= 1)
}

private fun StreamPosition.awaitsFirstUnfilteredPage(): Boolean = unfiltered && !done && cursor == null

private fun StreamPosition.hasStartingInstant(): Boolean = since?.let { runCatching { Instant.parse(it) }.isSuccess } == true

// Staged rows record no strategy and survive a switch of it, so the cursor listing marks its rows and resumes from
// those only: rows of an offset listing may describe items that are gone.
internal const val CURSOR_STAGED_TAG: String = "cursor-listing"

// A file row carries its modification time as the tag's suffix ([stagedFileTag]); folder rows and older file rows do not.
internal const val CURSOR_FILE_PREFIX: String = "cursor-listing|file|"

internal fun isCursorStaged(row: CloudItem): Boolean = row.hash == CURSOR_STAGED_TAG || row.hash?.startsWith(CURSOR_FILE_PREFIX) == true

// A trashed folder of an unfiltered page, no item but the answer to the path of live items below it. Staged with the
// page, tagged apart so it is never taken for a live row.
internal const val CURSOR_ANCESTOR_TAG: String = "cursor-listing|ancestor"

/**
 * What a resumed cursor listing starts from: where both streams stand, the rows its earlier pages staged, and the
 * ancestor-only records ([CURSOR_ANCESTOR_TAG]) they kept.
 */
internal class CursorResume(
    val marker: CursorMarker,
    val rows: Iterable<CloudItem>,
    val ancestors: Iterable<CloudItem> = emptyList(),
)

/**
 * Null when the scan must list from the start: no cursor marker, or one claiming progress with none of this strategy's
 * rows there. Continuing then would leave items out of a listing that looks complete, which the engine reads as
 * deletions. [staged] is every row of the scan.
 */
internal fun cursorResumeOf(
    marker: String?,
    staged: Iterable<CloudItem>,
): CursorResume? {
    val decoded = decodeCursorMarker(marker) ?: return null
        // Lazy views: the rows of a long listing are not held here.
    val mine = Iterable { staged.asSequence().filter(::isCursorStaged).iterator() }
    val claimsProgress = decoded.folders != StreamPosition() || decoded.files != StreamPosition()
    if (claimsProgress && mine.none()) return null
    return CursorResume(decoded, mine, Iterable { staged.asSequence().filter { it.hash == CURSOR_ANCESTOR_TAG }.iterator() })
}

/** Ten times the per-folder cap; a stream it stops resumes from its persisted position. */
internal const val MAX_STREAM_PAGES: Int = InternxtApiService.MAX_LISTING_PAGES * 10

/** How a stream ended: [COMPLETE] when the server said there is no next page, [CUT_SHORT] when a guard stopped it. */
internal enum class StreamEnd { COMPLETE, CUT_SHORT }

/** The first page of [stream] was answered "no such endpoint": this server does not serve the cursor listing. */
internal class CursorListingUnavailable(
    val stream: String,
    cause: InternxtApiException,
) : Exception("The cursor listing of $stream is not served here (HTTP ${cause.statusCode})", cause)

/**
 * Pages one stream to its end, one request at a time. [onPage] is called before the next request, so a persisted
 * position never runs ahead of its rows.
 *
 * The end is a page without `nextCursor`. A misbehaving server is stopped by: a `nextCursor` already asked for, a
 * second empty page in a row (one is tolerated), the same items again under a fresh cursor, and [maxPages]. Such a
 * stream is [StreamEnd.CUT_SHORT] and must not be taken for complete.
 *
 * [CursorListingUnavailable] is a 404/405/501 on the first page only; all else propagates.
 */
internal suspend fun <T> pageCursorStream(
    stream: String,
    start: StreamPosition,
    fetch: suspend (cursor: String?) -> SyncPage<T>,
    onPage: suspend (items: List<T>, position: StreamPosition) -> Unit,
    maxPages: Int = MAX_STREAM_PAGES,
): StreamEnd {
    if (start.done) return StreamEnd.COMPLETE
    var position = start
    val asked = HashSet<String>()
    var emptyInARow = 0
    var previousItems: List<T>? = null
    var pages = 0
    while (true) {
        if (++pages > maxPages) {
            log.warn("The {} listing went on past {} pages in one pass: ending the stream, the listing is incomplete", stream, maxPages)
            return StreamEnd.CUT_SHORT
        }
        val sent = position.cursor
        if (sent != null) asked.add(sent)
        val page =
            try {
                fetch(sent)
            } catch (e: InternxtApiException) {
                if (sent == null && e.statusCode in ENDPOINT_MISSING_STATUSES) throw CursorListingUnavailable(stream, e)
                throw e
            }
        val next = page.nextCursor
        log.debug("Scanning {}: {} items on the page, next cursor {}", stream, page.items.size, if (next == null) "none" else "present")
        when {
            next == null -> {
                onPage(page.items, StreamPosition(done = true))
                return StreamEnd.COMPLETE
            }
            page.items.isEmpty() -> {
                emptyInARow++
                if (emptyInARow >= 2) {
                    log.warn("The {} listing returned a second empty page in a row: ending the stream, the listing is incomplete", stream)
                    return StreamEnd.CUT_SHORT
                }
                position = StreamPosition(cursor = next)
                onPage(page.items, position)
            }
            next in asked -> {
                log.warn("The {} listing returned a next cursor it was already asked for: ending the stream, the listing is incomplete", stream)
                onPage(page.items, position)
                return StreamEnd.CUT_SHORT
            }
            page.items == previousItems -> {
                log.warn("The {} listing returned the same page again under a new cursor: ending the stream, the listing is incomplete", stream)
                return StreamEnd.CUT_SHORT
            }
            else -> {
                emptyInARow = 0
                previousItems = page.items
                position = StreamPosition(cursor = next)
                onPage(page.items, position)
            }
        }
    }
}

/** One request of a stream: the first page names [updatedAt], a later one the [cursor] alone. A null [status] asks for every status. */
internal data class SyncRequest(
    val updatedAt: String?,
    val cursor: String?,
    val status: String?,
)

private fun requestFor(
    position: StreamPosition,
    cursor: String?,
): SyncRequest =
    if (position.unfiltered) {
        SyncRequest(updatedAt = position.since.takeIf { cursor == null }, cursor = cursor, status = null)
    } else {
        SyncRequest(updatedAt = SYNC_LISTING_START.takeIf { cursor == null }, cursor = cursor, status = SYNC_LISTING_STATUS)
    }

/**
 * [pageCursorStream] with a way out of a cursor the server cannot answer. Pages of an
 * [StreamPosition.unfiltered] position hold rows of every status, which the caller filters. [onPosition] persists a
 * position that changes without a page.
 *
 * A [failureKindOf] failure is recorded and propagates. The same one again on the same cursor (also after a restart)
 * switches to [unfilteredPositionAfter]. Failures of that stream, other kinds and first pages propagate unchanged.
 */
internal suspend fun <T> pageStreamWithFallback(
    stream: String,
    start: StreamPosition,
    fetch: suspend (request: SyncRequest) -> SyncPage<T>,
    onPage: suspend (items: List<T>, position: StreamPosition) -> Unit,
    onPosition: suspend (position: StreamPosition) -> Unit,
): StreamEnd {
    var from = start
    while (true) {
        var standing = from
        try {
            return pageCursorStream(
                stream = stream,
                start = from,
                fetch = { cursor -> fetch(requestFor(from, cursor)) },
                onPage = { items, at ->
                    standing = at.copy(unfiltered = from.unfiltered)
                    onPage(items, standing)
                },
            )
        } catch (e: InternxtApiException) {
            from = leaveCursorAfter(stream, standing, e, onPosition) ?: throw e
        }
    }
}

// Null: the stream stays where it is and [e] propagates.
private suspend fun leaveCursorAfter(
    stream: String,
    standing: StreamPosition,
    e: InternxtApiException,
    onPosition: suspend (StreamPosition) -> Unit,
): StreamPosition? {
    val kind = failureKindOf(e.statusCode)
    val cursor = standing.cursor
    if (kind == null || cursor == null || standing.unfiltered) return null
    val failed = standing.failedWith(kind)
    val times = failed.failure?.count ?: 0
    if (times >= FAILURES_BEFORE_FALLBACK) {
        val fallback = unfilteredPositionAfter(cursor)
        if (fallback != null) {
            LogPath.info(
                log,
                "The {} listing failed {} times in a row on the same cursor (updatedAt {}) with {}: leaving the cursor, " +
                    "continuing from updatedAt {} without the status filter and skipping the rows that are not live. Last error: {}: {}",
                stream,
                times,
                instantOfCursor(cursor),
                if (kind == "408") "HTTP 408" else "a server-side failure (HTTP ${e.statusCode})",
                fallback.since,
                e.nameAndStatus(),
                LogPath.atDebug(e.message),
            )
            onPosition(fallback)
            return fallback
        }
        log.warn("The {} listing failed {} times in a row on the same cursor, which cannot be read to continue without it", stream, times)
    }
    log.debug("The {} listing failed on its cursor (HTTP {}): recorded as failure {}", stream, e.statusCode, times)
    onPosition(failed)
    return null
}
