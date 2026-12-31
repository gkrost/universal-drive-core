package org.krost.unidrive.internxt

import io.ktor.client.*
import io.ktor.client.call.*
import io.ktor.client.plugins.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import io.ktor.utils.io.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.MissingFieldException
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.HttpDefaults
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.ViewRef
import org.krost.unidrive.http.ErrorBodyExcerpt
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.http.InFlightDedup
import org.krost.unidrive.http.RequestInFlight
import org.krost.unidrive.http.RequestMetricsSink
import org.krost.unidrive.http.RequestMetricsTap
import org.krost.unidrive.http.UploadProgress
import org.krost.unidrive.http.UploadTimeoutPolicy
import org.krost.unidrive.http.UploadWatchdogException
import org.krost.unidrive.http.UploadWatchdogLimits
import org.krost.unidrive.http.assertNotHtml
import org.krost.unidrive.http.currentPriority
import org.krost.unidrive.http.parseRetryAfterHeader
import org.krost.unidrive.http.progressTrackingFileBody
import org.krost.unidrive.http.progressTrackingFileRangeBody
import org.krost.unidrive.http.throttleWaitMs
import org.krost.unidrive.http.withUploadWatchdog
import org.krost.unidrive.internxt.model.*
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.util.HexFormat
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.coroutineContext

/**
 * Marks the coroutines of a drive enumeration. A GET inside one that fails to connect at all (status 0) keeps
 * retrying for up to [InternxtApiService.CONNECT_OUTAGE_BUDGET_MS] instead of the 2 s / 4 s ladder: one such
 * failure otherwise discards the whole listing, and the next attempt starts again at item 0. Other calls keep the
 * short ladder, and HTTP status errors are not affected.
 */
internal class EnumerationOutageRetry : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<EnumerationOutageRetry>
}

/**
 * A shard download ran into its whole-request time budget while still moving. Another attempt from byte 0 would use
 * it up again, so the shard retry ladder passes this on; the caller's next pass retries the file.
 */
internal class InternxtDownloadBudgetExhaustedException(
    message: String,
    cause: Throwable,
) : java.io.IOException(message, cause)

// One constructor parameter per test seam; a parameter object would only move them.
class InternxtApiService @Suppress("LongParameterList") constructor(
    private val config: InternxtConfig,
        // On a forced refresh [rejectedJwt] is the token of the refused request, so the auth layer can take a stored jwt
        // that already differs from it as fresh instead of rotating again.
    private val credentialsProvider: suspend (forceRefresh: Boolean, rejectedJwt: String?) -> InternxtCredentials,
        // Two budgets matching drive-desktop's `bottleneck` config:
        //   - Drive REST: maxConcurrency=2, minSpacing=500ms (1000ms in a storm), one slot reserved for user requests.
        //   - Bridge upload: maxConcurrency=4, minSpacing=0.
        // The spacing paces every call (awaitSlot). maxConcurrency is a real permit only where a caller takes it
        // (withPermit), which only the heavy Drive listings do. A background enumeration gets one of the two permits, so
        // its heavy listings run one after the other.
        // Order on the Drive REST surface: `retryOnTransient { withAuthRetry { budget.awaitSlot(); ... } }`. The budget
        // MUST stay innermost so every attempt re-acquires a slot, and `withAuthRetry` sits between so a 401 replay reuses
        // the current attempt's delay budget. Bridge calls use HTTP Basic auth and are not wrapped.
        // internal so a test can read it.
    internal val driveBudget: HttpRetryBudget =
        HttpRetryBudget(maxConcurrency = 2, minSpacingMs = 500, stormSpacingMs = 1_000, reservedForUserSlots = 1),
    private val bridgeBudget: HttpRetryBudget =
        HttpRetryBudget(maxConcurrency = 4, minSpacingMs = 0, stormSpacingMs = 0),
        // A parameter so that loopback tests can use a small one.
    private val listingSocketTimeoutMs: Long = LISTING_SOCKET_TIMEOUT_MS,
        // The daemon attaches its request-attempt recorder here; no sink, no metrics.
    private val requestMetrics: RequestMetricsTap = RequestMetricsTap(),
        // The attempts open now, for daemon.status's `requests` object; a parameter so that a test can read it.
    private val requestInFlight: RequestInFlight = RequestInFlight(),
        // Tests pass a client on a MockEngine. The token path's leaf is the profile name, so the request log lines carry
        // the account independent of the thread's MDC.
    private val httpClient: HttpClient = defaultHttpClient(requestMetrics, profile = config.tokenPath.fileName.toString(), inFlight = requestInFlight),
        // Limits of the shard PUT's write-progress watchdog; a parameter for loopback tests.
    private val shardPutWatchdog: UploadWatchdogLimits = UploadWatchdogLimits.DEFAULT,
        // How long a GET inside an [EnumerationOutageRetry] retries a connect failure with no response.
    private val connectOutageBudgetMs: Long = CONNECT_OUTAGE_BUDGET_MS,
) : AutoCloseable {
    private val log = LoggerFactory.getLogger(InternxtApiService::class.java)

        // The server's clock, from the `Date` header of the newest successful drive answer. var only for tests.
    internal var serverClock = ServerClock()

    fun attachRequestMetrics(sink: RequestMetricsSink?) {
        requestMetrics.sink = sink
    }

        /** Open calls and free and reserved budget slots, for daemon.status's `requests` object. Reads state only. */
    fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot =
        org.krost.unidrive.http.RequestStatusSnapshot(
            requestInFlight.snapshot(),
            mapOf("drive" to driveBudget.freeSlots(), "bridge" to bridgeBudget.freeSlots()),
            requestInFlight.totals(),
            mapOf("drive" to driveBudget.reservedSlots, "bridge" to bridgeBudget.reservedSlots),
        )

        /**
     * The server's clock now, advanced by the monotonic clock from the newest `Date` header ([ServerClock]), so a later
     * correction of the client's wall clock does not move it. Null when no answer has carried one.
     */
    internal fun serverNowOrNull(): java.time.Instant? = serverClock.nowOrNull()

    // An answer that names its age came from a cache and says nothing about the server's clock now.
    private fun noteServerTime(response: HttpResponse) {
        if (response.headers[HttpHeaders.Age] != null) return
        val raw = response.headers[HttpHeaders.Date] ?: return
        val server =
            try {
                java.time.ZonedDateTime
                    .parse(raw, java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME)
                    .toInstant()
            } catch (_: java.time.format.DateTimeParseException) {
                return
            }
        serverClock.observe(server)
    }

    companion object {
        /** Total backoff a connect failure inside an enumeration may wait before the call fails ([EnumerationOutageRetry]). */
        internal const val CONNECT_OUTAGE_BUDGET_MS: Long = 180_000L
        private const val OUTAGE_FIRST_DELAY_MS: Long = 2_000L
        private const val OUTAGE_MAX_DELAY_MS: Long = 30_000L

                /**
         * Bounds on a server's Retry-After hint in the throttle ladders, the provider's shard-commit ladder included.
         */
        internal const val MIN_THROTTLE_WAIT_MS: Long = 1_000L
        internal const val MAX_THROTTLE_WAIT_MS: Long = 60_000L

                /** Shard pointers one [getBridgeMirrors] query asks for; an object with more shards cannot be judged from it. */
        internal const val BRIDGE_MIRROR_LIMIT: Int = 3

                /** Safety bound of one paged per-folder stream. */
        internal const val MAX_LISTING_PAGES: Int = 10_000

                /** How often one offset-paged folder stream starts over because the folder changed while it was read. */
        internal const val MAX_OFFSET_RESTARTS: Int = 2

        /** The most files the server's recents route answers with; it refuses a larger limit. */
        internal const val MAX_RECENT_FILES: Int = 1000

        /** Rows asked per page of the favorites route; the server accepts 1 to 1000. */
        internal const val FAVORITES_PAGE_SIZE: Int = 1000

        /** How many references [listFavorites] returns at most; one more makes the list truncated. */
        internal const val MAX_FAVORITE_REFS: Int = 5_000

        /** How many references [listSharedByMe] returns at most; one more makes the list truncated. */
        internal const val MAX_SHARED_REFS: Int = 5_000

        internal fun defaultHttpClient(
            tap: RequestMetricsTap,
            engine: io.ktor.client.engine.HttpClientEngine? = null,
            profile: String? = null,
            inFlight: org.krost.unidrive.http.RequestInFlight? = null,
        ): HttpClient {
            val configure: io.ktor.client.HttpClientConfig<*>.() -> Unit = {
                install(HttpTimeout) {
                    connectTimeoutMillis = HttpDefaults.CONNECT_TIMEOUT_MS
                    socketTimeoutMillis = HttpDefaults.SOCKET_TIMEOUT_MS
                    requestTimeoutMillis = HttpDefaults.REQUEST_TIMEOUT_MS
                }
                                // Per-request correlation id, DEBUG request/response logging and the attempt metrics.
                install(org.krost.unidrive.http.RequestId) {
                    metrics = tap
                    this.inFlight = inFlight
                    provider = "internxt"
                    endpoints = InternxtEndpoints.classifier
                    this.profile = profile
                    serverRequestIdHeaders = listOf("x-request-id")
                }
            }
            return if (engine != null) HttpClient(engine, configure) else org.krost.unidrive.http.unidriveHttpClient(configure = configure)
        }

                // Ktor's request timeout runs until the end of the `execute` block, so the client's flat 600 s would cut a long
                // download that is still moving: take the larger of 600 s and the time at 50 KiB/s for the declared size.
                // Without a size the call is unbounded and the read-idle socket timeout is the only watchdog.
        internal fun downloadRequestTimeoutMs(declaredSize: Long?): Long =
            if (declaredSize == null || declaredSize <= 0L) {
                HttpTimeoutConfig.INFINITE_TIMEOUT_MS
            } else {
                UploadTimeoutPolicy.computeRequestTimeoutMs(declaredSize)
            }

        private val TRANSIENT_STATUSES = setOf(429, 500, 502, 503, 504)

                // What the write ladder ([retryOnTransient] without retryServerErrors) retries: neither a rate limit nor an
                // unavailable server carries a committed effect. A gateway can answer 500/502/504 after its origin committed the
                // write, so those are left to the caller's reconcile paths (file create). Calls that reconcile their own repeat
                // (deletes, trash), overwrite with the same bytes (PUT) or re-apply the same end state on the same uuid (renames,
                // moves) retry all of [TRANSIENT_STATUSES].
        private val RETRYABLE_WRITE_STATUSES = setOf(429, 503)

                // Cloudflare's answers for an origin that did not answer (520 to 524). A GET treats them like 502/503/504 and
                // ends them as a 503, which the callers' fallbacks act on.
        private val GATEWAY_ORIGIN_ERRORS = setOf(520, 521, 522, 523, 524)

        // Answered after the gateway has waited for the origin for about two minutes: the same request gets the same answer.
        private const val GATEWAY_ORIGIN_TIMEOUT = 524

        private fun gatewayOriginErrorName(status: Int): String =
            when (status) {
                520 -> "the origin returned an unknown error"
                521 -> "the origin is down"
                522 -> "the connection to the origin timed out"
                523 -> "the origin is unreachable"
                else -> "the origin timed out"
            }

                // The gateway's own status and body stay in the cause, its Retry-After on the exception.
        private fun gatewayUnavailable(
            e: InternxtApiException,
            url: String,
            elapsedMs: Long?,
        ): InternxtApiException =
            InternxtApiException(
                "the gateway answered ${e.statusCode} (${gatewayOriginErrorName(e.statusCode)}) for GET $url" +
                    (elapsedMs?.let { " after ${String.format(java.util.Locale.ROOT, "%.1f s", it / 1000.0)}" } ?: ""),
                503,
                requestId = e.requestId,
                retryAfterMs = e.retryAfterMs,
                cause = e,
            )

                // The integer seconds of `"retry_after"` in Cloudflare / Internxt JSON error bodies.
        private val RETRY_AFTER_REGEX = Regex(""""retry_after"\s*:\s*(\d+)""")

                // The place a kotlinx decoding error names: field names and indices only.
        private val JSON_PATH = Regex("""at path:? (\$[A-Za-z0-9_.\[\]]*)""")

        internal fun listingQueryParams(
            updatedAt: String?,
            limit: Int,
            offset: Int,
            status: String = "ALL",
            sort: String = "uuid",
        ): Map<String, String> {
            val params =
                mutableMapOf(
                    "status" to status,
                    "limit" to limit.toString(),
                    "offset" to offset.toString(),
                    "sort" to sort,
                    "order" to "ASC",
                )
            if (updatedAt != null) params["updatedAt"] = updatedAt
            return params
        }

                // The socket timeout of the listings. Seen: a whole-drive offset page takes 25-56 s, and a flat folder of
                // 29,000 files needed 106 s and 31 MB in one body, so getFolderContents uses it too. Every Drive REST call goes
                // through the Cloudflare gateway, which answers its own 524 at about 125 s, so this only bounds a connection
                // that hangs without any answer.
        internal const val LISTING_SOCKET_TIMEOUT_MS: Long = 150_000

                // Floor of the shard PUT's outer safety net: only an upload slower than this on average is cut while it moves.
        private const val OVH_PUT_MIN_THROUGHPUT_BPS: Long = 10L * 1024

                // A shard PUT has no minimum-throughput read timeout: it cut every large upload on a slow link at the same point
                // and each retry restarted from byte 0. It runs under the write-progress watchdog (UploadProgressWatchdog.kt),
                // which cuts only a body that stopped moving or a server that does not answer.

        private const val SHARD_PUT = "Shard upload"

                // How often a running shard PUT reports the bytes it has sent.
        const val SHARD_PROGRESS_INTERVAL_MS = 250L
    }

    private val json = InternxtJson
    private val baseUrl = config.apiBaseUrl

        // One InFlightDedup per call site: concurrent walks over overlapping subtrees share one round-trip.
    internal val folderContentsDedup = InFlightDedup<String, FolderContentResponse>()

        // Every Drive answer that carries files records them, so a download of a listed file can skip the meta call.
    internal val fileHints = FileContentHints()
    internal val trashedFolders = RecentlyTrashedFolders()
    internal val fileMetaDedup = InFlightDedup<String, InternxtFile>()
    internal val folderMetaDedup = InFlightDedup<String, InternxtFolder>()
    internal val listFilesDedup = InFlightDedup<String, List<InternxtFile>>()
    internal val listFoldersDedup = InFlightDedup<String, List<InternxtFolder>>()

    suspend fun getFolderContents(folderUuid: String): FolderContentResponse =
        folderContentsDedup.load(folderUuid, currentPriority()) {
            val body = authenticatedGet("$baseUrl/folders/content/$folderUuid", socketTimeoutMs = listingSocketTimeoutMs)
            json.decodeFromString<FolderContentResponse>(body).also { fileHints.recordAll(it.files) }
        }

    internal val folderContentsPagedDedup = InFlightDedup<String, FolderContentResponse>()

        /**
     * The paged per-folder listing, the fallback for a folder whose combined content call fails or cannot fit the
     * gateway (29k files need about 105 s in one 30 MB body and the gateway cuts at about 125 s).
     *
     * Primary: the cursor endpoints `GET /folders/v2/content/{uuid}/folders` and `/files` (`order`, `cursor`, `limit`
     * 50..1000; `nextCursor` null on the last page), which serve only existing items in the shape of the combined call.
     *
     * Only on a 404 or 405 (a gateway without the route) does a stream fall back to the deprecated offset endpoints
     * `GET /folders/content/{uuid}/...`, which require `limit` 1..50. Any other client error propagates: the request
     * would be rejected the same way again.
     */
    suspend fun getFolderContentsPaged(folderUuid: String): FolderContentResponse =
        folderContentsPagedDedup.load(folderUuid, currentPriority()) {
            val folders =
                cursorStreamOrOffsetFallback(
                    folderUuid,
                    "folders",
                    { it.uuid },
                    { parseFoldersSyncPage(it) },
                ) { json.decodeFromString<PagedFolderFoldersResponse>(it).folders }
            val files =
                cursorStreamOrOffsetFallback(
                    folderUuid,
                    "files",
                    { it.uuid },
                    { parseFilesSyncPage(it) },
                ) { json.decodeFromString<PagedFolderFilesResponse>(it).files }
            fileHints.recordAll(files)
            FolderContentResponse(children = folders, files = files)
        }

    internal val childFoldersPagedDedup = InFlightDedup<String, List<InternxtFolder>>()

        /**
     * The child FOLDERS of a folder through the paged listing alone, for the second look at a path segment the combined
     * call did not show. The result is the complete list, never a first page: a stream that cannot end fails. The files
     * stream is not read, as the walk never needs it.
     */
    suspend fun getChildFoldersPaged(folderUuid: String): List<InternxtFolder> =
        childFoldersPagedDedup.load(folderUuid, currentPriority()) {
            cursorStreamOrOffsetFallback(
                folderUuid,
                "folders",
                { it.uuid },
                { parseFoldersSyncPage(it) },
            ) { json.decodeFromString<PagedFolderFoldersResponse>(it).folders }
        }

    private suspend fun <T> cursorStreamOrOffsetFallback(
        folderUuid: String,
        stream: String,
        uuidOf: (T) -> String,
        parseCursorPage: (String) -> SyncPage<T>,
        parseOffsetPage: (String) -> List<T>,
    ): List<T> =
        try {
            cursorFolderStream(folderUuid, stream, uuidOf, parseCursorPage)
        } catch (e: InternxtApiException) {
            if (e.statusCode != 404 && e.statusCode != 405) throw e
            log.warn(
                "The cursor listing of the {} of folder {} answered {}; using the offset endpoint with {} per page",
                stream,
                folderUuid,
                e.statusCode,
                InternxtConfig.FOLDER_CONTENT_OFFSET_PAGE_SIZE,
            )
            offsetFolderStream(folderUuid, stream, uuidOf, parseOffsetPage)
        }

        // One stream of the cursor listing: pages until one names no next cursor. A server that ignores the cursor would
        // serve the same page for ever, so a repeated first item, the sent cursor named again or more than
        // [MAX_LISTING_PAGES] fail the stream with a 503 (the walk reports the folder as incomplete).
    private suspend fun <T> cursorFolderStream(
        folderUuid: String,
        stream: String,
        uuidOf: (T) -> String,
        parse: (String) -> SyncPage<T>,
    ): List<T> {
        val items = ArrayList<T>()
        var cursor: String? = null
        var previousFirst: String? = null
        var pages = 0
        while (true) {
            val params = linkedMapOf("order" to "ASC", "limit" to InternxtConfig.FOLDER_CONTENT_CURSOR_PAGE_SIZE.toString())
            cursor?.let { params["cursor"] = it }
            val body =
                authenticatedGet(
                    "$baseUrl/folders/v2/content/$folderUuid/$stream",
                    params,
                    socketTimeoutMs = listingSocketTimeoutMs,
                )
            val page = parse(body)
            val first = page.items.firstOrNull()?.let(uuidOf)
            val next = page.nextCursor
            val broken =
                when {
                    ++pages > MAX_LISTING_PAGES -> "exceeded $MAX_LISTING_PAGES pages without ending"
                    first != null && first == previousFirst ->
                        "returned the same page twice (cursor $cursor): the server does not honour the cursor"
                    next != null && next == cursor -> "named the cursor it was given again ($next): the listing cannot advance"
                    else -> null
                }
            if (broken != null) {
                throw InternxtApiException("The cursor $stream listing of folder $folderUuid $broken, so it cannot be completed", statusCode = 503)
            }
            previousFirst = first ?: previousFirst
            items.addAll(page.items)
            if (next == null) return items
            cursor = next
        }
    }

        // One stream of the deprecated offset listing. The server may serve fewer items than `limit`, so a short page is no
        // sign of the last one.
        //
        // An offset counts positions in a list that can change between two pages: when an earlier item is removed, the item
        // at the page boundary is never served. So the pages overlap by one, and each must start with the previous page's
        // last item. If one does not, the folder changed: start over, at most [MAX_OFFSET_RESTARTS] times. A page of the
        // overlap item alone is no proof of the end; the position after it is asked once, and only an empty answer ends the
        // stream. Everything else (a server ignoring `offset`, too many pages or restarts) fails as incomplete (503), never
        // a prefix answered as complete.
    @Suppress("ThrowsCount") // One exit per broken-listing reason, each with its own message.
    private suspend fun <T> offsetFolderStream(
        folderUuid: String,
        stream: String,
        uuidOf: (T) -> String,
        parse: (String) -> List<T>,
    ): List<T> {
        val items = ArrayList<T>()
        var offset = 0
        var previousFirst: String? = null
        var last: String? = null
        var pages = 0
        var restarts = 0
        suspend fun pageAt(at: Int): List<T> =
            parse(
                authenticatedGet(
                    "$baseUrl/folders/content/$folderUuid/$stream",
                    linkedMapOf(
                        "limit" to InternxtConfig.FOLDER_CONTENT_OFFSET_PAGE_SIZE.toString(),
                        "offset" to at.toString(),
                        "sort" to "uuid",
                        "order" to "ASC",
                    ),
                    socketTimeoutMs = listingSocketTimeoutMs,
                ),
            )
        while (true) {
            val page = pageAt(offset)
            if (++pages > MAX_LISTING_PAGES) {
                throw InternxtApiException(
                    "The paged $stream listing of folder $folderUuid exceeded $MAX_LISTING_PAGES pages without ending",
                    statusCode = 503,
                )
            }
            val first = page.firstOrNull()?.let(uuidOf)
            if (last == null) {
                if (first == null) return items
            } else if (first != last) {
                if (first != null && first == previousFirst) {
                    throw InternxtApiException(
                        "The paged $stream listing of folder $folderUuid returned the same page twice (offset $offset): " +
                            "the server does not honour the offset, so the listing cannot be completed",
                        statusCode = 503,
                    )
                }
                if (++restarts > MAX_OFFSET_RESTARTS) {
                    throw InternxtApiException(
                        "The paged $stream listing of folder $folderUuid changed while it was read $restarts times " +
                            "(offset $offset no longer starts with the last item read), so the listing cannot be completed",
                        statusCode = 503,
                    )
                }
                log.info("The paged {} listing of folder {} changed while it was read; reading it again", stream, folderUuid)
                items.clear()
                offset = 0
                previousFirst = null
                last = null
                continue
            } else if (page.size == 1) {
                                // The overlap item alone: ask once by position; an empty page is the end, an item there is a listing
                                // this stream cannot finish.
                if (++pages > MAX_LISTING_PAGES) {
                    throw InternxtApiException(
                        "The paged $stream listing of folder $folderUuid exceeded $MAX_LISTING_PAGES pages without ending",
                        statusCode = 503,
                    )
                }
                if (pageAt(offset + 1).isEmpty()) return items
                throw InternxtApiException(
                    "The paged $stream listing of folder $folderUuid serves one item at a time after offset $offset, " +
                        "and items follow it, so the listing cannot be completed",
                    statusCode = 503,
                )
            }
            previousFirst = first
            items.addAll(if (last == null) page else page.subList(1, page.size))
            last = uuidOf(page.last())
            offset += page.size - 1
        }
    }

    suspend fun listFiles(
        updatedAt: String? = null,
        limit: Int = InternxtConfig.LISTING_PAGE_SIZE,
        offset: Int = 0,
        status: String = "ALL",
        sort: String = "uuid",
    ): List<InternxtFile> =
        listFilesDedup.load("$updatedAt|$limit|$offset|$status|$sort", currentPriority()) {
            val body =
                authenticatedGet(
                    "$baseUrl/files",
                    listingQueryParams(updatedAt, limit, offset, status, sort),
                    socketTimeoutMs = listingSocketTimeoutMs,
                )
            json.decodeFromString<List<InternxtFile>>(body).also(fileHints::recordAll)
        }

    suspend fun listFolders(
        updatedAt: String? = null,
        limit: Int = InternxtConfig.LISTING_PAGE_SIZE,
        offset: Int = 0,
        status: String = "ALL",
        sort: String = "uuid",
    ): List<InternxtFolder> =
        listFoldersDedup.load("$updatedAt|$limit|$offset|$status|$sort", currentPriority()) {
            val body =
                authenticatedGet(
                    "$baseUrl/folders",
                    listingQueryParams(updatedAt, limit, offset, status, sort),
                    socketTimeoutMs = listingSocketTimeoutMs,
                )
            json.decodeFromString<List<InternxtFolder>>(body)
        }

        // The cursor listings of a full enumeration. The first page names [updatedAt], every later page only the [cursor]
        // of the page before, with the same status and limit; the server refuses a cursor sent with another status than
        // it was issued for. A null [status] sends no filter: rows then name their own status.
    suspend fun getFoldersSync(
        updatedAt: String?,
        cursor: String?,
        status: String? = SYNC_LISTING_STATUS,
        limit: Int = InternxtConfig.SYNC_PAGE_SIZE,
    ): SyncPage<InternxtFolder> =
        parseFoldersSyncPage(
            authenticatedGet(
                "$baseUrl/folders/sync",
                syncQueryParams(updatedAt, cursor, status, limit),
                socketTimeoutMs = listingSocketTimeoutMs,
            ),
            rowsCarryStatus = status == null,
        )

    suspend fun getFilesSync(
        updatedAt: String?,
        cursor: String?,
        status: String? = SYNC_LISTING_STATUS,
        limit: Int = InternxtConfig.SYNC_PAGE_SIZE,
    ): SyncPage<InternxtFile> =
        parseFilesSyncPage(
            authenticatedGet(
                "$baseUrl/files/sync",
                syncQueryParams(updatedAt, cursor, status, limit),
                socketTimeoutMs = listingSocketTimeoutMs,
            ),
            rowsCarryStatus = status == null,
        ).also { fileHints.recordAll(it.items) }

    suspend fun getFileMeta(uuid: String): InternxtFile =
        fileMetaDedup.load(uuid, currentPriority()) {
            val body = authenticatedGet("$baseUrl/files/$uuid/meta")
            json.decodeFromString<InternxtFile>(body).also(fileHints::record)
        }

        // An unreadable 200 body comes back the same on every attempt: not retried, told apart from HTTP errors.
    suspend fun getFolderMeta(uuid: String): InternxtFolder =
        folderMetaDedup.load(uuid, currentPriority()) {
            val reply = authenticatedGetReply("$baseUrl/folders/$uuid/meta")
            try {
                json.decodeFromString<InternxtFolder>(reply.body)
            } catch (e: SerializationException) {
                throw InternxtUnreadableResponse("The meta of folder $uuid cannot be read: ${unreadableReason(e)}", reply.requestId)
            }
        }

        // Never the decoder's message or the exception as a cause: both quote the body, which holds names, ids and, on
        // some routes, keys.
    @OptIn(ExperimentalSerializationApi::class) // MissingFieldException.missingFields: names of fields only
    private fun unreadableReason(e: SerializationException): String {
        if (e is MissingFieldException) return "a required field is missing: ${e.missingFields.joinToString()}"
        val at = JSON_PATH.find(e.message.orEmpty())?.groupValues?.get(1)
        return if (at == null) e.javaClass.simpleName else "${e.javaClass.simpleName} at $at"
    }

        // `GET /backup/deviceAsFolder`: each backup device is a folder without a parent. Null when the account has no
        // backups (400 while backups are not enabled, 404 from a gateway without the route). The GET stays outside the
        // connect-outage budget and records no throttle: a failure must not stall a gather or open the storm circuit.
    internal suspend fun getBackupDevices(): List<BackupDevice>? {
        val body =
            try {
                withContext(coroutineContext.minusKey(EnumerationOutageRetry)) {
                    measurementGet("$baseUrl/backup/deviceAsFolder")
                }
            } catch (e: InternxtApiException) {
                if (e.statusCode == 400 || e.statusCode == 404) return null
                throw e
            }
        return json.decodeFromString<List<BackupDevice>>(body)
    }

        // One attempt: no outage schedule, no retry ladder, no throttle or I/O-retry count. A 401 is still refreshed once.
        // Ends on the same statuses as [authenticatedGetReply] (0 connect failure, 503 closed before any response).
    private suspend fun measurementGet(url: String): String =
        withAuthRetry { creds ->
            driveBudget.awaitSlot()
            try {
                val response =
                    httpClient.get(url) {
                        applyAuth(creds)
                    }
                checkResponse(response)
                driveBudget.recordSuccess()
                response.bodyAsText()
            } catch (e: java.io.IOException) {
                val closed = e.cutBeforeResponse()
                throw InternxtApiException(
                    if (closed) "Server closed connection for GET $url" else "Connection error for GET $url",
                    if (closed) 503 else 0,
                    cause = e,
                )
            }
        }

        /**
     * What the account shares by itself: `GET /sharings/folders` and `/files`, paged until a short page. Each route
     * answers both directions, so only live items with `sharedWithMe == false` count, once each by uuid (the server's
     * paging has no stable order: a page can repeat an item and skip one), at most [MAX_SHARED_REFS]. A 404 or 405 on
     * a route's first page is [SharedByMe.Unsupported]. A page that cannot be read or a server that does not advance
     * fails the call with no partial list; the requested route's array is required on every page, so an answer that
     * listed nothing is never taken for complete.
     *
     * These answers carry credentials, keys and tokens per item. Nothing here reads them, and nothing here may print
     * the body of an answer.
     */
    internal suspend fun listSharedByMe(): SharedByMe {
        val collected = SharedRefCollector(MAX_SHARED_REFS)
        for (isFolder in listOf(true, false)) {
            var page = 0
            while (true) {
                val items = sharingsPage(isFolder, page) ?: return SharedByMe.Unsupported
                val fresh = collected.offer(items, isFolder)
                if (collected.truncated) return collected.result()
                if (isFolder && collected.foldersFull) break
                if (items.size < InternxtConfig.SHARINGS_PAGE_SIZE) break
                if (fresh == 0) {
                    throw InternxtApiException(
                        "The sharings ${sharingsRoute(isFolder)} listing returned page $page without a single new item: " +
                            "the server does not honour the page, so the listing cannot be completed",
                        statusCode = 503,
                    )
                }
                if (++page >= MAX_LISTING_PAGES) {
                    throw InternxtApiException(
                        "The sharings ${sharingsRoute(isFolder)} listing exceeded $MAX_LISTING_PAGES pages without ending",
                        statusCode = 503,
                    )
                }
            }
        }
        return collected.result()
    }

        /**
     * `GET /files/recents?limit=<n>`: the files changed most recently (the server's window of seven days), newest
     * first. The uuids of the live ones; null on a 404 or 405. [limit] is clamped to 1..1000, as the server answers
     * 400 outside it.
     */
    internal suspend fun listRecentFiles(limit: Int): List<String>? {
        val params = linkedMapOf("limit" to limit.coerceIn(1, MAX_RECENT_FILES).toString())
        val body =
            try {
                authenticatedGet("$baseUrl/files/recents", params)
            } catch (e: InternxtApiException) {
                if (e.statusCode == 404 || e.statusCode == 405) return null
                throw e
            }
        return json.decodeFromString<List<InternxtFile>>(body)
            .filter { !it.deleted && !it.removed && it.status == "EXISTS" }
            .map { it.uuid }
            .distinct()
    }

    /** What [listFavorites] kept: the uuids of the live favorites, folders first, and whether the cap cut the list. */
    internal class FavoriteList(
        val refs: List<ViewRef>,
        val truncated: Boolean,
    )

        /**
     * `GET /favorites?type=folder|file`, one offset-paged stream per type (folders first), until a short page. Live
     * items only, once each by uuid (offset paging over a changing list can repeat or skip one), at most
     * [MAX_FAVORITE_REFS] per type so folders never crowd out files. Null on a 404 or 405 on a stream's first page.
     */
    internal suspend fun listFavorites(includeFolders: Boolean): FavoriteList? {
        val collected = FavoriteCollector()
        for (isFolder in if (includeFolders) listOf(true, false) else listOf(false)) {
            var offset = 0
            var pages = 0
            while (true) {
                val rows = favoritesPage(isFolder, offset) ?: return null
                if (!collected.offer(rows, isFolder)) break
                if (rows.size < FAVORITES_PAGE_SIZE) break
                offset += rows.size
                if (++pages >= MAX_LISTING_PAGES) {
                    throw InternxtApiException("The favorites listing exceeded $MAX_LISTING_PAGES pages without ending", statusCode = 503)
                }
            }
        }
        return FavoriteList(collected.refs.values.toList(), collected.truncated)
    }

        // Once each by uuid; truncated once a live item beyond its type's cap turns up.
    private class FavoriteCollector {
        val refs = LinkedHashMap<String, ViewRef>()
        private val seen = HashSet<String>()
        private var folders = 0
        private var files = 0
        var truncated = false
            private set

                /** Takes one page; false when the stream is full and must not be read further. */
        fun offer(
            rows: List<FavoriteRow>,
            isFolder: Boolean,
        ): Boolean {
            for (row in rows) {
                if (!seen.add(row.uuid) || !row.live) continue
                if ((if (isFolder) folders else files) >= MAX_FAVORITE_REFS) {
                    truncated = true
                    return false
                }
                if (isFolder) folders++ else files++
                refs[row.uuid] = ViewRef(row.uuid, isFolder)
            }
            return true
        }
    }

    private class FavoriteRow(
        val uuid: String,
        val live: Boolean,
    )

        // Null on a 404 or 405 on the first page.
    private suspend fun favoritesPage(
        isFolder: Boolean,
        offset: Int,
    ): List<FavoriteRow>? {
        val params =
            linkedMapOf(
                "type" to if (isFolder) "folder" else "file",
                "limit" to FAVORITES_PAGE_SIZE.toString(),
                "offset" to offset.toString(),
                "sort" to "uuid",
                "order" to "ASC",
            )
        val body =
            try {
                authenticatedGet("$baseUrl/favorites", params)
            } catch (e: InternxtApiException) {
                if (offset == 0 && (e.statusCode == 404 || e.statusCode == 405)) return null
                throw e
            }
        return if (isFolder) {
            json.decodeFromString<List<InternxtFolder>>(body).map { FavoriteRow(it.uuid, !it.deleted && !it.removed) }
        } else {
            json.decodeFromString<List<InternxtFile>>(body).map { FavoriteRow(it.uuid, !it.deleted && !it.removed && it.status == "EXISTS") }
        }
    }

    private fun sharingsRoute(isFolder: Boolean): String = if (isFolder) "folders" else "files"

        // Null on a 404 or 405 on page 0.
    private suspend fun sharingsPage(
        isFolder: Boolean,
        page: Int,
    ): List<SharedItemWire>? {
        val route = sharingsRoute(isFolder)
        val params = linkedMapOf("page" to page.toString(), "perPage" to InternxtConfig.SHARINGS_PAGE_SIZE.toString())
        val reply =
            try {
                authenticatedGetReply("$baseUrl/sharings/$route", params)
            } catch (e: InternxtApiException) {
                if (page == 0 && (e.statusCode == 404 || e.statusCode == 405)) return null
                throw e
            }
        return decodeSharingsPage(reply, isFolder, route, page)
    }

        // The requested route's array is required: a missing or null one is an unreadable answer, not an empty page that
        // would end a "complete" listing. An empty array is a valid empty page.
    private fun decodeSharingsPage(
        reply: GetReply,
        isFolder: Boolean,
        route: String,
        page: Int,
    ): List<SharedItemWire> {
        val answer = readSharingsAnswer(reply, route, page)
        return (if (isFolder) answer.folders else answer.files)
            ?: throw unreadableSharingsPage(reply, route, page, "the $route array is missing or null")
    }

        // Never the decoder's message or the exception as a cause: they quote the body, which holds the secrets.
    @OptIn(ExperimentalSerializationApi::class) // MissingFieldException.missingFields: names of fields only
    @Suppress("SwallowedException")
    private fun readSharingsAnswer(
        reply: GetReply,
        route: String,
        page: Int,
    ): SharedItemsPageWire =
        try {
            json.decodeFromString<SharedItemsPageWire>(reply.body)
        } catch (e: MissingFieldException) {
            throw unreadableSharingsPage(reply, route, page, "a required field is missing: ${e.missingFields.joinToString()}")
        } catch (e: SerializationException) {
            throw unreadableSharingsPage(reply, route, page, e.javaClass.simpleName)
        }

    private fun unreadableSharingsPage(
        reply: GetReply,
        route: String,
        page: Int,
        what: String,
    ) = InternxtUnreadableResponse("The sharings $route listing (page $page) cannot be read: $what", reply.requestId)

    suspend fun createFile(
        bucket: String,
        folderUuid: String,
        plainName: String,
        size: Long,
        type: String?,
        fileId: String? = null,
                // Without it the server stamps the upload time.
        modificationTime: java.time.Instant? = null,
    ): InternxtFile =
        retryOnTransient {
            withAuthRetry { creds ->
                val answer =
                    budgeted(driveBudget) {
                        val requestBody =
                            kotlinx.serialization.json.buildJsonObject {
                                put("bucket", kotlinx.serialization.json.JsonPrimitive(bucket))
                                put("folderUuid", kotlinx.serialization.json.JsonPrimitive(folderUuid))
                                put("plainName", kotlinx.serialization.json.JsonPrimitive(plainName))
                                put("size", kotlinx.serialization.json.JsonPrimitive(size))
                                put("encryptVersion", kotlinx.serialization.json.JsonPrimitive("03-aes"))
                                if (type != null) put("type", kotlinx.serialization.json.JsonPrimitive(type))
                                if (fileId != null) put("fileId", kotlinx.serialization.json.JsonPrimitive(fileId))
                                if (modificationTime != null) {
                                    put("modificationTime", kotlinx.serialization.json.JsonPrimitive(modificationTime.toString()))
                                }
                            }
                        val response =
                            httpClient.post("$baseUrl/files") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(requestBody.toString())
                            }
                        checkResponse(response)
                        response
                    }
                json.decodeFromString<InternxtFile>(answer.bodyAsText()).also(fileHints::record)
            }
        }

        /**
     * Replaces a file's content in place (`PUT /files/{uuid}`): `fileId` (new bucket entry), `size` and optionally
     * `modificationTime`; bucket, encrypted name, parent and encryptVersion stay, as does the uuid. `fileId` is
     * required when `size > 0` and must be absent for an empty file, which has no bucket entry.
     *
     * A repeat writes the same bytes in place, so a 500/502/504 is retried too.
     */
    suspend fun replaceFile(
        uuid: String,
        size: Long,
        fileId: String?,
        modificationTime: java.time.Instant? = null,
    ): InternxtFile =
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                val answer =
                    budgeted(driveBudget) {
                        val requestBody =
                            kotlinx.serialization.json.buildJsonObject {
                                if (fileId != null) put("fileId", kotlinx.serialization.json.JsonPrimitive(fileId))
                                put("size", kotlinx.serialization.json.JsonPrimitive(size))
                                if (modificationTime != null) {
                                    put("modificationTime", kotlinx.serialization.json.JsonPrimitive(modificationTime.toString()))
                                }
                            }
                        val response =
                            httpClient.put("$baseUrl/files/$uuid") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(requestBody.toString())
                            }
                        checkResponse(response)
                        response
                    }
                json.decodeFromString<InternxtFile>(answer.bodyAsText()).also(fileHints::record)
            }
        }

        /**
     * Creates up to 5 folders under one parent (`POST /folders`, bulk form). The bulk 200 answer is not documented in
     * the swagger, so `{result: [...]}` and the shapes below are tried. A 409 answers `{message, existentFolders}`
     * (names, not uuids) with no per-item partial success; the caller recovers. Only `plainName` is sent, as the
     * official CLI and SDK do.
     */
    suspend fun createFoldersBatch(
        parentUuid: String,
        items: List<String>,
    ): List<InternxtFolder> {
        require(items.isNotEmpty()) { "createFoldersBatch requires at least one item" }
        require(items.size <= 5) { "POST /folders bulk form is server-capped at 5; got ${items.size}" }
                // Same ladder as [createFolder]: the retry after a committed answer is reconciled by the caller.
        return retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                val answer =
                    budgeted(driveBudget) {
                        val requestBody =
                            kotlinx.serialization.json.buildJsonObject {
                                put("parentFolderUuid", kotlinx.serialization.json.JsonPrimitive(parentUuid))
                                put(
                                    "folders",
                                    kotlinx.serialization.json.buildJsonArray {
                                        items.forEach { plainName ->
                                            add(
                                                kotlinx.serialization.json.buildJsonObject {
                                                    put("plainName", kotlinx.serialization.json.JsonPrimitive(plainName))
                                                },
                                            )
                                        }
                                    },
                                )
                            }
                        val response =
                            httpClient.post("$baseUrl/folders") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(requestBody.toString())
                            }
                        checkResponse(response)
                        response
                    }
                                // `{result: [FolderDto]}`, `{folders: [...]}` or a bare array.
                val text = answer.bodyAsText()
                val rootElement = json.parseToJsonElement(text)
                val arr =
                    when {
                        rootElement is kotlinx.serialization.json.JsonObject && "result" in rootElement ->
                            rootElement["result"]!!
                        rootElement is kotlinx.serialization.json.JsonObject && "folders" in rootElement ->
                            rootElement["folders"]!!
                        rootElement is kotlinx.serialization.json.JsonArray ->
                            rootElement
                        else ->
                            throw InternxtApiException(
                                "createFoldersBatch: unexpected answer shape (no result/folders array): ${text.take(200)}",
                                statusCode = 0,
                            )
                    }
                json.decodeFromJsonElement(
                    kotlinx.serialization.builtins.ListSerializer(InternxtFolder.serializer()),
                    arr,
                )
            }
        }
    }

    suspend fun createFolder(
        parentUuid: String,
        plainName: String,
    ): InternxtFolder =
                // A 500/502/504 may follow a committed create; the caller adopts the one live folder of the name on 409.
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                val answer =
                    budgeted(driveBudget) {
                        val requestBody =
                            kotlinx.serialization.json.buildJsonObject {
                                put("parentFolderUuid", kotlinx.serialization.json.JsonPrimitive(parentUuid))
                                put("plainName", kotlinx.serialization.json.JsonPrimitive(plainName))
                            }
                        val response =
                            httpClient.post("$baseUrl/folders") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(requestBody.toString())
                            }
                        checkResponse(response)
                        response
                    }
                json.decodeFromString<InternxtFolder>(answer.bodyAsText())
            }
        }

        /**
     * Renames a file (`PUT /files/{uuid}/meta`). The endpoint takes no encrypted `name`, which therefore stays stale
     * after a rename: nothing may rely on it for paths, the engine resolves by `plainName`.
     */
    suspend fun renameFile(
        uuid: String,
        plainName: String,
        type: String?,
    ): InternxtFile =
                // Retrying a 500/502/504 is safe: the same update on the same uuid re-applies the same end state. A 404 on a
                // repeat means the file was deleted between the attempts, and propagates.
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                val answer =
                    budgeted(driveBudget) {
                        val requestBody =
                            kotlinx.serialization.json.buildJsonObject {
                                put("plainName", kotlinx.serialization.json.JsonPrimitive(plainName))
                                                                // The server requires type; an empty string is valid for extensionless files.
                                put("type", kotlinx.serialization.json.JsonPrimitive(type ?: ""))
                            }
                        val response =
                            httpClient.put("$baseUrl/files/$uuid/meta") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(requestBody.toString())
                            }
                        checkResponse(response)
                        response
                    }
                json.decodeFromString<InternxtFile>(answer.bodyAsText()).also(fileHints::record)
            }
        }

        /** Renames a folder (`PUT /folders/{uuid}/meta`); the encrypted-name caveat of [renameFile] applies. */
    suspend fun renameFolder(
        uuid: String,
        plainName: String,
    ): InternxtFolder =
                // Retried like [renameFile]; a repeat's 404 is a folder deleted between the attempts and propagates.
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                val answer =
                    budgeted(driveBudget) {
                        val requestBody =
                            kotlinx.serialization.json.buildJsonObject {
                                put("plainName", kotlinx.serialization.json.JsonPrimitive(plainName))
                            }
                        val response =
                            httpClient.put("$baseUrl/folders/$uuid/meta") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(requestBody.toString())
                            }
                        checkResponse(response)
                        response
                    }
                json.decodeFromString<InternxtFolder>(answer.bodyAsText())
            }
        }

    suspend fun moveFile(
        uuid: String,
        destinationFolderUuid: String,
    ): InternxtFile =
                // Safe to retry: the same destination on the same uuid, which a move leaves live (the provider's cross-folder
                // legs compose on that). A repeat's 404 is a file deleted between the attempts and propagates.
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                val answer =
                    budgeted(driveBudget) {
                        val requestBody =
                            kotlinx.serialization.json.buildJsonObject {
                                put("destinationFolder", kotlinx.serialization.json.JsonPrimitive(destinationFolderUuid))
                            }
                        val response =
                            httpClient.patch("$baseUrl/files/$uuid") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(requestBody.toString())
                            }
                        checkResponse(response)
                        response
                    }
                json.decodeFromString<InternxtFile>(answer.bodyAsText()).also(fileHints::record)
            }
        }

    suspend fun moveFolder(
        uuid: String,
        destinationFolderUuid: String,
    ): InternxtFolder =
                // Retried like [moveFile]; a repeat's 404 is a folder deleted between the attempts and propagates.
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                val answer =
                    budgeted(driveBudget) {
                        val requestBody =
                            kotlinx.serialization.json.buildJsonObject {
                                put("destinationFolder", kotlinx.serialization.json.JsonPrimitive(destinationFolderUuid))
                            }
                        val response =
                            httpClient.patch("$baseUrl/folders/$uuid") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(requestBody.toString())
                            }
                        checkResponse(response)
                        response
                    }
                json.decodeFromString<InternxtFolder>(answer.bodyAsText())
            }
        }

    suspend fun deleteFile(uuid: String) {
                // 404 is already gone, handled before checkResponse. A repeat of a committed 500/502/504 answers that same 404,
                // so the 5xx are retried too.
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                budgeted(driveBudget) {
                    val response =
                        httpClient.delete("$baseUrl/files/$uuid") {
                            applyAuth(creds)
                        }
                    if (response.status != HttpStatusCode.NotFound) checkResponse(response)
                }
            }
        }
        fileHints.forget(uuid) // the stored object goes with the file
    }

        /**
     * Moves items to the trash (`POST /storage/trash/add`), from which the user can restore them within the retention
     * window. The server caps a call at 50 items; the caller chunks.
     */
    suspend fun trashItems(items: List<Pair<String, String>>) {
        require(items.isNotEmpty()) { "trashItems requires at least one item" }
        require(items.size <= 50) { "trashItems is server-capped at 50; got ${items.size}" }
        require(items.all { it.second == "file" || it.second == "folder" }) {
            "type must be 'file' or 'folder'; got ${items.map { it.second }.distinct()}"
        }
                // Server errors are retried: the first attempt may have committed. For one item a 400 after a 500/502/504 means
                // already trashed. In a batch one stale uuid causes the same 400 while others are still live, so it reaches the
                // caller, which retries item by item before forgetting hints.
        var ambiguous = false
        retryOnTransient(retryServerErrors = true) {
            try {
                withAuthRetry { creds ->
                    budgeted(driveBudget) {
                        val response =
                            httpClient.post("$baseUrl/storage/trash/add") {
                                applyAuth(creds)
                                contentType(ContentType.Application.Json)
                                setBody(trashItemsBody(items))
                            }
                                                // A first-attempt 400 means at least one uuid was invalid; let it surface.
                        checkResponse(response)
                    }
                }
            } catch (e: InternxtApiException) {
                if (items.size == 1 && ambiguous && e.statusCode == 400) {
                    log.info("Internxt trash answered 400 after an earlier 5xx of the same call; treating it as already trashed")
                    return@retryOnTransient
                }
                if (e.statusCode == 500 || e.statusCode == 502 || e.statusCode == 504) ambiguous = true
                throw e
            }
        }
                // A trashed file is not read by its hint any more: an answer that names it again (a restore) is newer.
        items.forEach { (uuid, type) -> if (type == "file") fileHints.forget(uuid) else trashedFolders.remember(uuid) }
    }

        /**
     * One page of the trash (`GET /storage/trash/paginated`). `type` is mandatory, [limit] is capped at 50 and
     * `root=true` is what the official SDK sends (drive-server-wip `TrashController`).
     */
    internal suspend fun trashPage(
        type: String,
        limit: Int,
        offset: Long,
    ): InternxtTrashPage {
        require(type == "files" || type == "folders") { "type must be 'files' or 'folders'; got $type" }
        val body =
            authenticatedGet(
                "$baseUrl/storage/trash/paginated?limit=$limit&offset=$offset&type=$type&root=true",
                socketTimeoutMs = listingSocketTimeoutMs,
            )
        return json.decodeFromString<InternxtTrashPage>(body)
    }

        /**
     * Empties the trash (`DELETE /storage/trash/all`); a repeat after a committed 5xx is harmless. A trash of more than
     * 10,000 items is enqueued and answered `status: "processing"`, a smaller one is deleted inline and answered
     * "completed" (drive-server-wip `TrashUseCases`). Returns that status, null when the body carries none.
     */
    internal suspend fun emptyTrash(): String? {
        var status: String? = null
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                budgeted(driveBudget) {
                    val response = httpClient.delete("$baseUrl/storage/trash/all") {
                        applyAuth(creds)
                    }
                    checkResponse(response)
                    status =
                        kotlinx.serialization.json.Json.parseToJsonElement(response.bodyAsText())
                            .let { it as? kotlinx.serialization.json.JsonObject }
                            ?.get("status")
                            ?.let { it as? kotlinx.serialization.json.JsonPrimitive }
                            ?.content
                }
            }
        }
        return status
    }

        // Purges trashed items for good (`DELETE /storage/trash`, cap 50, not split here). ONE attempt: the server deletes by
        // uuid with no trashed-status condition, so a resend after a committed 5xx could delete an item restored in between;
        // [purgeInternxtTrashItems] lists the trash again before any new attempt. Only a 401 is replayed: the server refused
        // that request before acting on it.
    internal suspend fun deleteTrashedItems(items: List<Pair<String, String>>) {
        require(items.size in 1..TRASH_BATCH_MAX) { "deleteTrashedItems takes 1..$TRASH_BATCH_MAX items; got ${items.size}" }
        withAuthRetry { creds ->
            budgeted(driveBudget) {
                val response =
                    httpClient.delete("$baseUrl/storage/trash") {
                        applyAuth(creds)
                        contentType(ContentType.Application.Json)
                        setBody(trashItemsBody(items))
                    }
                checkResponse(response)
            }
        }
    }

    suspend fun deleteFolder(uuid: String) {
                // 404 is already gone; the 5xx are retried as in [deleteFile].
                // The folder's own route with no body (drive-server-wip `@Delete('/:uuid')`, 204). `DELETE /folders` with an
                // items body hits the collection route (orphan cleanup), which answers 400 without its `status` query.
        retryOnTransient(retryServerErrors = true) {
            withAuthRetry { creds ->
                budgeted(driveBudget) {
                    val response =
                        httpClient.delete("$baseUrl/folders/$uuid") {
                            applyAuth(creds)
                        }
                    if (response.status != HttpStatusCode.NotFound) checkResponse(response)
                }
            }
        }
        trashedFolders.remember(uuid) // listed live a while longer, like a trashed one
    }

    private fun isHttps(url: String): Boolean =
        try {
            java.net.URI(url).scheme.equals("https", ignoreCase = true)
        } catch (_: java.net.URISyntaxException) {
            false
        }

        /**
     * Streams the shard through [cipher] to [destination], hashing plaintext before atomic publication.
     * [expectedShardHash] has no default: null publishes without the ciphertext check, so each caller states it (the
     * provider passes null only under `allow_unverified_shard_hash`).
     *
     * [resume], when given, keeps the plaintext of a broken transfer and asks for the rest with `Range: bytes=N-`
     * the next time; see [receiveShardBody]. [cipher] is always the cipher at the start of the object.
     */
    @Suppress("ThrowsCount", "LongParameterList") // the https refusal, the API failure, the budget failure; the resume identity joined the parameters
    internal suspend fun downloadFileStreaming(
        downloadUrl: String,
        cipher: javax.crypto.Cipher,
        destination: Path,
        expectedSize: Long? = null,
        expectedShardHash: ShardHashExpectation.Checkable?,
        targetMtimeMillis: Long? = null,
        onProgress: ((Long) -> Unit)? = null,
        resume: org.krost.unidrive.http.ResumeIdentity? = null,
    ): InternxtDownloadedContent {
        // AES-CTR has no MAC, so a shard over plain http can be altered unseen and the recorded hash is no guard.
        // The URL is never put in the message: it can carry a signed token.
        if (!isHttps(downloadUrl)) {
            throw RemoteContentRefusedDownloadException(
                "Internxt shard URL for ${destination.fileName} is not https; refusing to download over an unprotected connection",
                reason = RemoteContentRefusedDownloadException.INSECURE_SHARD_URL_REASON,
            )
        }
        bridgeBudget.awaitSlot()
        try {
            var from = resume?.let { org.krost.unidrive.http.ResumableStaging.keptOffset(destination, it) } ?: 0L
            while (true) {
                val plan = ShardBodyPlan(destination, cipher, expectedSize, expectedShardHash, targetMtimeMillis, onProgress, resume, from)
                val downloaded =
                    httpClient.prepareGet(downloadUrl) {
                                                // The client's flat 600 s cap would cut a big file however steadily it moves.
                        timeout { requestTimeoutMillis = downloadRequestTimeoutMs(expectedSize) }
                        if (from > 0L) header(HttpHeaders.Range, "bytes=$from-")
                    }.execute { response ->
                        if (org.krost.unidrive.http.discardIfRangeRefused(response.status.value, from, destination)) return@execute null
                        if (!response.status.isSuccess()) {
                                                        // A throttling storage host's Retry-After reaches the shard-commit retry and the bridge budget. The
                                                        // presigned URL's error body is not quoted (it can echo the signed request).
                            throw InternxtApiException(
                                "Download failed: ${response.status}",
                                response.status.value,
                                retryAfterMs = parseRetryAfterHeader(response.headers[HttpHeaders.RetryAfter], responseDateHeader = response.headers[HttpHeaders.Date]),
                                responseReceived = true,
                            )
                        }
                        assertNotHtml(response, contextMsg = "Download (encrypted) -> ${destination.fileName}")
                        receiveShardBody(response, plan)
                    }
                if (downloaded != null) {
                    bridgeBudget.recordSuccess()
                    return downloaded
                }
                                // The Range answer was not usable: ask again for the whole shard (no cipher byte was used).
                from = 0L
            }
        } catch (e: InternxtApiException) {
            if (e.statusCode == 429 || e.statusCode == 503) bridgeBudget.recordThrottle(e.retryAfterMs ?: 0L)
            throw e
        } catch (e: HttpRequestTimeoutException) {
            throw InternxtDownloadBudgetExhaustedException(
                "Download of ${destination.fileName} used up its time budget of ${downloadRequestTimeoutMs(expectedSize) / 1000} s: ${e.message}",
                e,
            )
        }
    }

    private val bridgeUrl: String = config.bridgeBaseUrl

    private suspend fun bridgeGet(
        path: String,
        params: Map<String, String> = emptyMap(),
    ): String {
        val answer =
            budgeted(bridgeBudget) {
                                // Bridge auth is HTTP Basic, so a JWT refresh would change nothing: not wrapped in withAuthRetry.
                val creds = credentialsProvider(false, null)
                val authHeader = InternxtCrypto.bridgeAuthHeader(creds.bridgeUser, creds.bridgeUserId)
                val response =
                    httpClient.get("$bridgeUrl$path") {
                        header("Authorization", authHeader)
                        header("x-api-version", "2")
                        accept(ContentType.Application.Json)
                        params.forEach { (k, v) -> parameter(k, v) }
                    }
                checkResponse(response)
                response
            }
        return answer.bodyAsText()
    }

    private suspend fun bridgePost(
        path: String,
        body: String,
        headers: Map<String, String> = emptyMap(),
    ): String {
        val answer =
            budgeted(bridgeBudget) {
                                // Bridge auth is HTTP Basic: not wrapped in withAuthRetry.
                val creds = credentialsProvider(false, null)
                val authHeader = InternxtCrypto.bridgeAuthHeader(creds.bridgeUser, creds.bridgeUserId)
                val response =
                    httpClient.post("$bridgeUrl$path") {
                        header("Authorization", authHeader)
                        header("x-api-version", "2")
                        contentType(ContentType.Application.Json)
                        headers.forEach { (k, v) -> header(k, v) }
                        setBody(body)
                    }
                checkResponse(response)
                response
            }
        return answer.bodyAsText()
    }

    suspend fun getBridgeFileInfo(
        bucket: String,
        fileId: String,
    ): BridgeFileInfo {
        val body = bridgeGet("/buckets/$bucket/files/$fileId/info")
        return json.decodeFromString<BridgeFileInfo>(body)
    }

    suspend fun getBridgeMirrors(
        bucket: String,
        fileId: String,
    ): List<Mirror> {
        val body = bridgeGet("/buckets/$bucket/files/$fileId", mapOf("limit" to BRIDGE_MIRROR_LIMIT.toString()))
        return json.decodeFromString<List<Mirror>>(body)
    }

    suspend fun startUpload(
        bucket: String,
        fileSize: Long,
    ): StartUploadResponse {
        val requestBody = """{"uploads":[{"index":0,"size":$fileSize}]}"""
        val body = bridgePost("/v2/buckets/$bucket/files/start?multiparts=1", requestBody)
        return json.decodeFromString<StartUploadResponse>(body)
    }

        /**
     * Registers the uploaded shard. [shardHash] is sent as it is: the upload passes RIPEMD-160(SHA-256(ciphertext)) as
     * 40 hex like the official clients ([ShardHashWire.forFinish]).
     */
    suspend fun finishUpload(
        bucket: String,
        indexHex: String,
        shardHash: String,
        shardUuid: String,
    ): BucketEntry {
        val request =
            FinishUploadRequest(
                index = indexHex,
                shards = listOf(ShardMeta(hash = shardHash, uuid = shardUuid)),
            )
        val body =
            bridgePost(
                "/v2/buckets/$bucket/files/finish",
                json.encodeToString(FinishUploadRequest.serializer(), request),
            )
        return json.decodeFromString<BucketEntry>(body)
    }

        // Retried at the provider layer, which keeps or redraws indexBytes / iv / fileKey. [open] is the body, [file] by default.
    suspend fun putEncryptedShardFromFile(
        url: String,
        file: java.nio.file.Path,
        size: Long,
        onBytesSent: ((Long) -> Unit)? = null,
        progressIntervalMs: Long = SHARD_PROGRESS_INTERVAL_MS,
        open: () -> java.io.InputStream = { java.nio.file.Files.newInputStream(file) },
    ) {
        bridgeBudget.awaitSlot()
        watchedShardPut(url, size, onBytesSent, progressIntervalMs) { progress -> progressTrackingFileBody(file, size, progress, open = open) }
    }

        // The same files/start endpoint with multiparts=N and ONE part spec carrying the total size; the bridge answers one
        // descriptor with a presigned PUT URL per part and the UploadId.
    suspend fun startMultipartUpload(
        bucket: String,
        totalSize: Long,
        numParts: Int,
    ): UploadDescriptor {
        val requestBody = """{"uploads":[{"index":0,"size":$totalSize}]}"""
        val body = bridgePost("/v2/buckets/$bucket/files/start?multiparts=$numParts", requestBody)
        val response = json.decodeFromString<StartUploadResponse>(body)
        val descriptor =
            response.uploads.singleOrNull()
                ?: throw ProviderException("Multipart start answered ${response.uploads.size} descriptors, expected 1")
        val problem =
            when {
                descriptor.urls.size != numParts -> "answered ${descriptor.urls.size} part URLs, expected $numParts"
                descriptor.uploadId.isNullOrBlank() -> "answered no UploadId"
                else -> null
            }
        if (problem != null) throw ProviderException("Multipart start $problem")
        return descriptor
    }

        // PUTs one part of the staged ciphertext to its presigned URL under the same watchdog as a whole shard. The returned
        // ETag must be echoed per part at finish. Parts are spaced by the session's own [budget]; a part's 429/503 is also
        // recorded on the bridge budget by watchedShardPut, which keeps bridge calls spaced during a large upload.
    suspend fun putEncryptedPartFromFile(
        url: String,
        file: java.nio.file.Path,
        offset: Long,
        size: Long,
        budget: org.krost.unidrive.http.HttpRetryBudget,
        onBytesSent: ((Long) -> Unit)? = null,
        progressIntervalMs: Long = SHARD_PROGRESS_INTERVAL_MS,
    ): String? {
        budget.awaitSlot()
        return try {
            watchedShardPut(url, size, onBytesSent, progressIntervalMs) { progress ->
                progressTrackingFileRangeBody(file, offset, size, progress)
            }.also { budget.recordSuccess() }
        } catch (e: InternxtApiException) {
            if (e.statusCode == 429 || e.statusCode == 503) budget.recordThrottle(e.retryAfterMs ?: 0L)
            throw e
        }
    }

        // The same finish endpoint, the shard carrying the session's upload id and the ordered part list. Never call it
        // before every part has landed (the provider asserts that). [hash] as in [finishUpload].
    suspend fun finishMultipartUpload(
        bucket: String,
        indexHex: String,
        hash: String,
        uploadId: String,
        sessionUuid: String,
        parts: List<MultipartPart>,
    ): BucketEntry {
        val request =
            FinishMultipartUploadRequest(
                index = indexHex,
                shards =
                    listOf(
                        MultipartShardMeta(
                            uuid = sessionUuid,
                            hash = hash,
                            uploadId = uploadId,
                            parts = parts,
                        ),
                    ),
            )
        val body =
            bridgePost(
                "/v2/buckets/$bucket/files/finish",
                json.encodeToString(FinishMultipartUploadRequest.serializer(), request),
            )
        return json.decodeFromString<BucketEntry>(body)
    }

        // One shard PUT under the write-progress watchdog: cut only when no body byte was written for the idle window, or
        // the server did not answer within the response wait after the last byte. A slow upload that keeps moving is never
        // cut (a socket timeout sized for 2 MiB/s cut a 1.36 GB file at 650 s on a 1.98 MB/s link, on every attempt). The
        // client's socket and request timeouts are raised to the outer net: the read-idle timer runs from the start and the
        // server is silent while the body flows.
    private suspend fun watchedShardPut(
        url: String,
        sizeBytes: Long,
        onBytesSent: ((Long) -> Unit)? = null,
        progressIntervalMs: Long = SHARD_PROGRESS_INTERVAL_MS,
        body: (UploadProgress) -> io.ktor.http.content.OutgoingContent,
    ): String? {
                // The presigned URL is a bearer capability: over plain http it travels in clear and the ciphertext can be
                // replaced on the way. The URL is never named: it can carry a signed token.
        if (!isHttps(url)) {
            throw org.krost.unidrive.InsecureShardUrlUploadException("Internxt shard URL is not https; refusing to upload over an unprotected connection")
        }
        val progress = UploadProgress(sizeBytes)
        val responseWaitMs = UploadTimeoutPolicy.computeResponseWaitMs(sizeBytes, shardPutWatchdog.responseWaitFloorMs)
        val outerLimitMs =
            UploadTimeoutPolicy.computeWatchedOuterLimitMs(
                fileSize = sizeBytes,
                minThroughputBytesPerSecond = OVH_PUT_MIN_THROUGHPUT_BPS,
                idleWindowMs = shardPutWatchdog.idleWindowMs,
                responseWaitMs = responseWaitMs,
            )
        try {
            val response =
                reportingBytesSent(progress, onBytesSent, progressIntervalMs) {
                    withUploadWatchdog(
                        progress = progress,
                        idleWindowMs = shardPutWatchdog.idleWindowMs,
                        responseWaitMs = responseWaitMs,
                        tickMs = shardPutWatchdog.tickMs,
                        what = SHARD_PUT,
                    ) {
                        httpClient.put(url) {
                            timeout {
                                requestTimeoutMillis = outerLimitMs
                                socketTimeoutMillis = outerLimitMs
                            }
                            header("Content-Type", "application/octet-stream")
                            setBody(body(progress))
                        }
                    }
                }
            if (!response.status.isSuccess()) {
                                // As for the shard GET: Retry-After is carried, the body is not quoted.
                throw InternxtApiException(
                    "Shard upload failed: ${response.status}",
                    response.status.value,
                    retryAfterMs = parseRetryAfterHeader(response.headers[HttpHeaders.RetryAfter], responseDateHeader = response.headers[HttpHeaders.Date]),
                    responseReceived = true,
                )
            }
            bridgeBudget.recordSuccess()
                        // The part's ETag, echoed back per part by the multipart finish, without the S3 quotes. Null when the storage
                        // layer sends none (the single-part path ignores it).
            return response.headers["ETag"]?.trim('"')
        } catch (e: InternxtApiException) {
            if (e.statusCode == 429 || e.statusCode == 503) bridgeBudget.recordThrottle(e.retryAfterMs ?: 0L)
            throw e
        } catch (e: UploadWatchdogException) {
            LogPath.warn(log, "Internxt upload watchdog cut the request ({}: {}): {}", e.nameAndStatus(), e.reason, LogPath.atDebug(e.message))
            throw e
        } catch (e: java.io.IOException) {
            throw shardPutFailure(progress, outerLimitMs, e)
        }
    }

        // While [block] (the PUT) runs, reports the body bytes the transport accepted, at most once per [intervalMs] and only
        // on a change. That count runs ahead of the server by the socket buffers, ten MiB at most. A request the client
        // repeats (a redirect) starts again at 0.
    private suspend fun <T> reportingBytesSent(
        progress: UploadProgress,
        onBytesSent: ((Long) -> Unit)?,
        intervalMs: Long,
        block: suspend () -> T,
    ): T {
        if (onBytesSent == null) return block()
        return coroutineScope {
            val ticker =
                launch {
                    var last = -1L
                    while (true) {
                        delay(intervalMs)
                        val sent = progress.bytesWritten
                        if (sent == last) continue
                        last = sent
                        runCatching { onBytesSent(sent) }
                    }
                }
            try {
                block()
            } finally {
                ticker.cancel()
            }
        }
    }

        // Says which side ended a shard PUT that broke with an IOException the watchdog did not raise. The client's own timers
        // report as "the server prematurely closed the connection" over TLS, so an end at about the outer limit is named as
        // ours. Stays an IOException so retryShardCommit keeps retrying it and no throttle is recorded.
    private fun shardPutFailure(
        progress: UploadProgress,
        outerLimitMs: Long,
        e: java.io.IOException,
    ): java.io.IOException {
        val elapsedMs = progress.elapsedMs()
        val text =
            if (UploadTimeoutPolicy.isSocketWatchdogCut(elapsedMs, outerLimitMs)) {
                "$SHARD_PUT cut by our overall time limit of ${UploadProgress.formatSeconds(outerLimitMs)}, " +
                    "not by the server; ${progress.describe()}"
            } else {
                "$SHARD_PUT failed: the server or the network ended the connection; ${progress.describe()}: " +
                    (e.message ?: e.javaClass.simpleName)
            }
        return java.io.IOException(text, e)
    }

        /** The one cheap authenticated GET that proves the stored session; the body is not read. */
    suspend fun checkSession() {
        authenticatedGet("$baseUrl/users/usage")
    }

    suspend fun getQuota(): QuotaInfo {
        val usage = authenticatedGet("$baseUrl/users/usage")
        val limit = authenticatedGet("$baseUrl/users/limit")
        // Not model shapes: a null quota is no quota, and must not be read as a limit of 0.
        val usedBytes = org.krost.unidrive.UnidriveJson.decodeFromString<UsageResponse>(usage).drive
        val maxBytes = org.krost.unidrive.UnidriveJson.decodeFromString<LimitResponse>(limit).maxSpaceBytes
        return QuotaInfo(total = maxBytes, used = usedBytes, remaining = maxBytes - usedBytes)
    }

        /** `GET /files/limits`: the per-tier file size cap. A null `maxUploadFileSize` means no cap. */
    suspend fun getFileLimits(): FileLimitsResponse {
        val body = authenticatedGet("$baseUrl/files/limits")
        return json.decodeFromString<FileLimitsResponse>(body)
    }

    private suspend fun authenticatedGet(
        url: String,
        params: Map<String, String> = emptyMap(),
        socketTimeoutMs: Long = HttpDefaults.SOCKET_TIMEOUT_MS,
    ): String = authenticatedGetReply(url, params, socketTimeoutMs).body

        // With the server's id of the answer, for a caller that may have to report the body.
    private class GetReply(
        val body: String,
        val requestId: String?,
    )

    private suspend fun authenticatedGetReply(
        url: String,
        params: Map<String, String> = emptyMap(),
        socketTimeoutMs: Long = HttpDefaults.SOCKET_TIMEOUT_MS,
    ): GetReply {
        var lastException: InternxtApiException? = null
                // Two retry gaps for three attempts.
        val delays = listOf(2_000L, 4_000L)
                // The budget slot is taken per attempt, so a retrying call holds none through its backoff. The 401 replay sits
                // inside one attempt, so it does not restart the ladder. A connect failure (status 0) during an enumeration
                // follows its own longer schedule without using up the ladder (see EnumerationOutageRetry).
        val outageRetry = coroutineContext[EnumerationOutageRetry] != null
        var outageWaitedMs = 0L
        var outageStep = 0
        var index = -1
        while (true) {
            index++
            if (index > delays.size) break
            val delay = delays.getOrElse(index) { delays.last() }
                        // Taken after the slot is granted, so the elapsed time matches what the socket watchdog measures. 0 = no
                        // attempt started.
            var attemptStartNanos = 0L
            try {
                return withAuthRetry { creds ->
                                        // Listings whose cost grows with what they list (marked by the elevated socket timeout) hold a drive
                                        // permit for the request: at most the budget's concurrency in flight, one less for background
                                        // callers (the reserved slot), fewer in a throttle storm. The permit is taken before the slot, so
                                        // the pacing is claimed by a request that can start.
                    val attempt: suspend () -> GetReply = {
                        driveBudget.awaitSlot()
                        attemptStartNanos = System.nanoTime()
                        try {
                            val response =
                                httpClient.get(url) {
                                    applyAuth(creds)
                                    params.forEach { (k, v) -> parameter(k, v) }
                                                                        // At the default limit the request stays byte-identical.
                                    if (socketTimeoutMs != HttpDefaults.SOCKET_TIMEOUT_MS) {
                                        timeout {
                                            socketTimeoutMillis = socketTimeoutMs
                                                                                        // Above the watchdog, so the read-idle timer trips on a stall, not the flat cap.
                                            requestTimeoutMillis = socketTimeoutMs + 60_000
                                        }
                                    }
                                }
                            checkResponse(response)
                            noteServerTime(response)
                            driveBudget.recordSuccess()
                            GetReply(response.bodyAsText(), extractRequestId(response))
                        } catch (e: InternxtApiException) {
                            if (e.statusCode == 429 || e.statusCode == 503) driveBudget.recordThrottle(e.retryAfterMs ?: 0L)
                            throw e
                        }
                    }
                    heavyListingPermit(socketTimeoutMs, attempt)
                }
            } catch (e: InternxtApiException) {
                if (e.statusCode in GATEWAY_ORIGIN_ERRORS) {
                    val elapsedMs = if (attemptStartNanos != 0L) (System.nanoTime() - attemptStartNanos) / 1_000_000 else null
                    val unavailable = gatewayUnavailable(e, url, elapsedMs)
                                        // A repeat of a 524 gets the same answer after the same two-minute wait.
                    if (e.statusCode == GATEWAY_ORIGIN_TIMEOUT) throw unavailable
                    lastException = unavailable
                    if (index < delays.size) kotlinx.coroutines.delay(delay)
                } else if (e.statusCode in TRANSIENT_STATUSES) {
                    lastException = e
                    if (index < delays.size) {
                        val retryAfterMs = e.retryAfterMs ?: parseRetryAfter(e.message)
                        kotlinx.coroutines.delay(throttleWaitMs(retryAfterMs, delay, MIN_THROTTLE_WAIT_MS, MAX_THROTTLE_WAIT_MS))
                    }
                } else {
                    throw e
                }
            } catch (e: java.io.IOException) {
                                // A network error without a status is retried like a 5xx (the matrix in HttpRetryBudget). Ktor reports a
                                // connection closed before any response byte as a ClosedReadChannelException that only WRAPS the
                                // EOFException, so the cause chain is walked. It is the commonest case: the gateway cuts a slow
                                // /drive/files request after a minute or two, and the retry and the /files -> folder walk fallback
                                // (500/503 only) depend on the 503.
                val elapsedMs = (System.nanoTime() - attemptStartNanos) / 1_000_000
                if (attemptStartNanos != 0L &&
                    e.cutBeforeResponse() &&
                    UploadTimeoutPolicy.isSocketWatchdogCut(elapsedMs, socketTimeoutMs)
                ) {
                                        // A cut at the request's own read-idle limit is not a server event, and retrying with identical
                                        // parameters measured 2 of 26 wins for folder pages and 0 of 22 for file pages, at about 62 s each.
                                        // A 503 at once starts the caller's tree-walk fallback.
                    throw InternxtApiException(
                        "Socket watchdog fired for GET $url after ${elapsedMs}ms (limit ${socketTimeoutMs}ms) — " +
                            "a cut at the limit is our own read-idle timer, not the server; " +
                            "not retrying with identical parameters",
                        503,
                        cause = e,
                    )
                }
                driveBudget.recordIoRetry()
                lastException =
                    if (e.cutBeforeResponse()) {
                        InternxtApiException("Server closed connection for GET $url: ${e.message}", 503, cause = e)
                    } else {
                        InternxtApiException("Connection error for GET $url: ${e.message}", 0, cause = e)
                    }
                if (outageRetry && lastException.statusCode == 0) {
                    val remainingMs = connectOutageBudgetMs - outageWaitedMs
                                        // Falling through would run the rest of the ladder as immediate attempts.
                    if (remainingMs <= 0) break
                    val waitMs =
                        (OUTAGE_FIRST_DELAY_MS shl outageStep.coerceAtMost(10))
                            .coerceAtMost(OUTAGE_MAX_DELAY_MS)
                            .coerceAtMost(remainingMs)
                    outageStep++
                    outageWaitedMs += waitMs
                    LogPath.warn(log, "GET {} has no connection ({}: {}); retrying in {} ms ({} of {} ms spent)", url, e.nameAndStatus(), LogPath.atDebug(e.message), waitMs, outageWaitedMs, connectOutageBudgetMs)
                    kotlinx.coroutines.delay(waitMs)
                    index-- // the outage schedule, not the ladder, paces this retry
                } else if (index < delays.size) {
                    kotlinx.coroutines.delay(delay)
                }
            }
        }
        throw lastException!!
    }

        // A GET on the listing socket timeout holds a drive permit; any other GET only takes its slot.
    private suspend fun heavyListingPermit(
        socketTimeoutMs: Long,
        attempt: suspend () -> GetReply,
    ): GetReply = if (socketTimeoutMs != HttpDefaults.SOCKET_TIMEOUT_MS) driveBudget.withPermit(attempt) else attempt()

        // The server closed the connection before it answered: an EOFException anywhere in the cause chain.
    private fun Throwable.closedBeforeResponse(): Boolean = generateSequence(this) { it.cause }.take(8).any { it is java.io.EOFException }

        // The read-idle timer fired. OkHttp reports it as a SocketTimeoutException; CIO showed the same cut as a closed
        // connection. A cut at the timer's limit is ours, however the client words it.
    private fun Throwable.readIdleTimeout(): Boolean = generateSequence(this) { it.cause }.take(8).any { it is java.net.SocketTimeoutException }

        // No answer came, either way. Both end as 503, which the ladder and the walk fallback act on; a connect failure stays
        // status 0 (an outage).
    private fun Throwable.cutBeforeResponse(): Boolean = closedBeforeResponse() || readIdleTimeout()

    private fun HttpRequestBuilder.applyAuth(creds: InternxtCredentials) {
        bearerAuth(creds.jwt)
        applyInternxtHeaders(config)
    }

        // The server's own request id, the `x-request-id` header (the SDK's `AxiosResponseError.xRequestId`).
    private fun extractRequestId(response: HttpResponse): String? = response.headers["x-request-id"]

        // The sharings routes answer with other parties' credentials, keys and tokens, and a gateway may echo them in an error
        // body: their error text names the status and nothing of the body. `retry_after` travels in the exception instead.
    private fun HttpResponse.isSharingsRoute(): Boolean = "sharings" in request.url.encodedPath.split('/')

        // Other routes quote a masked excerpt ([ErrorBodyExcerpt]). `retry_after` is read from the whole body, so the cut
        // cannot lose it.
    private suspend fun checkResponse(response: HttpResponse) {
        val quoteBody = !response.isSharingsRoute()
        if (response.status == HttpStatusCode.Unauthorized) {
            throw AuthenticationException(
                if (quoteBody) "Authentication failed (401): ${ErrorBodyExcerpt.of(response.bodyAsText())}" else "Authentication failed (401)",
                requestId = extractRequestId(response),
            )
        }
        if (!response.status.isSuccess()) {
            val body = response.bodyAsText()
            val call = "${response.status} (${response.request.method.value} ${maskedRoute(response.request.url.encodedPath)})"
            throw InternxtApiException(
                if (quoteBody) "API error: $call - ${ErrorBodyExcerpt.of(body)}" else "API error: $call",
                statusCode = response.status.value,
                requestId = extractRequestId(response),
                retryAfterMs = parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"]) ?: parseRetryAfter(body),
                responseReceived = true,
            )
        }
    }

        // One forced refresh and replay on a 401, naming the rejected jwt; a second 401 propagates. Concurrent callers
        // coalesce in [AuthService.refreshToken], so N replays cost one HTTP refresh.
        //
        // Bridge calls (HTTP Basic auth) MUST NOT be wrapped: their 401 means wrong credentials, not an expired JWT.
    private suspend fun <T> withAuthRetry(body: suspend (InternxtCredentials) -> T): T {
        var refreshed = false
        var rejectedJwt: String? = null
        while (true) {
            val creds = credentialsProvider(refreshed, rejectedJwt)
            try {
                return body(creds)
            } catch (e: AuthenticationException) {
                if (!refreshed) {
                    log.info("Got 401 on Drive REST call — forcing JWT refresh and retrying once")
                    refreshed = true
                    rejectedJwt = creds.jwt
                    continue
                }
                throw e
            }
        }
    }

        // One call against [budget]: waits for its slot, runs [call], and records a success, or a throttle on a 429 or 503.
        // Parsing happens after this returns, so a body that does not parse still counts as a success.
        //
        // The budget's innermost wrapper: each retry takes a slot of its own. The streaming download, the shard and part
        // PUTs and the enumeration GETs record their own outcomes.
    private suspend inline fun <T> budgeted(
        budget: HttpRetryBudget,
        call: () -> T,
    ): T {
        budget.awaitSlot()
        val answer =
            try {
                call()
            } catch (e: InternxtApiException) {
                if (e.statusCode == 429 || e.statusCode == 503) budget.recordThrottle(e.retryAfterMs ?: 0L)
                throw e
            }
        budget.recordSuccess()
        return answer
    }

        /**
     * The retry ladder of the calls that WRITE. By default only 429 and 503 ([RETRYABLE_WRITE_STATUSES]), which cannot
     * have committed. A gateway can answer 500/502/504 after its origin committed: a repeated file create would make a
     * second file, so it reaches the caller, which reconciles. A network error without a status is not retried here
     * for the same reason: the request may have taken effect. The enumeration GETs retry it, a read having no effect.
     *
     * Calls whose repeat is reconciled, writes the same bytes or re-applies the same end state pass [retryServerErrors]
     * and retry all of [TRANSIENT_STATUSES]: replace, the permanent deletes (a repeat's 404 is already gone),
     * [trashItems] (no reconcile behind it; see there for its 400), the folder creates ([createFolderPastTrashLag]
     * adopts the one live folder of the name on 409; the bulk 409 falls back to it) and the by-uuid renames and moves.
     */
    internal suspend fun <T> retryOnTransient(
        retryServerErrors: Boolean = false,
        maxAttempts: Int = 3,
        op: suspend () -> T,
    ): T {
        val retryable = if (retryServerErrors) TRANSIENT_STATUSES else RETRYABLE_WRITE_STATUSES
        var attempt = 0
        while (true) {
            try {
                return op()
            } catch (e: InternxtApiException) {
                if (e.statusCode !in retryable) throw e
                attempt++
                if (attempt >= maxAttempts) throw e
                                // Precedence: the Retry-After header, then the body's `retry_after` (parsed back out of the message),
                                // then exponential backoff.
                val cappedMs =
                    throttleWaitMs(
                        e.retryAfterMs ?: parseRetryAfter(e.message),
                        1000L shl (attempt - 1),
                        MIN_THROTTLE_WAIT_MS,
                        MAX_THROTTLE_WAIT_MS,
                    )
                log.warn(
                    "Internxt {} on attempt {}/{}, sleeping {}ms before retry",
                    e.statusCode,
                    attempt,
                    maxAttempts,
                    cappedMs,
                )
                kotlinx.coroutines.delay(cappedMs)
            }
        }
    }

    internal fun parseRetryAfter(message: String?): Long? {
        if (message == null) return null
        val match = RETRY_AFTER_REGEX.find(message) ?: return null
        return match.groupValues[1].toLongOrNull()?.times(1000)
    }

    override fun close() {
        httpClient.close()
    }
}

@Serializable
data class UsageResponse(
    val drive: Long = 0,
)

@Serializable
data class LimitResponse(
    val maxSpaceBytes: Long = 0,
)

/** `GET /files/limits` (drive-server-wip `GetFileLimitsDto`): a per-tier byte cap, or null when there is none. */
@Serializable
data class FileLimitsResponse(
    val maxUploadFileSize: Long? = null,
)

class InternxtApiException(
    message: String,
    val statusCode: Int = 0,
    requestId: String? = null,
    val retryAfterMs: Long? = null,
    cause: Throwable? = null,
    responseReceived: Boolean = false,
) : ProviderException(message, cause = cause, requestId = requestId, httpStatus = statusCode.takeIf { responseReceived && it > 0 })

/**
 * The server answered with success and a body the model cannot read. [requestId] is the server's id of that answer.
 */
class InternxtUnreadableResponse(
    message: String,
    requestId: String?,
    cause: Throwable? = null,
) : ProviderException(message, cause = cause, requestId = requestId)
