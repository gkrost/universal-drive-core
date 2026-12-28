package org.krost.unidrive.onedrive

import io.ktor.client.*
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.call.*
import io.ktor.client.plugins.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.*
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.HttpDefaults
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.PageGuard
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuickXorHash
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.ShareInfo
import org.krost.unidrive.UnsupportedRemoteObjectDownloadException
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.http.RequestMetricsSink
import org.krost.unidrive.http.RetryOutcome
import org.krost.unidrive.http.retryingAuthenticated
import org.krost.unidrive.http.RequestMetricsTap
import org.krost.unidrive.http.UploadProgress
import org.krost.unidrive.http.UploadTimeoutPolicy
import org.krost.unidrive.http.UploadWatchdogException
import org.krost.unidrive.http.UploadWatchdogLimits
import org.krost.unidrive.http.HtmlInsteadOfContentException
import org.krost.unidrive.http.assertNotHtml
import org.krost.unidrive.http.parseRetryAfterHeader
import org.krost.unidrive.http.throttleWaitMs
import org.krost.unidrive.http.progressTrackingSourceRangeBody
import org.krost.unidrive.http.readBoundedErrorBody
import org.krost.unidrive.http.truncateErrorBody
import org.krost.unidrive.http.withUploadWatchdog
import org.krost.unidrive.onedrive.model.*
import org.slf4j.LoggerFactory
import java.net.URLEncoder
import java.nio.file.Path
import org.krost.unidrive.io.LogPath

@Suppress("LongParameterList") // all but the config and the token provider are tests' seams with production defaults
class GraphApiService(
    private val config: OneDriveConfig,
    private val throttleBudget: HttpRetryBudget = HttpRetryBudget(maxConcurrency = 8),
    // Tests hand in a MockEngine; production lets Ktor pick the engine.
    engine: HttpClientEngine? = null,
    // The limits of the chunk PUT watchdog; tests run it on a scale of milliseconds.
    private val uploadWatchdog: UploadWatchdogLimits = UploadWatchdogLimits.DEFAULT,
    // Tests hand in a whole client (a bare MockEngine client, or one with their own timeouts); production builds its own.
    httpClient: HttpClient? = null,
    // Tests point the requests at a loopback server; production talks to Graph.
    internal val baseUrl: String = "${OneDriveConfig.GRAPH_BASE_URL}/${OneDriveConfig.GRAPH_VERSION}",
    // Tests hand in a cache on their own clock and bounds; production uses the defaults.
    private val downloadUrls: DownloadUrlCache = DownloadUrlCache(System::currentTimeMillis),
    // Tests hand in the clock behind delta_last_seen; production uses the wall clock.
    deltaSeenNow: () -> java.time.Instant = java.time.Instant::now,
    // #1415 R2: tests hand in the slow-stream re-dial on their own clock and history; production builds it from the profile.
    slowStreams: org.krost.unidrive.http.SlowStreams? = null,
    // [rejectedToken] names the token the refused request carried on a forced refresh (#215), so the
    // token manager can take a stored token that already differs from it as fresh instead of rotating again.
    private val tokenProvider: suspend (forceRefresh: Boolean, rejectedToken: String?) -> String,
) : AutoCloseable {
    internal val driveBase: String get() = "$baseUrl${config.drivePath}"

    // gkrost/unidrive-cli#417: the download URLs the listings carried, so a download need not ask Graph for them again.

    private val log = LoggerFactory.getLogger(GraphApiService::class.java)

    // The seam the daemon attaches its request-attempt recorder to; no sink, no metrics (see attachRequestMetrics).
    private val requestMetrics = RequestMetricsTap()

    // The attempts open now, for daemon.status's `requests` object (gkrost/unidrive-cli#1214); the client counts into it.
    private val requestInFlight = org.krost.unidrive.http.RequestInFlight()

    // archive#644: the token path's leaf is the profile name, so the request log lines carry the account.
    private val httpClient =
        httpClient ?: graphHttpClient(requestMetrics, config.userAgent, engine, profile = config.tokenPath.fileName.toString(), inFlight = requestInFlight)

    fun attachRequestMetrics(sink: RequestMetricsSink?) {
        requestMetrics.sink = sink
    }

    /**
     * The service's own account of its requests, for daemon.status's `requests` object (gkrost/unidrive-cli#1214): calls in
     * flight per endpoint class with the oldest's age, and the free and reserved slots of the throttle budget (graph).
     * Reads state only. The budget paces its calls without a permit (see [HttpRetryBudget.withPermit]), so the free slots
     * move only when a throttle storm has halved the bound.
     */
    fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot =
        org.krost.unidrive.http.RequestStatusSnapshot(
            requestInFlight.snapshot(),
            mapOf("graph" to throttleBudget.freeSlots()),
            requestInFlight.totals(),
            mapOf("graph" to throttleBudget.reservedSlots),
        )

    internal val json = org.krost.unidrive.UnidriveJson

    // #1415 R2: the profile's recent download rates and the floor a download stream is re-dialled under (off unless the profile asks).
    internal val slowStreams = slowStreams ?: org.krost.unidrive.http.SlowStreams(config.slowStreamRedial)

    // Tests watch the gauge of each download body (its destination and gauge) to pace a fake line by what the reader took.
    internal var onSlowStreamGauge: ((java.nio.file.Path, org.krost.unidrive.http.StreamGauge) -> Unit)? = null
    private val sessionStore = UploadSessionStore(config.tokenPath)
    internal val uploadReservations = UploadReservationStore(config.tokenPath)
    private val serverClock = GraphServerClock()

    // gkrost/unidrive-cli#1082: read once, written when the stamp (to the hour) moves; a poll no longer rewrites it every minute.
    private val deltaSeen = DeltaSeenClock(config.tokenPath.resolve("delta_last_seen"), deltaSeenNow)
    private val cursorAgeWarned = java.util.concurrent.atomic.AtomicBoolean(false)

    private fun checkDeltaCursorAge() {
        if (cursorAgeWarned.get()) return
        val prior = deltaSeen.lastSeen() ?: return
        val ageDays = java.time.Duration.between(prior, java.time.Instant.now()).toDays()
        if (ageDays >= DELTA_SAFE_WINDOW_DAYS && cursorAgeWarned.compareAndSet(false, true)) {
            log.warn(
                "OneDrive delta cursor was last advanced {} days ago. Graph's soft-delete TTL " +
                    "for delta markers is roughly {} days, so deletions that happened in the " +
                    "intervening window may have aged out and will not appear as deletions in " +
                    "future delta responses. A 410 Gone on the next call would force a full " +
                    "resync; otherwise a manual `unidrive --reset` is the only way to rediscover " +
                    "missed deletions.",
                ageDays,
                DELTA_SAFE_WINDOW_DAYS,
            )
        }
    }

    private fun recordDeltaSeen() {
        deltaSeen.record()
    }

    private fun encodePath(path: String): String =
        path.split("/").joinToString("/") {
            URLEncoder.encode(it, "UTF-8").replace("+", "%20")
        }

    suspend fun getDrive(): Drive {
        val response = authenticatedRequest("$driveBase")
        val body = response.bodyAsText()
        val parsed = json.decodeFromString<DriveResponse>(body)

        return Drive(
            id = parsed.id ?: "",
            driveType = parsed.driveType ?: "personal",
            owner = parsed.owner,
            quota = parsed.quota,
        )
    }

    // A drive answer without a quota object, or with total, used and remaining all zero, says nothing about the storage:
    // the quota is unknown, and answering zeros would report an empty, full drive as exact. The call fails instead, so
    // a caller keeps the values it last knew.
    suspend fun getQuota(): org.krost.unidrive.QuotaInfo {
        val drive = getDrive()
        val quota = drive.quota?.takeUnless { it.isEmpty }
            ?: throw ProviderException("OneDrive answered no quota for this drive; the quota is unknown")
        return org.krost.unidrive.QuotaInfo(
            total = quota.total,
            used = quota.used,
            remaining = quota.remaining,
        )
    }

    suspend fun getItemByPath(path: String): DriveItem {
        val cleanPath = path.removePrefix("/").ifEmpty { "" }
        val url =
            if (cleanPath.isEmpty()) {
                "$driveBase/root"
            } else {
                "$driveBase/root:/${encodePath(cleanPath)}"
            }

        val response = authenticatedRequest(url)
        val body = response.bodyAsText()
        return json.decodeFromString<DriveItem>(body)
    }

    // The URL of the item [id]: in the caller's own drive, or, for a shared-with-me item (see [SharedItemId]),
    // in the drive that holds it.
    internal fun itemUrl(id: String): String {
        val shared = SharedItemId.parse(id) ?: return "$driveBase/items/$id"
        return "$baseUrl/drives/${shared.driveId.encodeURLPathPart()}/items/${shared.itemId.encodeURLPathPart()}"
    }


    // --- #417: download URLs. A children listing carries them, a delta page does not (measured), so the URLs of the files a
    // delta named are read ahead 20 per `POST /$batch` from the first download of a folder, off the downloads' critical path.

    private val prefetchScope = kotlinx.coroutines.CoroutineScope(kotlinx.coroutines.SupervisorJob() + Dispatchers.IO)
    private val prefetchInFlight = java.util.concurrent.atomic.AtomicInteger()
    private val urlHits = java.util.concurrent.atomic.AtomicLong()
    private val urlMisses = java.util.concurrent.atomic.AtomicLong()
    private val urlBatches = java.util.concurrent.atomic.AtomicLong()
    private val urlClaimedDirect = java.util.concurrent.atomic.AtomicLong()

    // The read-ahead claims a batch is flying for, by id: a download whose id is claimed takes the batch's answer instead of
    // reading Graph again (the claim took the id out of the pending set, so a plain miss could not see the fetch coming).
    private val inFlightBatch =
        java.util.concurrent.ConcurrentHashMap<String, kotlinx.coroutines.CompletableDeferred<DownloadUrlCache.HeldEntry?>>()

    /** What itemForDownload brought: the item to read by, and the cache entry it was held as (a download puts that back). */
    private data class DownloadItem(val item: DriveItem, val held: DownloadUrlCache.HeldEntry?)

    private suspend fun itemForDownload(id: String): DownloadItem {
        if (SharedItemId.isShared(id)) return DownloadItem(fetchItem(id), null)
        val held = downloadUrls.fresh(id)
        val parent = held?.item?.parentReference?.id ?: downloadUrls.pendingParent(id)
        if (held != null) urlHits.incrementAndGet() else urlMisses.incrementAndGet()
        // Demand-driven read-ahead: a lone open reserves nothing. The second download of a folder within DEMAND_WINDOW_MS is
        // the evidence of a pin (its workers start together), and starts the read-ahead of the whole folder up to the budget;
        // later downloads top it up when enough of it is used for a full batch.
        if (parent != null && folderDemand(parent)) startPrefetch(parent, id)
        if (held == null) downloadUrls.markRead(id)
        if (held != null) return DownloadItem(held.item, held)
        // #946: a batch already reading this id is not waited for (it answered 3-5x slower than a direct read, and the wait
        // often ended in a direct read anyway). Its claim is retired BEFORE the direct read: the stamp moves on, so the
        // batch's late answer for this id is stale, and the read publishes against the stamp taken here.
        val superseded = if (inFlightBatch.containsKey(id)) downloadUrls.supersede(id).also { urlClaimedDirect.incrementAndGet() } else null
        // The stamp was captured before the read: an observation that lands while it flies makes this one stale. The entry
        // rides back as `held`, so the download holds it out while it runs and puts it back when it succeeds.
        val expected = superseded ?: downloadUrls.revision(id)
        val fresh = fetchItem(id)
        val published = downloadUrls.put(listOf(fresh), mapOf(id to expected))
        return DownloadItem(fresh, published[id])
    }

    // Tests wait for the read-ahead to settle between downloads.
    internal fun prefetchIdle(): Boolean = prefetchInFlight.get() == 0

    // The second download of a folder inside the window, or any later one: the read-ahead is earned by observed demand.
    private val recentFolderReads =
        object : LinkedHashMap<String, Long>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?): Boolean = size > DEMAND_FOLDERS_MAX
        }

    private fun folderDemand(parent: String): Boolean {
        val now = System.nanoTime()
        val previous = synchronized(recentFolderReads) { recentFolderReads.put(parent, now) }
        return previous != null && (now - previous) / 1_000_000 < DEMAND_WINDOW_MS
    }

    // Batch POSTs in flight, a limit of its own beside the URL budget: partial batches of many small folders must not
    // outnumber what the read-ahead is worth beside the foreground fallback reads on the shared client.
    private val batchSlots = java.util.concurrent.Semaphore(PREFETCH_AHEAD_MAX / PREFETCH_BATCH)

    private fun startPrefetch(
        parent: String,
        current: String,
    ) {
        // A request slot is taken before a claim is made, so a claim never exists without a batch to answer it.
        while (batchSlots.tryAcquire()) {
            val claims = downloadUrls.claimSiblings(parent, current, PREFETCH_BATCH, PREFETCH_AHEAD_MAX, PREFETCH_BATCH)
            if (claims.isEmpty()) {
                batchSlots.release()
                return
            }
            launchBatch(claims) // releases the slot when the batch ends: answered, failed or cancelled
        }
    }

    private fun launchBatch(claims: List<DownloadUrlCache.PendingClaim>) {
        prefetchInFlight.incrementAndGet()
        val expected = claims.associate { it.id to it.revision }
        val answers = claims.associate { it.id to kotlinx.coroutines.CompletableDeferred<DownloadUrlCache.HeldEntry?>() }
        claims.forEach { inFlightBatch[it.id] = answers.getValue(it.id) }
        prefetchScope.launch {
            // The put settles every claim's reservation (published ones turn into unused entries, the rest give the room
            // back); a batch that never answered one releases them all here.
            var answered = false
            val started = System.nanoTime()
            try {
                val items = fetchBatch(claims.map { it.id })
                val tookMs = (System.nanoTime() - started) / 1_000_000
                val published = downloadUrls.put(items, expected, prefetched = true)
                answered = true
                published.forEach { (id, entry) -> answers.getValue(id).complete(entry) }
                val n = urlBatches.incrementAndGet()
                log.debug(
                    "download URL cache: hits={} misses={} batches={} claimedRead={} (last batch {} items, {} ms from launch to answer)",
                    urlHits.get(), urlMisses.get(), n, urlClaimedDirect.get(), claims.size, tookMs,
                )
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                // The ids stay out of the pending set: their downloads read Graph one by one, as without the prefetch.
                log.debug("download URL prefetch of {} items failed: {}", claims.size, e.javaClass.simpleName)
            } finally {
                answers.values.forEach { it.complete(null) }
                claims.forEach { inFlightBatch.remove(it.id, answers.getValue(it.id)) }
                if (!answered) downloadUrls.releaseClaims(claims)
                prefetchInFlight.decrementAndGet()
                batchSlots.release()
            }
        }
    }

    // One `POST /$batch` of GET /items/{id}; an answer that is not a 200 with an item is left out (its download reads it
    // alone), and a throttled one brakes the shared budget for its Retry-After: Graph can answer the batch envelope 200
    // while individual requests inside it are throttled, and the transport sees only the envelope.
    private suspend fun fetchBatch(ids: List<String>): List<DriveItem> {
        val body =
            buildJsonObject {
                putJsonArray("requests") {
                    ids.forEachIndexed { i, id ->
                        add(
                            buildJsonObject {
                                put("id", (i + 1).toString())
                                put("method", "GET")
                                put("url", "${config.drivePath}/items/$id")
                            },
                        )
                    }
                }
            }.toString()
        val response = authenticatedRequest("$baseUrl/\$batch", HttpMethod.Post, body)
        val responses = json.parseToJsonElement(response.bodyAsText()).jsonObject["responses"]?.jsonArray ?: return emptyList()
        var throttled = 0
        var maxRetryAfterMs = 0L
        val items =
            responses.mapNotNull { r ->
                val obj = r as? JsonObject ?: return@mapNotNull null
                when (obj["status"]?.jsonPrimitive?.intOrNull) {
                    200 -> {
                        val item = obj["body"] ?: return@mapNotNull null
                        runCatching { json.decodeFromJsonElement(DriveItem.serializer(), item) }.getOrNull()
                    }
                    429, 503 -> {
                        throttled++
                        subrequestRetryAfterMs(obj)?.let { maxRetryAfterMs = maxOf(maxRetryAfterMs, it) }
                        null
                    }
                    else -> null
                }
            }
        if (throttled > 0) {
            val waitMs = boundedThrottleWaitMs(maxRetryAfterMs.takeIf { it > 0 }, DEFAULT_BACKOFF_START_MS)
            log.warn(
                "Graph batch: {} of {} items throttled — braking the shared budget {}ms; their downloads read one by one",
                throttled,
                ids.size,
                waitMs,
            )
            throttleBudget.recordThrottle(waitMs)
        }
        return items
    }

    // The Retry-After of a throttled batch subresponse: its own header, else the seconds named in its body; null when it
    // names none (the caller's fallback applies).
    private fun subrequestRetryAfterMs(response: JsonObject): Long? {
        val header =
            (response["headers"] as? JsonObject)
                ?.entries
                ?.let { entries ->
                    val date =
                        entries
                            .firstOrNull { it.key.equals("Date", ignoreCase = true) }
                            ?.value?.jsonPrimitive?.contentOrNull
                    entries
                        .firstOrNull { it.key.equals("Retry-After", ignoreCase = true) }
                        ?.value?.jsonPrimitive?.contentOrNull
                        ?.let { parseRetryAfterHeader(it, responseDateHeader = date) }
                }
        if (header != null) return header
        val body = response["body"] as? JsonObject ?: return null
        return body["retryAfterSeconds"]?.jsonPrimitive?.longOrNull
            ?: body["error"]?.jsonObject?.get("retryAfterSeconds")?.jsonPrimitive?.longOrNull
            ?: body["error"]?.jsonObject?.get("innerError")?.jsonObject?.get("retryAfterSeconds")?.jsonPrimitive?.longOrNull
    }

    suspend fun getItemById(id: String): DriveItem = fetchItem(id)

    // The metadata GET itself. It never feeds the download-URL cache: an item read for a write or a re-resolve may be
    // newer or older than a listing, and only listings are remembered.
    private suspend fun fetchItem(id: String): DriveItem {
        val response = authenticatedRequest(itemUrl(id))
        val body = response.bodyAsText()
        return json.decodeFromString<DriveItem>(body)
    }

    suspend fun listChildren(path: String): List<DriveItem> {
        val cleanPath = path.removePrefix("/").ifEmpty { "" }
        val firstUrl =
            if (cleanPath.isEmpty()) {
                "$driveBase/root/children?\$top=999"
            } else {
                "$driveBase/root:/${encodePath(cleanPath)}:/children?\$top=999"
            }

        val accumulated = mutableListOf<DriveItem>()
        val pages = PageGuard("Graph repeated a listing link it was already asked for; the listing stopped incomplete", "Graph was still listing after $MAX_PAGES pages; the listing stopped incomplete", MAX_PAGES)
        var nextUrl: String? = firstUrl
        var pageIndex = 0
        while (nextUrl != null) {
            // A link already fetched would page for ever (#82 F): the listing fails as an incomplete one, which the
            // engine retries, and a page cap keeps even fresh links from going on for ever.
            // Counts every fetch, page one included: at most MAX_PAGES requests (S3 and Dropbox count continuations only).
            pages.follow(nextUrl)
            val response = authenticatedRequest(nextUrl)
            val body = response.bodyAsText()
            val collection = json.decodeFromString<DriveItemCollectionResponse>(body)
            accumulated.addAll(collection.value)
            downloadUrls.remember(collection.value)
            log.debug("listChildren page {}: {} items, hasMore={}", pageIndex, collection.value.size, collection.nextLink != null)
            nextUrl = collection.nextLink
            pageIndex++
        }
        return accumulated
    }

    suspend fun getDelta(
        link: String? = null,
        fromLatest: Boolean = false,
        // A preview must not reset the delta-cursor age clock that recordDeltaSeen maintains.
        readOnly: Boolean = false,
    ): DeltaResult {
        val url = link ?: if (fromLatest) "$driveBase/root/delta?token=latest" else deltaFullEnumerationUrl(driveBase)
        // Never a part of the link: its query string is the cursor, and the URL redaction does not know it (#1087).
        log.debug("Delta pass: {}", if (link != null) "(resume from the stored cursor)" else if (fromLatest) "(token=latest bootstrap)" else "(initial)")
        if (link != null) checkDeltaCursorAge()

        var attempt = 0
        val maxAttempts = 3
        while (true) {
            try {
                val response = authenticatedRequest(url)
                val body = response.bodyAsText()
                // The envelope must decode (else the page is retried and fails); the items are read one by one.
                val parsed = json.decodeFromString<DeltaPageEnvelope>(body)
                val decoded = decodeDeltaItems(parsed.value)
                downloadUrls.remember(decoded.items)
                if (!readOnly) recordDeltaSeen()
                return DeltaResult(
                    items = decoded.items,
                    nextLink = parsed.nextLink,
                    deltaLink = parsed.deltaLink?.let(::withoutDeltaSelect),
                    skippedIds = decoded.skippedIds,
                    skippedWithoutId = decoded.skippedWithoutId,
                )
            } catch (e: AuthenticationException) {
                throw e // token failures aren't retryable
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: kotlinx.serialization.SerializationException) {
                attempt++
                if (attempt >= maxAttempts) {
                    log.warn("Graph delta parse failed after {} attempts at {}: {}", attempt, url.substringBefore('?').takeLast(60), e.message)
                    throw e
                }
                val backoff = 2000L * (1L shl (attempt - 1)) // 2s, 4s
                log.warn("Graph delta parse failed (attempt {}/{}), retrying in {}ms: {}", attempt, maxAttempts, backoff, e.message)
                delay(backoff)
            } catch (e: java.io.IOException) {
                attempt++
                if (attempt >= maxAttempts) throw e
                val backoff = 2000L * (1L shl (attempt - 1))
                log.warn("Graph delta I/O failed (attempt {}/{}), retrying in {}ms: {}", attempt, maxAttempts, backoff, e.message)
                delay(backoff)
            }
        }
    }

    // One delta item that does not decode is skipped instead of failing the whole page (Graph has sent such shapes). It
    // is never silent: its id goes to the caller, which holds the item's tracked row; an item without a readable id is
    // counted. The log names the id and the decoder's error type only: the error message quotes the JSON, names included.
    private fun decodeDeltaItems(elements: List<JsonElement>): DecodedDeltaItems {
        val items = ArrayList<DriveItem>(elements.size)
        val skippedIds = LinkedHashSet<String>()
        var skippedWithoutId = 0
        for (element in elements) {
            try {
                items += json.decodeFromJsonElement(DriveItem.serializer(), element)
            } catch (e: kotlinx.serialization.SerializationException) {
                val id = ((element as? JsonObject)?.get("id") as? JsonPrimitive)?.takeIf { it.isString }?.content
                if (id != null) skippedIds += id else skippedWithoutId++
                log.warn("Graph delta item {} does not decode ({}); it is skipped", id ?: "(no id)", e.javaClass.simpleName)
            }
        }
        val skipped = skippedIds.size + skippedWithoutId
        if (skipped > 0) log.warn("Graph delta page: {} of {} items did not decode and were skipped", skipped, elements.size)
        return DecodedDeltaItems(items, skippedIds, skippedWithoutId)
    }

    suspend fun downloadFile(
        itemId: String,
        destPath: Path,
    ): Long = downloadFileResumable(itemId, destPath).bytes

    // An item OneDrive flagged as malicious is never fetched: the refusal is permanent (the row is quarantined, not retried)
    // and says the cloud refuses the content, not that the file is gone. Graph marks such an item with the `malware`
    // facet; a content request for one may also answer 403 with the error code `malwareDetected` (that shape is unverified).
    private fun refuseIfMalware(
        item: DriveItem,
        itemId: String,
    ) {
        if (item.malware != null) throw malwareRefusal(itemId)
    }

    // A package (a OneNote notebook) is not a file: its content endpoint does not serve the notebook. The listings leave
    // it out; a row tracked before that, asked for by id, is refused here as permanent, before any content request.
    private fun refuseIfPackage(
        item: DriveItem,
        itemId: String,
    ) {
        val type = item.packageFacet?.type ?: if (item.packageFacet != null) "unknown" else return
        throw UnsupportedRemoteObjectDownloadException(
            "OneDrive item $itemId is a package ($type), not a file; refusing to download it",
            reason = if (type.equals("oneNote", ignoreCase = true)) "a OneNote notebook, not a file" else "a OneDrive package, not a file",
        )
    }

    private fun isMalwareDetected(body: String?): Boolean = body?.contains("\"code\":\"malwareDetected\"") == true

    private fun malwareRefusal(
        itemId: String,
        cause: Throwable? = null,
    ) = RemoteContentRefusedDownloadException(
        "OneDrive flagged item $itemId as malware; refusing to download it",
        reason = "flagged as malware by OneDrive",
        cause = cause,
    )

    // archive#329: a 401/403 on the pre-authenticated URL is re-resolved once; this is what the second one means. Returns when
    // the first one still is to be re-resolved, throws otherwise.
    private fun refuseExpiredUrl(
        outcome: DownloadOutcome.ExpiredUrl,
        itemId: String,
        alreadyReresolved: Boolean,
    ) {
        if (outcome.statusCode == HttpStatusCode.Forbidden.value && isMalwareDetected(outcome.body)) throw malwareRefusal(itemId)
        if (!alreadyReresolved) return
        // Only a 401 is an authentication failure. A 403 that persists on a fresh URL is an access refusal (before
        // archive#329 it surfaced as the generic download failure): keep that, so it cannot latch the stale-auth UX (archive#157).
        throw if (outcome.statusCode == HttpStatusCode.Forbidden.value) {
            GraphApiException("Download failed: ${HttpStatusCode.Forbidden} - ${outcome.body}", outcome.statusCode)
        } else {
            AuthenticationException("Authentication failed (${outcome.statusCode}) on a re-resolved download URL for item $itemId")
        }
    }

    // A fresh read of the item for a download whose URL went stale (archive#329) or served an HTML page, published to the URL
    // cache unless something observed the id anew meanwhile.
    private suspend fun reresolvedItem(itemId: String): DriveItem {
        val expected = downloadUrls.revision(itemId)
        val fresh = fetchItem(itemId).also { refuseIfMalware(it, itemId) }
        downloadUrls.put(listOf(fresh), mapOf(itemId to expected))
        return fresh
    }

    /** What a download brought: the bytes written, and the item metadata those bytes were read by. */
    data class DownloadedFile(val bytes: Long, val item: DriveItem)

    /**
     * [downloadFile] that also answers the item it read: the metadata whose download URL served the bytes (the re-resolved one
     * when the first URL went stale), so a caller can name the version that came down rather than the one it listed.
     */
    suspend fun downloadFileReading(
        itemId: String,
        destPath: Path,
    ): DownloadedFile {
        // A fresh URL held for the item spares the metadata GET (#417): the item carries the malware and package facets and
        // the hashes the receipt names, so the refusals run on it exactly as on a live read.
        val source = itemForDownload(itemId)
        var item = source.item.also { refuseIfMalware(it, itemId) }.also { refuseIfPackage(it, itemId) }
        // Held out of the cache while this download runs, put back when it succeeds: a download that fails (a stale URL, a
        // changed file) leaves no entry for the retry to trust, which then reads Graph.
        downloadUrls.forget(itemId)
        var downloadedBytes = 0L
        var url = item.downloadUrl ?: "${itemUrl(itemId)}/content"
        var authNeeded = item.downloadUrl == null
        var flakeAttempts = 0
        var throttleAttempts = 0
        var totalThrottleWaitMs = 0L
        var authRefreshed = false
        // A CDN edge that serves an HTML throttle page (HTTP 200,
        // Content-Type: text/html) instead of bytes can't be recovered by
        // re-GETting the same stale URL. Re-resolve the download URL once.
        var htmlReresolved = false
        // archive#329: the pre-authenticated @microsoft.graph.downloadUrl carries a tempauth
        // token that expires (~1 h). A 401/403 on that URL says nothing about account
        // auth: re-resolve the item once for a fresh URL before treating it as an
        // authentication failure. Bounded to a single re-resolve (no loop).
        var authUrlReresolved = false
        // #845: a refused Range is not repeated; the next attempt asks for the whole object, and a second refusal ends the call.
        var rangeRefusals = 0
        val slowRedial = OneDriveSlowRedial(slowStreams, destPath, itemId, onSlowStreamGauge) // #1415 R2: bounded re-dials of a slow stream
        // The token a 401 refused, until the replay that answers it takes it (#215): a forced refresh is for that
        // replay alone, so a throttle of the replayed request does not make the next attempt rotate again.
        var sentToken: String? = null
        var rejectedToken: String? = null
        while (true) {
            try {
                throttleBudget.awaitSlot()
                val rejected = rejectedToken
                rejectedToken = null
                val bearer = if (authNeeded) tokenProvider(rejected != null, rejected) else null
                if (bearer != null) sentToken = bearer
                val resumeFrom = if (rangeRefusals > 0) 0L else oneDriveResumeOffset(item, itemId, destPath)
                val statement =
                    httpClient.prepareGet(url) {
                        if (bearer != null) bearerAuth(bearer)
                        if (resumeFrom > 0L) header(HttpHeaders.Range, "bytes=$resumeFrom-")
                        // Ktor counts the request timeout to the end of `execute`, so the flat 10 minute cap cut every long transfer:
                        // sized from the declared size like an upload (the larger of that floor and the minimum-throughput time).
                        timeout { requestTimeoutMillis = UploadTimeoutPolicy.computeRequestTimeoutMs(item.size) }
                    }
                val outcome: DownloadOutcome =
                    statement.execute { response ->
                        if (authNeeded && response.status == HttpStatusCode.Unauthorized && !authRefreshed) {
                            return@execute DownloadOutcome.RetryAuth
                        }
                        if (!authNeeded && (response.status == HttpStatusCode.Unauthorized || response.status == HttpStatusCode.Forbidden)) {
                            return@execute DownloadOutcome.ExpiredUrl(response.status.value, readBoundedErrorBody(response))
                        }
                        if (response.status == HttpStatusCode.Unauthorized) {
                            throw AuthenticationException(
                                "Authentication failed (401): ${readBoundedErrorBody(response)}",
                            )
                        }
                        if (shouldBackoff(response, throttleAttempts, totalThrottleWaitMs)) {
                            val body = readBoundedErrorBody(response, maxBytes = 16384)
                            val waitMs = pickBackoffMsWithBody(response, body, throttleAttempts, totalThrottleWaitMs)
                            return@execute DownloadOutcome.Throttle(waitMs, response.status.value)
                        }
                        if (org.krost.unidrive.http.discardIfRangeRefused(response.status.value, resumeFrom, destPath)) return@execute DownloadOutcome.RangeRefused.also { rangeRefusals++ }
                        if (!response.status.isSuccess()) {
                            throw GraphApiException(
                                "Download failed: ${response.status} - ${readBoundedErrorBody(response)}",
                                response.status.value,
                            )
                        }
                        assertNotHtml(
                            response,
                            contextMsg = "Download itemId=$itemId",
                            expectHtml = org.krost.unidrive.http.isHtmlDocument(item.name, item.file?.mimeType),
                            expectedSize = if (resumeFrom > 0L || item.size <= 0L) null else item.size,
                        )
                        throttleBudget.recordSuccess()
                        val written =
                            writeOneDriveBody(response, destPath, item, itemId, resumeFrom, slowRedial, redialAllowed = rangeRefusals == 0)
                                ?: return@execute DownloadOutcome.RangeRefused.also { rangeRefusals++ }
                        downloadedBytes = written
                        DownloadOutcome.Done
                    }

                when (outcome) {
                    DownloadOutcome.Done -> {
                        // The borrowed entry goes back as it was borrowed — same observation, original fetch time, and only
                        // if nothing observed the id anew while this download ran (that download must not restore an older
                        // version over it). A re-resolved item is already published by its arm below.
                        source.held?.let { downloadUrls.putBack(it) }
                        return DownloadedFile(downloadedBytes, item)
                    }
                    DownloadOutcome.RangeRefused -> if (rangeRefusals > 1) throw PermanentDownloadFailureException("Download itemId=$itemId: the whole-object request after a refused range was answered unusably too; giving up") else continue
                    DownloadOutcome.RetryAuth -> {
                        log.info("Got 401 on download itemId={} — forcing token refresh and retrying once", itemId)
                        authRefreshed = true
                        rejectedToken = sentToken
                        continue
                    }
                    is DownloadOutcome.ExpiredUrl -> {
                        // archive#329: a 401/403 on a pre-authenticated URL can mean its tempauth token expired.
                        // Re-resolve once before surfacing a refusal from the fresh URL.
                        refuseExpiredUrl(outcome, itemId, authUrlReresolved)
                        authUrlReresolved = true
                        log.warn(
                            "Got {} on the pre-authenticated download URL itemId={} — re-resolving for a fresh URL and retrying once",
                            outcome.statusCode,
                            itemId,
                        )
                        item = reresolvedItem(itemId)
                        url = item.downloadUrl ?: "${itemUrl(itemId)}/content"
                        authNeeded = item.downloadUrl == null
                        continue
                    }
                    is DownloadOutcome.Throttle -> {
                        log.warn(
                            "Got {} on download itemId={} — throttled, waiting {}ms (attempt {}/{})",
                            outcome.statusCode,
                            itemId,
                            outcome.waitMs,
                            throttleAttempts + 1,
                            MAX_THROTTLE_ATTEMPTS,
                        )
                        throttleBudget.recordThrottle(outcome.waitMs)
                        delay(outcome.waitMs)
                        throttleAttempts++
                        totalThrottleWaitMs += outcome.waitMs
                        continue
                    }
                }
            } catch (e: AuthenticationException) {
                throw e
            } catch (e: PermanentDownloadFailureException) {
                throw e
            } catch (e: org.krost.unidrive.http.SlowStreamException) {
                slowRedial.redialled(e, item) // what arrived is in the partial and recorded: the next request asks for the rest
                continue
            } catch (e: GraphApiException) {
                // HTTP-status failures (403/404/etc) aren't short-read flakes; don't retry.
                if (e.statusCode == HttpStatusCode.Forbidden.value && isMalwareDetected(e.message)) {
                    throw malwareRefusal(itemId, e)
                }
                throw e
            } catch (e: kotlinx.coroutines.CancellationException) {
                 throw e
            } catch (e: Exception) {
                // An HTML error page can persist on the same CDN URL.
                // Resolve a fresh URL once. Subsequent HTML failures use the bounded flake retry below.
                if (isHtmlBodyFailure(e) && !htmlReresolved) {
                    htmlReresolved = true
                    log.warn(
                        "Download itemId={} returned an HTML page instead of bytes — re-resolving the " +
                            "download URL and retrying once: {}",
                        itemId,
                        e.message,
                    )
                    item = reresolvedItem(itemId)
                    url = item.downloadUrl ?: "${itemUrl(itemId)}/content"
                    authNeeded = item.downloadUrl == null
                    continue
                }
                flakeAttempts++
                if (flakeAttempts >= MAX_FLAKE_ATTEMPTS) {
                    log.warn("Graph download failed after {} attempts for itemId={}: {}", flakeAttempts, itemId, e.message)
                    throw e
                }
                val backoff = 2000L * (1L shl (flakeAttempts - 1)) // 2s, 4s
                log.warn(
                    "Graph download failed (attempt {}/{}), retrying in {}ms: {}",
                    flakeAttempts,
                    MAX_FLAKE_ATTEMPTS,
                    backoff,
                    e.message,
                )
                delay(backoff)
            }
        }
    }

  
    private fun pickBackoffMsWithBody(
        response: HttpResponse,
        body: String,
        attempts: Int,
        totalWaitMs: Long,
    ): Long {
        val retryAfterHeader = parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"])
        val retryAfterBody = parseRetryAfterFromJsonBody(body)?.let { it * 1000 }
        val backoffMs = boundedThrottleWaitMs(retryAfterHeader ?: retryAfterBody, DEFAULT_BACKOFF_START_MS * (1L shl attempts))
        val remainingBudget = MAX_TOTAL_THROTTLE_WAIT_MS - totalWaitMs
        return minOf(backoffMs, remainingBudget)
    }

    private fun parseRetryAfterFromJsonBody(body: String): Long? =
        try {
            val element = json.parseToJsonElement(body)
            element.jsonObject["error"]
                ?.jsonObject
                ?.get("retryAfterSeconds")
                ?.jsonPrimitive
                ?.longOrNull
                ?: element.jsonObject["retryAfterSeconds"]?.jsonPrimitive?.longOrNull
        } catch (_: Exception) {
            null
        }

    internal suspend fun uploadSimple(
        remotePath: String,
        size: Long,
        setRequestBody: HttpRequestBuilder.() -> Unit,
        fileSystemInfo: FileSystemInfo? = null,
        conflictBehavior: String = "replace",
        ifMatchETag: String? = null,
        // The existing item to replace in place, when the upload is an update addressed by id (see [SharedItemId]).
        itemId: String? = null,
    ): DriveItem {
        log.debug("Upload (simple): {} ({} bytes, conflictBehavior={})", remotePath, size, conflictBehavior)
        val encoded = encodePath(remotePath.removePrefix("/"))
        val uploadTimeoutMs = UploadTimeoutPolicy.computeRequestTimeoutMs(size)

        // conflictBehavior pins the simple-PUT and upload-session paths to the same overwrite
        // policy so it doesn't shift based on file size crossing the 4-MiB threshold. The
        // caller chooses: "replace" for an UPDATE of a file we own (a re-upload of a touched
        // file must not 409), "fail" for a CREATE so a pre-existing remote at the path is never
        // blind-overwritten (UD-366 data-loss), with the create-collision keep-both handled by
        // OneDriveProvider.upload.
        val contentUrl =
            if (itemId != null) {
                "${itemUrl(itemId)}/content"
            } else {
                "$driveBase/root:/$encoded:/content?@microsoft.graph.conflictBehavior=$conflictBehavior"
            }
        val response =
            sendThrottled(contentUrl, HttpMethod.Put) {
                timeout {
                    requestTimeoutMillis = uploadTimeoutMs
                    socketTimeoutMillis = uploadTimeoutMs
                }
                contentType(ContentType.Application.OctetStream)
                // archive#291: If-Match makes the content PUT conditional on the caller's view of the item
                // being current. A concurrent edit between the engine's plan and this PUT flips the
                // server-side eTag and Graph returns 412 Precondition Failed instead of silently
                // overwriting the other editor's change. Caller passes null to opt out (a NEW file,
                // or a call site without an eTag in hand). Mirrors the upload-session If-Match guard.
                if (ifMatchETag != null) header(HttpHeaders.IfMatch, ifMatchETag)
                setRequestBody()
            }

        requireSuccess(response, "Upload")

        val body = response.bodyAsText()
        val item = json.decodeFromString<DriveItem>(body)
        // The content changed: any held download URL for this id serves the old bytes from now on (#417).
        downloadUrls.invalidate(itemId ?: item.id)
        // A content-PUT cannot carry the fileSystemInfo facet inline; round-tripping
        // local mtime/ctime requires a follow-up PATCH on the just-created item.
        return if (fileSystemInfo != null) patchFileSystemInfo(itemId ?: item.id, fileSystemInfo) else item
    }

    // #968: also the time set after an upload (OneDriveSetTimes.kt), guarded by the recorded eTag.
    internal suspend fun patchFileSystemInfo(
        itemId: String,
        info: FileSystemInfo,
        ifMatchETag: String? = null,
    ): DriveItem {
        val body =
            buildJsonObject {
                putJsonObject("fileSystemInfo") {
                    info.createdDateTime?.let { put("createdDateTime", it) }
                    info.lastModifiedDateTime?.let { put("lastModifiedDateTime", it) }
                }
            }
        val response =
            sendThrottled(itemUrl(itemId), HttpMethod.Patch) {
                contentType(ContentType.Application.Json)
                if (ifMatchETag != null) header(HttpHeaders.IfMatch, ifMatchETag)
                setBody(body.toString())
            }
        requireSuccess(response, "fileSystemInfo PATCH")
        return json.decodeFromString<DriveItem>(response.bodyAsText())
    }

    suspend fun deleteItem(itemId: String, ifMatchETag: String? = null) {
        val response =
            sendThrottled(itemUrl(itemId), HttpMethod.Delete) {
                // archive#291: If-Match guards the delete against a concurrent edit between plan and apply.
                // A non-null eTag makes Graph return 412 Precondition Failed if the item moved on,
                // rather than destroying a version the engine never saw. Null = legacy unconditional.
                if (ifMatchETag != null) header(HttpHeaders.IfMatch, ifMatchETag)
            }

        // 404 is "already gone", a delete's own success.
        if (response.status != HttpStatusCode.NotFound) requireSuccess(response, "Delete")
    }

    /**
     * archive#1178: permanently delete the item, bypassing the recycle bin (`POST .../items/{id}/permanentDelete`).
     * Only `rm --permanent` reaches this. 404 is already-gone (idempotent), like [deleteItem]; every other
     * non-success is an error (a SharePoint library can answer 501 for what its settings do not allow).
     */
    suspend fun permanentDeleteItem(itemId: String) {
        val response = sendThrottled("${itemUrl(itemId)}/permanentDelete", HttpMethod.Post)

        if (response.status != HttpStatusCode.NotFound) requireSuccess(response, "Permanent delete")
    }

    suspend fun createFolder(
        name: String,
        parentPath: String?,
    ): DriveItem {
        log.debug("mkdir: {}/{}", parentPath ?: "/", name)
        val url =
            if (parentPath == null || parentPath == "/") {
                "$driveBase/root/children"
            } else {
                val clean = parentPath.removePrefix("/")
                "$driveBase/root:/${encodePath(clean)}:/children"
            }

        val requestBody =
            buildJsonObject {
                put("name", name)
                putJsonObject("folder") {}
            }
        val response =
            sendThrottled(url, HttpMethod.Post) {
                contentType(ContentType.Application.Json)
                setBody(requestBody.toString())
            }

        requireSuccess(response, "Create folder")

        return json.decodeFromString<DriveItem>(response.bodyAsText())
    }

    // A shared item can be renamed where it is. A new folder would be one of the caller's own drive, and an item
    // cannot be moved from another user's drive into it with a PATCH.
    private fun requireRenameOnly(
        itemId: String,
        changesFolder: Boolean,
        oldPath: String?,
        newPath: String,
    ) {
        if (changesFolder && SharedItemId.isShared(itemId)) {
            throw ProviderException("OneDrive cannot move the shared item '$oldPath' to '$newPath': a shared item can only be renamed in place")
        }
    }

    suspend fun moveItem(
        itemId: String,
        newPath: String,
        oldPath: String? = null,
        ifMatchETag: String? = null,
    ): DriveItem {
        // UD-753: per-operation log moved to SyncEngine.applyMoveRemote.
        val cleanPath = newPath.removePrefix("/")
        val newName = cleanPath.substringAfterLast("/")
        val newParentPath = cleanPath.substringBeforeLast("/", "")
        val oldParentPath = oldPath?.removePrefix("/")?.substringBeforeLast("/", "")
        val changesFolder = oldParentPath == null || newParentPath != oldParentPath
        requireRenameOnly(itemId, changesFolder, oldPath, newPath)

        val body =
            buildJsonObject {
                put("name", newName)
                if (changesFolder) {
                    val parentItem =
                        if (newParentPath.isEmpty()) {
                            getItemByPath("")
                        } else {
                            getItemByPath(newParentPath)
                        }
                    putJsonObject("parentReference") {
                        put("id", parentItem.id)
                    }
                }
            }

        val response =
            sendThrottled(itemUrl(itemId), HttpMethod.Patch) {
                contentType(ContentType.Application.Json)
                // If-Match makes the PATCH conditional on the caller's view of the item being
                // current. A concurrent edit between getItemByPath and moveItem flips the
                // server-side eTag and the PATCH surfaces 412 Precondition Failed instead of
                // silently overwriting the other editor's change. Caller passes null to opt
                // out (legacy call sites without an eTag in hand).
                if (ifMatchETag != null) header(HttpHeaders.IfMatch, ifMatchETag)
                setBody(body.toString())
            }

        requireSuccess(response, "Move")

        return json.decodeFromString<DriveItem>(response.bodyAsText())
    }

    suspend fun uploadLargeFileFrom(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        onProgress: ((Long, Long) -> Unit)? = null,
        fileSystemInfo: FileSystemInfo? = null,
        conflictBehavior: String = "replace",
        ifMatchETag: String? = null,
        itemId: String? = null,
    ): DriveItem {
        val fileSize = source.length
        log.debug("Upload (chunked): {} ({} bytes, conflictBehavior={})", remotePath, fileSize, conflictBehavior)

        // Two attempts: the probe-then-PUT race window means a session reported alive at
        // resolveUploadSession can be gone by the first chunk. A second attempt with a
        // freshly-minted session closes that race transparently to the caller.
        // #748 finding 11: only the session's own 404/410 (UploadSessionGoneException) is retried. A 404 from the create
        // or a path lookup (a parent folder that no longer exists) is the real error and surfaces at once.
        var lastSessionGone: GraphApiException? = null
        repeat(2) { attempt ->
            try {
                return uploadLargeFileOnce(source, UploadTarget(remotePath, itemId), fileSize, onProgress, fileSystemInfo, conflictBehavior, ifMatchETag)
            } catch (e: UploadSessionGoneException) {
                if (attempt == 0) {
                    log.info(
                        "OneDrive upload session for {} was gone (status {}); creating a fresh session and retrying once",
                        remotePath,
                        e.statusCode,
                    )
                    sessionStore.delete(remotePath)
                    lastSessionGone = e
                } else {
                    throw e
                }
            }
        }
        // Both attempts surfaced session-gone — propagate the last one so the caller sees
        // a definitive failure rather than a silent loop.
        throw lastSessionGone ?: GraphApiException("Upload retry loop exited without result")
    }

    private suspend fun uploadLargeFileOnce(
        source: org.krost.unidrive.UploadSource,
        target: UploadTarget,
        fileSize: Long,
        onProgress: ((Long, Long) -> Unit)?,
        fileSystemInfo: FileSystemInfo?,
        conflictBehavior: String = "replace",
        ifMatchETag: String? = null,
    ): DriveItem {
        val remotePath = target.remotePath
        val itemId = target.itemId
        val (uploadUrl, initialOffset) =
            resolveUploadSession(source, target, fileSize, fileSystemInfo, conflictBehavior, ifMatchETag)
        val chunkSize = config.uploadFragmentMib.toLong() * 1024 * 1024 // 10 MiB unless the profile says upload_fragment_mb (a multiple of 320 KiB)
        if (initialOffset > 0) log.debug("Upload resuming at offset {} / {} bytes", initialOffset, fileSize)
        var offset = initialOffset
        var result: DriveItem? = null
        try {
            while (offset < fileSize) {
                val currentChunkSize = minOf(chunkSize, fileSize - offset).toInt()
                val endByte = offset + currentChunkSize - 1
                // The chunk is streamed from the file for each try, never held on the heap: the bytes are on disk
                // already, and a retry that resumes inside the chunk just starts its range later.
                val chunkResult = uploadChunkWithRetry(uploadUrl, source, offset, endByte, fileSize)
                if (chunkResult is ChunkUploadResult.Committed) {
                    offset = chunkResult.nextOffset
                    log.debug("Upload progress: {}/{} bytes", offset, fileSize)
                    onProgress?.invoke(offset, fileSize)
                    continue
                }
                if (chunkResult is ChunkUploadResult.GoneAfterLostAnswer) {
                    result = committedAfterLostAnswer(source, target, fileSize) ?: throw chunkResult.failure
                    onProgress?.invoke(fileSize, fileSize)
                    break
                }

                val response = (chunkResult as ChunkUploadResult.Response).response
                when (response.status.value) {
                    200, 201 -> result = json.decodeFromString<DriveItem>(response.bodyAsText())
                    202 -> {} // More chunks needed
                    else -> throw GraphApiException(
                        "Chunk upload failed at offset $offset: ${response.status} - ${response.bodyAsText()}",
                        response.status.value,
                    )
                }
                offset += currentChunkSize
                log.debug("Upload progress: {}/{} bytes", offset, fileSize)
                onProgress?.invoke(offset, fileSize)
            }
        } catch (e: UploadSessionGoneException) {
            // The server reported the session gone: its record goes, there is nothing to cancel.
            sessionStore.delete(remotePath)
            throw e
        } catch (e: GraphApiException) {
            // Terminal 4xx responses cannot be resumed. Keep the session for 408/429
            // and server errors so a later attempt can continue from its committed offset.
            // A terminal answer (a 409 on the final chunk among them) leaves a live session behind: it is cancelled.
            if (e.statusCode in 400..499 && e.statusCode != 408 && e.statusCode != 429) {
                discardSession(remotePath, uploadUrl)
            }
            throw e
        }

        // #748 finding 2: every byte is with the session (the final chunk's answer was lost and the probe says it is in,
        // or the stored session expects nothing more) but no item came back. The item at the target is the upload's only
        // when it holds these bytes: a sibling at the path (one a `rename` avoided, the file a `fail` met) is not.
        val uploadedItem = result ?: committedAfterLostAnswer(source, target, fileSize)
        if (uploadedItem == null) {
            // The session never committed (a failed commit, a conflict at the end): resuming it would end the same way on
            // every attempt. It is discarded; the session-gone retry creates a fresh one.
            discardSession(remotePath, uploadUrl)
            throw UploadSessionGoneException(
                "OneDrive upload session for $remotePath holds every byte but returned no item and none at the target " +
                    "holds these bytes; discarding the session",
                410,
            )
        }
        // Graph removes a completed session itself: only the record goes.
        sessionStore.delete(remotePath)
        uploadReservations.release(remotePath)
        downloadUrls.invalidate(itemId ?: uploadedItem.id)
        return uploadedItem
    }

    // A try of the final chunk ended without its answer and the session is now gone. Graph removes a session once its
    // upload is complete, so a lost answer to the last PUT looks like an expired session (the probe answers 404, or tells
    // no range and the resent chunk gets 404). The item is looked up: when it holds these bytes (same size and
    // quickXorHash as the local file) the upload is done and the item is returned, so the upload is not started again
    // from byte 0 and a replace does not meet its own write as a 412. Null when that cannot be told; the session-gone
    // failure stands then.
    private suspend fun committedAfterLostAnswer(
        source: org.krost.unidrive.UploadSource,
        target: UploadTarget,
        fileSize: Long,
    ): DriveItem? {
        val item =
            try {
                if (target.itemId != null) getItemById(target.itemId) else getItemByPath(target.remotePath)
            } catch (_: GraphApiException) {
                return null
            } catch (_: java.io.IOException) {
                return null
            } catch (_: kotlinx.serialization.SerializationException) {
                return null
            }
        val wantedName = target.remotePath.substringAfterLast('/')
        val sameName = target.itemId != null || item.name?.let { OneDriveServerNames.sameName(it, wantedName) } == true
        if (!sameName) return null
        val remoteHash = item.file?.hashes?.quickXorHash
        if (item.isFolder || remoteHash == null || item.size != fileSize) return null
        val localHash =
            try {
                withContext(Dispatchers.IO) { source.open(0).use { QuickXorHash.of(it) } }
            } catch (_: java.io.IOException) {
                return null
            }
        if (localHash != remoteHash) return null
        log.info(
            "OneDrive upload of {}: the upload session returned no item, but the item holds these bytes (same size and " +
                "quickXorHash); the upload is complete",
            target.remotePath,
        )
        return item
    }

    /**
     * Returns the upload URL and the byte offset to start from.
     * Checks [sessionStore] first; if a session of this local revision exists that this upload may resume (see
     * [mayResume]), queries its status to find the committed offset. If none, creates a fresh session and persists it.
     */
    private suspend fun resolveUploadSession(
        source: org.krost.unidrive.UploadSource,
        target: UploadTarget,
        fileSize: Long,
        fileSystemInfo: FileSystemInfo? = null,
        conflictBehavior: String = "replace",
        ifMatchETag: String? = null,
    ): Pair<String, Long> {
        val remotePath = target.remotePath
        val localMtimeMillis = source.modifiedMillis
        val resumable =
            sessionStore.getSession(remotePath)?.takeIf { source.resumeKey != null } // GHSA-2gr6: no resume key, no resume
                ?.let { usableStoredSession(remotePath, it, fileSize, localMtimeMillis, conflictBehavior, ifMatchETag) }
        if (resumable != null) {
            resumeStoredSession(remotePath, resumable)?.let { return it }
        }
        return createUploadSession(target, fileSize, localMtimeMillis, fileSystemInfo, conflictBehavior, ifMatchETag)
    }

    // The stored session when this upload may resume it; otherwise it is discarded and null is returned.
    private suspend fun usableStoredSession(
        remotePath: String,
        stored: UploadSessionStore.StoredSession,
        fileSize: Long,
        localMtimeMillis: Long,
        conflictBehavior: String,
        ifMatchETag: String?,
    ): UploadSessionStore.StoredSession? {
        // Bind the session to the local file's identity: resuming a session whose committed
        // offset points into different local bytes would assemble OLD[0..offset) + NEW[offset..)
        // on the remote — silent corruption. Any size/mtime mismatch (or a legacy entry that
        // getSession dropped) discards the stale session and forces a fresh one.
        if (stored.localSize != fileSize || stored.localMtimeMillis != localMtimeMillis) {
            log.info(
                "OneDrive upload session for {} was for a different local revision (stored {}B/{}, now {}B/{}); discarding and creating a fresh session",
                remotePath,
                stored.localSize,
                stored.localMtimeMillis,
                fileSize,
                localMtimeMillis,
            )
            discardSession(remotePath, stored.uploadUrl)
            return null
        }
        // If-Match guard: a stored session that could overwrite more than this upload allows must not be reused.
        // Resuming such a session would skip the createUploadSession If-Match check entirely,
        // silently overwriting a concurrent remote edit that the caller is trying to detect.
        // It is not discarded either: it holds the progress of these same bytes. A create asks for `fail` first and,
        // when the name is taken, goes on as a guarded replace or a keep-both; the replay of that create takes the same
        // way and must find the session of the second step (archive#1175). A fresh session created now replaces it.
        if (!mayResume(stored, conflictBehavior, ifMatchETag)) {
            log.info(
                "OneDrive upload session for {} was created under a different If-Match guard or conflict behaviour " +
                    "(stored={}/{}, now={}/{}); keeping it for an upload that asks for that and creating a fresh session",
                remotePath,
                stored.ifMatchETag,
                stored.conflictBehavior,
                ifMatchETag,
                conflictBehavior,
            )
            return null
        }
        if (stored.conflictBehavior != null && (stored.conflictBehavior != conflictBehavior || stored.ifMatchETag != ifMatchETag)) {
            log.info(
                "OneDrive upload of {} resumes its session of conflictBehavior={} (If-Match {}) although this attempt asks for {} (If-Match {}): " +
                    "one session per file revision, its progress is kept",
                remotePath,
                stored.conflictBehavior,
                stored.ifMatchETag,
                conflictBehavior,
                ifMatchETag,
            )
        }
        return stored
    }

    // Probes a stored session for the offset the server holds. Graph extends the session's lifetime on activity, so the
    // stored expiry is an upper-bound hint, not authoritative. Only an answer that says the session is gone or unusable
    // discards it (null: a fresh one is created). A probe that breaks off or meets a 5xx/408/429 is retried on the chunk
    // back-off; when that is spent the failure is thrown and the session stays stored, so a dropping uplink does not
    // lose the progress once per attempt (archive#1175).
    private suspend fun resumeStoredSession(
        remotePath: String,
        stored: UploadSessionStore.StoredSession,
    ): Pair<String, Long>? {
        val parsedSession =
            when (val probe = probeStoredSession(remotePath, stored.uploadUrl)) {
                is SessionProbe.Alive -> probe.session
                is SessionProbe.Unusable -> {
                    log.info("Upload session for {} is gone or unusable ({}); creating new session", remotePath, probe.reason)
                    if (probe.gone) sessionStore.delete(remotePath) else discardSession(remotePath, stored.uploadUrl)
                    return null
                }
            }
        // Refresh local hint from the server-reported expiry; an inactive session
        // shrinks toward its original expiry, an active one stretches up to 14 d.
        parsedSession.expirationDateTime
            ?.let { runCatching { java.time.Instant.parse(it) }.getOrNull() }
            ?.let { sessionStore.put(remotePath, stored.copy(expiresAt = it.toString())) }
        // #748 finding 2: a live session that names no range expects no more bytes. Starting at 0 would send the whole
        // file into 416s; the end of the file sends nothing and lets the upload check the item instead.
        val committedOffset = parsedSession.nextExpectedRanges.nextExpectedStart() ?: stored.localSize
        log.info(
            "Upload session resumed: {} at offset {} (server expiry {})",
            remotePath,
            committedOffset,
            parsedSession.expirationDateTime,
        )
        return stored.uploadUrl to committedOffset
    }

    // Asks the stored session for its state, on the chunk back-off while the answer is transient. Throws the last
    // transient failure (the IOException, or a GraphApiException with the status) when the tries are spent.
    private suspend fun probeStoredSession(
        remotePath: String,
        uploadUrl: String,
    ): SessionProbe {
        for ((attempt, delayMs) in CHUNK_RETRY_DELAYS_MS.withIndex()) {
            when (val probe = probeStoredSessionOnce(uploadUrl, delayMs)) {
                is SessionProbe -> return probe
                is TransientProbe -> {
                    if (attempt == CHUNK_RETRY_DELAYS_MS.lastIndex) throw probe.failure
                    log.info(
                        "Upload session status probe for {} failed ({}); keeping the session and asking again (retry {} of {})",
                        remotePath,
                        probe.failure.message,
                        attempt + 1,
                        CHUNK_RETRY_DELAYS_MS.lastIndex,
                    )
                    delay(probe.waitMs)
                }
            }
        }
        // Unreachable: the last try returns or throws
        throw GraphApiException("Upload session status probe for $remotePath ended without an answer")
    }

    // One status probe: Alive or Unusable (the server's answer is final), or a TransientProbe with the wait before the
    // next try (the probe broke off, or the server answered 408, 429 or 5xx).
    private suspend fun probeStoredSessionOnce(
        uploadUrl: String,
        delayMs: Long,
    ): SessionProbeOutcome {
        val response =
            try {
                httpClient.get(uploadUrl)
            } catch (e: java.io.IOException) {
                return TransientProbe(e, delayMs)
            }
        val status = response.status.value
        return when {
            response.status.isSuccess() -> {
                val body =
                    try {
                        response.bodyAsText()
                    } catch (e: java.io.IOException) {
                        return TransientProbe(e, delayMs)
                    }
                runCatching { json.decodeFromString<UploadSession>(body) }.getOrNull()?.let { SessionProbe.Alive(it) }
                    ?: SessionProbe.Unusable("unreadable status answer")
            }
            status == 429 -> {
                // #220: the probe waits the same bounded value it records, as the reads do.
                val waitMs = boundedThrottleWaitMs(parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"]), delayMs)
                throttleBudget.recordThrottle(waitMs)
                TransientProbe(GraphApiException("Upload session status probe was rate limited: ${response.status}", status), waitMs)
            }
            status == 408 || status >= 500 -> {
                if (status == 503) throttleBudget.recordThrottle(delayMs)
                TransientProbe(GraphApiException("Upload session status probe failed: ${response.status}", status), delayMs)
            }
            // 404 (the documented answer for a session that no longer exists), 410, and any other 4xx: the session
            // cannot be used again, the same rule the chunk loop applies to a terminal 4xx.
            else -> SessionProbe.Unusable("status $status", gone = status == 404 || status == 410)
        }
    }

    private suspend fun requireCreatedSession(sessionResponse: HttpResponse) {
        requireSuccess(sessionResponse, "Create upload session")
    }

    private suspend fun createUploadSession(
        target: UploadTarget,
        fileSize: Long,
        localMtimeMillis: Long,
        fileSystemInfo: FileSystemInfo?,
        conflictBehavior: String,
        ifMatchETag: String?,
    ): Pair<String, Long> {
        val remotePath = target.remotePath
        val itemId = target.itemId
        val encoded = encodePath(remotePath.removePrefix("/"))
        val sessionBody =
            buildJsonObject {
                putJsonObject("item") {
                    put("@microsoft.graph.conflictBehavior", conflictBehavior)
                    // No item.fileSize (#16 sent it for an early quota check): OneDrive Personal answers every session create
                    // that carries it with 400 invalidRequest, measured 2026-11-22 (with it 400, without it 200, same file and
                    // path). A full drive still refuses typed: a 507 from a chunk is InsufficientRemoteSpaceException.
                    if (fileSystemInfo != null) {
                        putJsonObject("fileSystemInfo") {
                            fileSystemInfo.createdDateTime?.let { put("createdDateTime", it) }
                            fileSystemInfo.lastModifiedDateTime?.let { put("lastModifiedDateTime", it) }
                        }
                    }
                }
            }
        val announced = conflictBehavior == "fail" && itemId == null && uploadReservations.announce(remotePath, serverClock.now(), fileSystemInfo)
        val sessionResponse =
            sendThrottled(
                if (itemId != null) "${itemUrl(itemId)}/createUploadSession" else "$driveBase/root:/$encoded:/createUploadSession",
                HttpMethod.Post,
            ) {
                contentType(ContentType.Application.Json)
                // If-Match makes the session-create conditional on the caller's view of the item
                // being current. A concurrent edit between the metadata fetch and this call flips
                // the server-side eTag and Graph returns 412 Precondition Failed instead of
                // silently overwriting the other editor's change. Caller passes null to opt out
                // (new files or call sites without an eTag in hand).
                if (ifMatchETag != null) header(HttpHeaders.IfMatch, ifMatchETag)
                setBody(sessionBody.toString())
            }

        if (announced && isTerminalStatus(sessionResponse.status.value)) uploadReservations.withdraw(remotePath)
        requireCreatedSession(sessionResponse)
        val session = json.decodeFromString<UploadSession>(sessionResponse.bodyAsText())
        val url =
            session.uploadUrl ?: throw GraphApiException(
                "Create upload session succeeded but response has no uploadUrl: " +
                    sessionResponse.bodyAsText().take(200),
                200,
            )
        val expiresAt =
            session.expirationDateTime
                ?.let { runCatching { java.time.Instant.parse(it) }.getOrNull() }
                ?: java.time.Instant
                    .now()
                    .plusSeconds(86_400) // fallback: 24 h

        // The store keeps one session per path: the one this replaces would be lost to the store, so it is cancelled.
        sessionStore.getSession(remotePath)?.uploadUrl?.takeIf { it != url }?.let { cancelUploadSession(remotePath, it) }
        sessionStore.put(remotePath, url, expiresAt, fileSize, localMtimeMillis, ifMatchETag, conflictBehavior)
        if (conflictBehavior == "fail" && itemId == null) recordReservedItem(remotePath, serverTimeOf(sessionResponse.headers[HttpHeaders.Date]))
        log.info("Upload session created: {} ({} bytes, conflictBehavior={})", remotePath, fileSize, conflictBehavior)
        return url to 0L
    }

    /**
     * Upload one chunk, retrying it on a transient failure: a 408 or 5xx, a 429, a 416 (the server already holds part
     * of the range), or a PUT that broke off with an IOException (a dropped connection, a timeout, the watchdog's cut of
     * a server that never answers). Before a retry (but a 429's) the session is queried for the offset the server
     * holds, so bytes it accepted are not sent again. When the retries are spent the last failure is thrown; the stored
     * session stays for the next attempt (archive#1175: one dropped connection used to cost the whole attempt).
     */
    private suspend fun uploadChunkWithRetry(
        uploadUrl: String,
        source: org.krost.unidrive.UploadSource,
        offset: Long,
        endByte: Long,
        fileSize: Long,
    ): ChunkUploadResult {
        var currentOffset = offset
        // Set once a try ended without the chunk's answer (it broke off, or met a status after which the session is
        // probed): the server may hold the chunk although nothing said so.
        var answerLost = false

        for ((attempt, delayMs) in CHUNK_RETRY_DELAYS_MS.withIndex()) {
            val lastTry = attempt == CHUNK_RETRY_DELAYS_MS.lastIndex
            // Chunks are the bulk of the write traffic: they take a slot like every other request, so an
            // open throttle circuit holds them back too.
            throttleBudget.awaitSlot()
            val response =
                try {
                    putChunk(uploadUrl, source, currentOffset, endByte, fileSize)
                } catch (e: java.io.IOException) {
                    if (lastTry || !retryableChunkIo(e)) throw e
                    log.info(
                        "Chunk upload {}-{}/{} broke off ({}); probing the session and sending the chunk again (retry {} of {})",
                        currentOffset, endByte, fileSize, e.message, attempt + 1, CHUNK_RETRY_DELAYS_MS.lastIndex,
                    )
                    null
                }
            if (response != null && response.status.value in 200..202) {
                throttleBudget.recordSuccess()
                return ChunkUploadResult.Response(response)
            }
            val retry =
                try {
                    response?.let { chunkRetryAfterAnswer(it, currentOffset, delayMs, lastTry) } ?: ChunkRetry(delayMs, probe = true)
                } catch (e: GraphApiException) {
                    return goneAfterLostFinalAnswer(e, answerLost, endByte, fileSize)
                }
            if (retry.probe) answerLost = true
            delay(retry.waitMs)
            if (!retry.probe) continue

            val probed =
                try {
                    probeCommittedOffset(uploadUrl, currentOffset)
                } catch (e: GraphApiException) {
                    return goneAfterLostFinalAnswer(e, answerLost, endByte, fileSize)
                }
            val nextStart = probed ?: continue
            if (nextStart > endByte) {
                // The server accepted the entire chunk but its response was lost.
                // Advance the outer loop instead of retrying an empty byte range.
                return ChunkUploadResult.Committed(nextStart)
            }
            if (nextStart > currentOffset) {
                // Server committed some bytes; the next try sends only the rest of the chunk's range.
                currentOffset = nextStart
            }
        }

        // Unreachable — loop always throws or returns
        throw GraphApiException("Upload chunk failed at offset $currentOffset")
    }

    private fun retryableChunkIo(e: java.io.IOException): Boolean = e !is org.krost.unidrive.UploadSourceChangedException

    // A session gone (404/410) after a try of the final chunk ended without its answer: that try may have completed the
    // upload, and Graph removes a completed session, so the caller looks the item up before it calls the session gone.
    // Any other [failure] is thrown.
    private fun goneAfterLostFinalAnswer(
        failure: GraphApiException,
        answerLost: Boolean,
        endByte: Long,
        fileSize: Long,
    ): ChunkUploadResult {
        val gone = failure is UploadSessionGoneException
        if (gone && answerLost && endByte == fileSize - 1) return ChunkUploadResult.GoneAfterLostAnswer(failure)
        throw failure
    }

    // One chunk PUT under the write-progress watchdog: a server that takes the body and never answers (archive#1175: one PUT
    // hung for more than 28 minutes with no error) is cut after the response wait, a link that stops moving after the
    // idle window. The engine's own timeouts become the outer net behind both.
    private suspend fun putChunk(
        uploadUrl: String,
        source: org.krost.unidrive.UploadSource,
        from: Long,
        endByte: Long,
        fileSize: Long,
    ): HttpResponse {
        val size = endByte - from + 1
        val progress = UploadProgress(size)
        val responseWaitMs = UploadTimeoutPolicy.computeResponseWaitMs(size, uploadWatchdog.responseWaitFloorMs)
        val outerLimitMs =
            UploadTimeoutPolicy.computeWatchedOuterLimitMs(size, CHUNK_OUTER_MIN_THROUGHPUT_BYTES_PER_SECOND, uploadWatchdog.idleWindowMs, responseWaitMs)
        return try {
            withUploadWatchdog(progress, uploadWatchdog.idleWindowMs, responseWaitMs, uploadWatchdog.tickMs, what = "Chunk upload $from-$endByte/$fileSize") {
                httpClient.put(uploadUrl) {
                    timeout {
                        requestTimeoutMillis = outerLimitMs
                        socketTimeoutMillis = outerLimitMs
                    }
                    header("Content-Range", "bytes $from-$endByte/$fileSize")
                    setBody(progressTrackingSourceRangeBody(source, from, size, progress))
                }
            }
        } catch (e: UploadWatchdogException) {
            log.warn("{} ({})", e.message, e.reason)
            throw e
        }
    }

    // How to go on after the server answered a chunk PUT with [response] (not 2xx): the wait before the next try and
    // whether the session is probed first. Throws when the answer is final or the retries are spent.
    private suspend fun chunkRetryAfterAnswer(
        response: HttpResponse,
        currentOffset: Long,
        delayMs: Long,
        lastTry: Boolean,
    ): ChunkRetry {
        val status = response.status.value
        val failure =
            when {
                // Session expired or gone — surface as a 404/410 so uploadLargeFile's two-attempt
                // wrapper recognises it and retries with a fresh session.
                status == 404 || status == 410 ->
                    UploadSessionGoneException(
                        "OneDrive upload session is gone (status $status) at offset $currentOffset; " +
                            "the server cleaned it up between probe and PUT — a fresh session will be created on retry",
                        status,
                    )
                // Rate limit — retry with backoff
                status == 429 -> {
                    // #220: the chunk waits the same bounded value it records, as the reads do (it used to wait the
                    // raw hint, up to an hour).
                    val waitMs = boundedThrottleWaitMs(parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"]), delayMs)
                    throttleBudget.recordThrottle(waitMs)
                    if (!lastTry) return ChunkRetry(waitMs, probe = false)
                    GraphApiException("Rate limited (429) at offset $currentOffset after ${CHUNK_RETRY_DELAYS_MS.size} retries: ${response.status}", status)
                }
                // #16: the drive is full; a retry meets the same answer, and the stored session can resume once space is freed.
                status == INSUFFICIENT_STORAGE -> remoteSpaceRefused("Chunk upload at offset $currentOffset", truncateErrorBody(response.bodyAsText()), extractRequestId(response))
                // Transient server error (5xx, 408), or a range the server already holds part of (416: a resend after
                // a broken PUT whose probe told nothing) — query status and retry
                status == 408 || status == 416 || status >= 500 -> {
                    if (status == 503) throttleBudget.recordThrottle(delayMs) // 503 is a throttle signal, as on reads
                    if (!lastTry) return ChunkRetry(delayMs, probe = true)
                    GraphApiException("Chunk upload failed after ${CHUNK_RETRY_DELAYS_MS.size} retries at offset $currentOffset: ${response.status}", status)
                }
                // Permanent client error — don't retry
                else -> GraphApiException("Chunk upload failed at offset $currentOffset: ${response.status} - ${response.bodyAsText()}", status)
            }
        throw failure
    }

    // The offset the session expects next, or null when the probe told nothing (it broke off, or the server erred); a
    // session the server reports gone throws.
    private suspend fun probeCommittedOffset(
        uploadUrl: String,
        currentOffset: Long,
    ): Long? {
        val statusResponse =
            try {
                httpClient.get(uploadUrl)
            } catch (e: java.io.IOException) {
                log.info("Upload session status probe at offset {} broke off ({}); retrying the chunk from the offset it had", currentOffset, e.message)
                return null
            }
        if (statusResponse.status.value == 404 || statusResponse.status.value == 410) {
            throw UploadSessionGoneException("Upload session expired while retrying at offset $currentOffset", statusResponse.status.value)
        }
        if (!statusResponse.status.isSuccess()) return null
        val body =
            try {
                statusResponse.bodyAsText()
            } catch (e: java.io.IOException) {
                log.info("Upload session status probe at offset {} broke off ({}); retrying the chunk from the offset it had", currentOffset, e.message)
                return null
            }
        return runCatching { json.decodeFromString<UploadSession>(body) }.getOrNull()?.nextExpectedRanges.nextExpectedStart()
    }

    // #1385: the upload of [remotePath] is given up for good: its stored session, if any, is cancelled. The record stays until the
    // server acknowledged the cancel, so a failed cancel is thrown and asked again; it is never lost while the session lives.
    internal suspend fun discardStoredSession(remotePath: String) {
        val stored = sessionStore.getSession(remotePath) ?: return
        if (!cancelUploadSession(remotePath, stored.uploadUrl)) throw GraphApiException("the upload session of $remotePath was not cancelled")
        sessionStore.delete(remotePath)
    }

    // A session that is given up: its record goes, and it is cancelled on the server.
    private suspend fun discardSession(
        remotePath: String,
        uploadUrl: String,
    ) {
        sessionStore.delete(remotePath)
        cancelUploadSession(remotePath, uploadUrl)
    }

    // #69: an upload session that is given up is cancelled (DELETE on its upload URL), so the server does not keep it, and
    // whatever it holds, until it expires. The upload URL is pre-authenticated: Graph wants no Authorization header on
    // it, so the request bypasses sendThrottled. Best effort: a failed cancel is logged once and never fails the upload;
    // the session then expires on the server as before. A 404 means it is gone already. True when the server answered for good
    // (a success, a 404, or another 4xx that asking again cannot change); false when it may be asked again.
    private suspend fun cancelUploadSession(
        remotePath: String,
        uploadUrl: String,
    ): Boolean {
        val response =
            try {
                httpClient.delete(uploadUrl) {
                    timeout { requestTimeoutMillis = UPLOAD_SESSION_CANCEL_TIMEOUT_MS }
                }
            } catch (e: java.io.IOException) {
                log.warn("Cancelling the upload session of {} failed ({}); it expires on the server", LogPath.of(remotePath), e.javaClass.simpleName)
                log.debug("Cancelling the upload session of {} failed ({}); it expires on the server", remotePath, e.message)
                return false
            }
        if (response.status.isSuccess() || response.status == HttpStatusCode.NotFound) {
            log.debug("Upload session of {} cancelled ({})", remotePath, response.status)
            return true
        }
        log.warn("Cancelling the upload session of {} answered {}; it expires on the server", LogPath.of(remotePath), response.status)
        log.debug("Cancelling the upload session of {} answered {}; it expires on the server", remotePath, response.status)
        return isTerminalStatus(response.status.value)
    }

    private fun List<String>?.nextExpectedStart(): Long? = this?.firstOrNull()?.substringBefore("-")?.toLongOrNull()

    internal suspend fun authenticatedRequest(
        url: String,
        method: HttpMethod = HttpMethod.Get,
    ): HttpResponse = requireSuccess(sendThrottled(url, method))

    private suspend fun authenticatedRequest(
        url: String,
        method: HttpMethod,
        body: String,
    ): HttpResponse =
        requireSuccess(
            sendThrottled(url, method) {
                setBody(body)
                contentType(ContentType.Application.Json)
            },
        )

    /**
     * archive#293: the one path every Graph request that does not stream goes through, reads and writes alike.
     *
     * Before each attempt it takes a slot from [throttleBudget] (the shared circuit breaker and token
     * bucket), so a throttle storm brakes writes as well as reads. A 401 is retried once with a forced
     * token refresh. A 429 or 503 is retried with the server's Retry-After (or exponential backoff) up
     * to [MAX_THROTTLE_ATTEMPTS] times within [MAX_TOTAL_THROTTLE_WAIT_MS], and every throttle is
     * recorded on the budget. This is the Graph row of the canonical matrix in [HttpRetryBudget].
     *
     * [configure] builds the request afresh for every attempt, so a body is sent again intact. The final
     * response is returned as it is, whatever its status: a caller that needs a particular error for a
     * status (a delete that treats 404 as done, a create that reads 409) keeps its own mapping; the
     * rest use [requireSuccess]. Only 401, 429 and 503 are retried: the answers Graph gives instead of
     * acting on a request. A 409, 412 or 5xx other than 503 can mean the write took effect, so it
     * reaches the caller and is never repeated here.
     */
    internal suspend fun sendThrottled(
        endpoint: String,
        method: HttpMethod,
        configure: suspend HttpRequestBuilder.() -> Unit = {},
    ): HttpResponse {
        // Paging and delta links come from response bodies (and are kept as the persisted cursor): the bearer token goes
        // only to the Graph origin, never to whatever host (or scheme) such a link names.
        if (!isGraphUrl(endpoint)) {
            throw ProviderException("Refusing to send the OneDrive token to a URL that is not on the Graph origin")
        }
        var totalThrottleWaitMs = 0L
        return throttleBudget.retryingAuthenticated(tokenProvider) { token, refreshed, throttleAttempts ->
            val response =
                httpClient.request(
                    HttpRequestBuilder().apply {
                        url(endpoint)
                        this.method = method
                        bearerAuth(token)
                        configure()
                    },
                )
            serverClock.saw(response.headers[HttpHeaders.Date])
            when {
                response.status == HttpStatusCode.Unauthorized && !refreshed -> {
                    log.info("Got 401 on {} — forcing token refresh and retrying once", endpoint.substringBefore('?').takeLast(60))
                    RetryOutcome.RetryAuth
                }
                shouldBackoff(response, throttleAttempts, totalThrottleWaitMs) -> {
                    val waitMs = pickBackoffMs(response, throttleAttempts, totalThrottleWaitMs)
                    log.warn(
                        "Got {} on {} — throttled, waiting {}ms (attempt {}/{})",
                        response.status.value,
                        endpoint.substringBefore('?').takeLast(60),
                        waitMs,
                        throttleAttempts + 1,
                        MAX_THROTTLE_ATTEMPTS,
                    )
                    totalThrottleWaitMs += waitMs
                    RetryOutcome.Retry(waitMs, throttle = true)
                }
                else -> {
                    if (response.status.isSuccess()) throttleBudget.recordSuccess()
                    RetryOutcome.Done(response)
                }
            }
        }
    }

    // [what] names the operation in the message of a write ("Upload failed: ..."); without it the message is "API error: ...".
    // Either way the Graph request id rides on the exception and the error body is cut.
    private suspend fun requireSuccess(
        response: HttpResponse,
        what: String? = null,
    ): HttpResponse {
        if (response.status == HttpStatusCode.Unauthorized) {
            // UD-203: capture request-id so the failing call is correlatable in Graph's logs.
            throw AuthenticationException(
                "Authentication failed (401): ${truncateErrorBody(response.bodyAsText())}",
                requestId = extractRequestId(response),
            )
        }
        if (!response.status.isSuccess()) {
            // UD-203: capture request-id for support-ticket correlation. #16: a 507 is the typed space refusal.
            throw if (response.status.value == INSUFFICIENT_STORAGE) {
                remoteSpaceRefused(what ?: "Request", truncateErrorBody(response.bodyAsText()), extractRequestId(response))
            } else {
                GraphApiException(
                    "${what?.let { "$it failed" } ?: "API error"}: ${response.status} - ${truncateErrorBody(response.bodyAsText())}",
                    response.status.value,
                    requestId = extractRequestId(response),
                )
            }
        }
        return response
    }

    /**
     * Recognise the exception [assertNotHtml] raises when a CDN edge
     * serves an HTML throttle/captive-portal page (HTTP 200, text/html) in
     * place of the file bytes. Matched on the dedicated exception type so the
     * download path can re-resolve the download URL rather than re-GETting the
     * same dead URL through the generic flake-retry; the message is not parsed
     * for the classification, since it can carry server HTML.
     */
    private fun isHtmlBodyFailure(e: Throwable): Boolean = e is HtmlInsteadOfContentException

    private fun shouldBackoff(
        response: HttpResponse,
        attempts: Int,
        totalWaitMs: Long,
    ): Boolean {
        if (attempts >= MAX_THROTTLE_ATTEMPTS) return false
        if (totalWaitMs >= MAX_TOTAL_THROTTLE_WAIT_MS) return false
        val code = response.status.value
        return code == 429 || code == 503
    }

    private fun pickBackoffMs(
        response: HttpResponse,
        attempts: Int,
        totalWaitMs: Long,
    ): Long {
        // Prefer the server's Retry-After if present (delta-seconds or an HTTP date), else 2s, 4s, 8s, 16s.
        val retryAfterMs =
            boundedThrottleWaitMs(parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"]), DEFAULT_BACKOFF_START_MS * (1L shl attempts))
        // Never block a request longer than the remaining throttle budget of its sequence.
        val remainingBudget = MAX_TOTAL_THROTTLE_WAIT_MS - totalWaitMs
        return minOf(retryAfterMs, remainingBudget)
    }

    // #220: every throttle wait (reads, downloads, chunk PUTs, session probes) is the server's hint, else [fallbackMs],
    // kept between one floor and one cap: a Retry-After of 0 is not resent at once, one of an hour waits five minutes.
    private fun boundedThrottleWaitMs(
        hintMs: Long?,
        fallbackMs: Long,
    ): Long = throttleWaitMs(hintMs, fallbackMs, MIN_SINGLE_BACKOFF_MS, MAX_SINGLE_BACKOFF_MS)

       private sealed class DownloadOutcome {
        data object Done : DownloadOutcome()

        data object RetryAuth : DownloadOutcome()

        // #845: the answer to a Range request was not usable (a 206 for another range); ask again without Range.
        data object RangeRefused : DownloadOutcome()

        // archive#329: the pre-authenticated downloadUrl's tempauth token expired (401/403 on
        // an authNeeded == false request). Carries the status for the failure surface.
        data class ExpiredUrl(
            val statusCode: Int,
            val body: String,
        ) : DownloadOutcome()

        data class Throttle(
            val waitMs: Long,
            val statusCode: Int,
        ) : DownloadOutcome()
    }

    companion object {
        private const val MAX_THROTTLE_ATTEMPTS = 5
        private const val MAX_SINGLE_BACKOFF_MS = 300_000L // 5 min per individual retry
        private const val MIN_SINGLE_BACKOFF_MS = 1_000L // a Retry-After of 0 still waits a second (#220)
        private const val MAX_TOTAL_THROTTLE_WAIT_MS = 900_000L // 15 min budget per request
        private const val DEFAULT_BACKOFF_START_MS = 2_000L
        private const val MAX_FLAKE_ATTEMPTS = 3

        // A 10,000-page listing is ten million children (999 a page): far above any folder this holds a link into (#82 F).
        private const val MAX_PAGES = 10_000

        // #417: read-ahead in batches of 20, at most three batches' worth (60 URLs) ahead of the downloads.
        private const val PREFETCH_BATCH = 20
        private const val PREFETCH_AHEAD_MAX = 60

        // Two downloads in one folder this close are a pin, not an open; the demand bookkeeping keeps this many folders.
        private const val DEMAND_WINDOW_MS = 2_000L
        private const val DEMAND_FOLDERS_MAX = 256

        // How long a download waits for the batch that claimed its id before it reads the item itself: about the p90 of a
        // single GET /items/{id} (260 ms median, 400 to 700 ms p90 measured), far under a batch of 20 (1.7 to 2.4 s).

        // The waits before the retries of one chunk (archive#1175: a dropped connection is retried as a chunk, not as an attempt).
        private val CHUNK_RETRY_DELAYS_MS = listOf(2_000L, 4_000L, 8_000L)

        // The floor rate of the outer net behind the chunk watchdog: far below any usable link, as for the Internxt shards.
        private const val CHUNK_OUTER_MIN_THROUGHPUT_BYTES_PER_SECOND = 10L * 1024

        // Microsoft doesn't publish a hard TTL for the delta soft-delete marker, but
        // operational experience on personal tenants is ~30 days; business tenants can
        // be shorter. Treat this as "warn floor", not a guarantee.
        internal const val DELTA_SAFE_WINDOW_DAYS = 30L
    }

    suspend fun createSharingLink(
        path: String,
        type: String = "view",
        scope: String = "anonymous",
        expiryHours: Int = 24,
        password: String? = null,
    ): String? {
        val item = getItemByPath(path)
        val url = "$driveBase/items/${item.id}/createLink"
        val body = sharingLinkBody(type, scope, expiryHours, password, java.time.Instant.now())

        val response = authenticatedRequest(url, HttpMethod("POST"), body)
        if (!response.status.isSuccess()) {
            log.warn("Failed to create sharing link: {}", response.bodyAsText())
            return null
        }

        return try {
            val linkResponse = json.decodeFromString<SharingLinkResponse>(response.bodyAsText())
            linkResponse.link?.webUrl
        } catch (e: Exception) {
            log.warn("Failed to parse sharing link response: {}", e.message)
            null
        }
    }

    suspend fun listPermissions(path: String): List<ShareInfo> {
        val item = getItemByPath(path)
        val url = "$driveBase/items/${item.id}/permissions"
        val response = authenticatedRequest(url)
        val body = response.bodyAsText()
        val collection = json.decodeFromString<PermissionCollectionResponse>(body)
        return collection.value
            .filter { it.link != null }
            .mapNotNull { perm ->
                val link = perm.link ?: return@mapNotNull null
                val id = perm.id ?: return@mapNotNull null
                ShareInfo(
                    id = id,
                    url = link.webUrl ?: "",
                    type = link.type ?: "unknown",
                    scope = link.scope ?: "unknown",
                    hasPassword = perm.hasPassword,
                    expiration = perm.expirationDateTime,
                )
            }
    }

    suspend fun deletePermission(
        path: String,
        permissionId: String,
    ): Boolean {
        val item = getItemByPath(path)
        val url = "$driveBase/items/${item.id}/permissions/$permissionId"
        val response = sendThrottled(url, HttpMethod.Delete)
        // Only a refused token is an error here; any other answer is "not removed".
        if (response.status == HttpStatusCode.Unauthorized) requireSuccess(response, "Delete permission")
        return response.status == HttpStatusCode.NoContent
    }

    suspend fun createSubscription(
        notificationUrl: String,
        expirationDateTime: String,
    ): Subscription? {
        val url = "$baseUrl/subscriptions"
        val body =
            """
            {
                "changeType": "updated",
                "notificationUrl": "$notificationUrl",
                "resource": "${config.drivePath}/root",
                "expirationDateTime": "$expirationDateTime"
            }
            """.trimIndent()

        return try {
            val response = authenticatedRequest(url, HttpMethod("POST"), body)
            if (!response.status.isSuccess()) {
                log.warn("Failed to create subscription: {}", response.bodyAsText())
                return null
            }
            val respBody = response.bodyAsText()
            json.decodeFromString<SubscriptionResponse>(respBody).toSubscription()
        } catch (e: Exception) {
            log.warn("Failed to create subscription: {}", e.message)
            null
        }
    }

    suspend fun renewSubscription(
        subscriptionId: String,
        expirationDateTime: String,
    ): Boolean {
        val url = "$baseUrl/subscriptions/$subscriptionId"
        val body = """{"expirationDateTime":"$expirationDateTime"}"""

        return try {
            val response = authenticatedRequest(url, HttpMethod("PATCH"), body)
            response.status.isSuccess()
        } catch (e: Exception) {
            log.warn("Failed to renew subscription: {}", e.message)
            false
        }
    }

    /**
     * The socket.io endpoint of the drive's change notifications (`GET /me/drive/root/subscriptions/socketIo`). The
     * reply's `notificationUrl` carries a token in its query: it is a credential, so neither it nor the reply body is
     * ever logged here (a failure throws with the status and Graph's error body, which does not carry it).
     */
    internal suspend fun getSocketIoEndpoint(): SocketIoEndpoint {
        val response = authenticatedRequest("$driveBase/root/subscriptions/socketIo")
        val parsed = json.decodeFromString<SubscriptionResponse>(response.bodyAsText())
        val url = parsed.notificationUrl?.takeIf { it.isNotBlank() }
            ?: throw GraphApiException("socketIo subscription answered without a notificationUrl", response.status.value)
        val expiresAtMs = parsed.expirationDateTime?.let { runCatching { java.time.Instant.parse(it).toEpochMilli() }.getOrNull() }
        return SocketIoEndpoint(url, expiresAtMs)
    }

    suspend fun deleteSubscription(subscriptionId: String): Boolean {
        val url = "$baseUrl/subscriptions/$subscriptionId"

        return try {
            val response = sendThrottled(url, HttpMethod.Delete)
            response.status.isSuccess()
        } catch (e: Exception) {
            log.warn("Failed to delete subscription: {}", e.message)
            false
        }
    }

    override fun close() {
        prefetchScope.cancel()
        httpClient.close()
    }
}

data class DeltaResult(
    val items: List<DriveItem>,
    val nextLink: String?,
    val deltaLink: String?,
    // The items of the page that did not decode and were left out: by id, and those without a readable id.
    val skippedIds: Set<String> = emptySet(),
    val skippedWithoutId: Int = 0,
)

// A delta page as it came: the items stay raw so one that does not decode can be skipped on its own.
@kotlinx.serialization.Serializable
private class DeltaPageEnvelope(
    @kotlinx.serialization.SerialName("value") val value: List<JsonElement> = emptyList(),
    @kotlinx.serialization.SerialName("@odata.nextLink") val nextLink: String? = null,
    @kotlinx.serialization.SerialName("@odata.deltaLink") val deltaLink: String? = null,
)

private class DecodedDeltaItems(
    val items: List<DriveItem>,
    val skippedIds: Set<String>,
    val skippedWithoutId: Int,
)

open class GraphApiException(
    message: String,
    val statusCode: Int = 0,
    requestId: String? = null,
) : ProviderException(message, requestId = requestId, httpStatus = statusCode.takeIf { it > 0 })

/**
 * The `createLink` body. [expiryHours] of 0 or less leaves `expirationDateTime` out: a link without expiry, which is
 * what an account that may not set one (OneDrive personal without a premium plan) can still create.
 */
internal fun sharingLinkBody(
    type: String,
    scope: String,
    expiryHours: Int,
    password: String?,
    now: java.time.Instant,
): String =
    buildJsonObject {
        put("type", type)
        put("scope", scope)
        if (expiryHours > 0) put("expirationDateTime", now.plusSeconds(expiryHours.toLong() * 3600).toString())
        if (password != null) put("password", password)
    }.toString()
