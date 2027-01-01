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
import org.krost.unidrive.nameAndStatus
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
    // Tests hand in the slow-stream re-dial on their own clock and history.
    slowStreams: org.krost.unidrive.http.SlowStreams? = null,
    // [rejectedToken] is the token the refused request carried on a forced refresh: a stored token that already differs is
    // taken as fresh instead of rotating again.
    private val tokenProvider: suspend (forceRefresh: Boolean, rejectedToken: String?) -> String,
) : AutoCloseable {
    internal val driveBase: String get() = "$baseUrl${config.drivePath}"

    private val log = LoggerFactory.getLogger(GraphApiService::class.java)

    // The seam the daemon attaches its request-attempt recorder to; no sink, no metrics.
    private val requestMetrics = RequestMetricsTap()

    // The attempts open now, for daemon.status's `requests` object; the client counts into it.
    private val requestInFlight = org.krost.unidrive.http.RequestInFlight()

    // The token path's leaf is the profile name, so the request log lines carry the account.
    private val httpClient =
        httpClient ?: graphHttpClient(requestMetrics, config.userAgent, engine, profile = config.tokenPath.fileName.toString(), inFlight = requestInFlight)

    fun attachRequestMetrics(sink: RequestMetricsSink?) {
        requestMetrics.sink = sink
    }

    /**
     * For daemon.status's `requests` object: calls in flight per endpoint class and the throttle budget's free and reserved
     * slots. The budget paces its calls without a permit ([HttpRetryBudget.withPermit]), so the free slots move only when a
     * throttle storm has halved the bound.
     */
    fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot =
        org.krost.unidrive.http.RequestStatusSnapshot(
            requestInFlight.snapshot(),
            mapOf("graph" to throttleBudget.freeSlots()),
            requestInFlight.totals(),
            mapOf("graph" to throttleBudget.reservedSlots),
        )

    internal val json = org.krost.unidrive.UnidriveJson

    // The profile's recent download rates and the floor a stream is re-dialled under.
    internal val slowStreams = slowStreams ?: org.krost.unidrive.http.SlowStreams(config.slowStreamRedial)

    // Tests watch the gauge of each download body (its destination and gauge) to pace a fake line by what the reader took.
    internal var onSlowStreamGauge: ((java.nio.file.Path, org.krost.unidrive.http.StreamGauge) -> Unit)? = null
    private val sessionStore = UploadSessionStore(config.tokenPath)
    internal val uploadReservations = UploadReservationStore(config.tokenPath)
    internal val serverClock = GraphServerClock()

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

    internal fun encodePath(path: String): String =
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

    // A drive answer without quota, or with all zeros, says nothing: zeros would report an empty drive as exact, so the call
    // fails and the caller keeps what it last knew.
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

    // A shared-with-me item is addressed in the drive that holds it (see [SharedItemId]).
    internal fun itemUrl(id: String): String {
        val shared = SharedItemId.parse(id) ?: return "$driveBase/items/$id"
        return "$baseUrl/drives/${shared.driveId.encodeURLPathPart()}/items/${shared.itemId.encodeURLPathPart()}"
    }

    // --- download URLs: a delta page carries none (measured), so those of the files it named are read ahead 20 per
    // `POST /$batch`, off the downloads' critical path. ---

    private val prefetchScope = kotlinx.coroutines.CoroutineScope(kotlinx.coroutines.SupervisorJob() + Dispatchers.IO)
    private val prefetchInFlight = java.util.concurrent.atomic.AtomicInteger()
    private val urlHits = java.util.concurrent.atomic.AtomicLong()
    private val urlMisses = java.util.concurrent.atomic.AtomicLong()
    private val urlBatches = java.util.concurrent.atomic.AtomicLong()
    private val urlClaimedDirect = java.util.concurrent.atomic.AtomicLong()

    // Claimed ids by the batch in flight for them: a claim left the pending set, so a plain miss could not see the fetch coming.
    private val inFlightBatch =
        java.util.concurrent.ConcurrentHashMap<String, kotlinx.coroutines.CompletableDeferred<DownloadUrlCache.HeldEntry?>>()

    /** The item to read by, and the cache entry it was held as (a download puts that back). */
    private data class DownloadItem(val item: DriveItem, val held: DownloadUrlCache.HeldEntry?)

    private suspend fun itemForDownload(id: String): DownloadItem {
        if (SharedItemId.isShared(id)) return DownloadItem(fetchItem(id), null)
        val held = downloadUrls.fresh(id)
        val parent = held?.item?.parentReference?.id ?: downloadUrls.pendingParent(id)
        if (held != null) urlHits.incrementAndGet() else urlMisses.incrementAndGet()
        // A lone open reserves nothing: the second download of a folder within DEMAND_WINDOW_MS is the evidence of a pin.
        if (parent != null && folderDemand(parent)) startPrefetch(parent, id)
        if (held == null) downloadUrls.markRead(id)
        if (held != null) return DownloadItem(held.item, held)
        // A batch already reading this id is not waited for (it answered 3-5x slower than a direct read). Its claim is retired
        // BEFORE the direct read, so its late answer is stale.
        val superseded = if (inFlightBatch.containsKey(id)) downloadUrls.supersede(id).also { urlClaimedDirect.incrementAndGet() } else null
        // The stamp is captured before the read: an observation that lands meanwhile makes this one stale.
        val expected = superseded ?: downloadUrls.revision(id)
        val fresh = fetchItem(id)
        val published = downloadUrls.put(listOf(fresh), mapOf(id to expected))
        return DownloadItem(fresh, published[id])
    }

    // Tests wait for the read-ahead to settle between downloads.
    internal fun prefetchIdle(): Boolean = prefetchInFlight.get() == 0

    private val recentFolderReads =
        object : LinkedHashMap<String, Long>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Long>?): Boolean = size > DEMAND_FOLDERS_MAX
        }

    private fun folderDemand(parent: String): Boolean {
        val now = System.nanoTime()
        val previous = synchronized(recentFolderReads) { recentFolderReads.put(parent, now) }
        return previous != null && (now - previous) / 1_000_000 < DEMAND_WINDOW_MS
    }

    // A limit beside the URL budget: partial batches of many small folders must not crowd out foreground reads on the
    // shared client.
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
            // put settles every claim's reservation; a batch that never answered releases them here.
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
                // The ids stay out of the pending set: their downloads read Graph one by one.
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

    // Graph can answer a batch 200 while single requests inside are throttled, which the transport cannot see: they brake the
    // shared budget here. Items without a 200 are left out; their downloads read them alone.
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

    // The subresponse's own header, else the seconds its body names; null when it names none.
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

    suspend fun getItemByParentAndName(parentId: String, name: String): DriveItem {
        val response = authenticatedRequest("${itemUrl(parentId)}:/${encodePath(name)}")
        return json.decodeFromString<DriveItem>(response.bodyAsText())
    }

    // Never feeds the download-URL cache: an item read for a write may be newer or older than a listing.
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
        return listChildrenFromUrl(firstUrl)
    }

    suspend fun listChildrenById(folderId: String): List<DriveItem> =
        listChildrenFromUrl("${itemUrl(folderId)}/children?\$top=999")

    private suspend fun listChildrenFromUrl(firstUrl: String): List<DriveItem> {

        val accumulated = mutableListOf<DriveItem>()
        val pages = PageGuard("Graph repeated a listing link it was already asked for; the listing stopped incomplete", "Graph was still listing after $MAX_PAGES pages; the listing stopped incomplete", MAX_PAGES)
        var nextUrl: String? = firstUrl
        var pageIndex = 0
        while (nextUrl != null) {
            // A repeated link would page for ever: the listing fails as incomplete (the engine retries). The cap counts every
            // fetch, page one included.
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
        // A preview must not reset the delta-cursor age clock.
        readOnly: Boolean = false,
    ): DeltaResult {
        val url = link ?: if (fromLatest) "$driveBase/root/delta?token=latest" else deltaFullEnumerationUrl(driveBase)
        // Never log the link: its query string is the cursor, which the URL redaction does not know.
        log.debug("Delta pass: {}", if (link != null) "(resume from the stored cursor)" else if (fromLatest) "(token=latest bootstrap)" else "(initial)")
        if (link != null) checkDeltaCursorAge()

        var attempt = 0
        val maxAttempts = 3
        while (true) {
            try {
                val response = authenticatedRequest(url)
                val body = response.bodyAsText()
                // The envelope must decode (else the page is retried); items are read one by one.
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
                    LogPath.warn(log, "Graph delta parse failed after {} attempts at {}: {}: {}", attempt, url.substringBefore('?').takeLast(60), e.nameAndStatus(), LogPath.atDebug(e.message))
                    throw e
                }
                val backoff = 2000L * (1L shl (attempt - 1)) // 2s, 4s
                LogPath.warn(log, "Graph delta parse failed (attempt {}/{}), retrying in {}ms: {}: {}", attempt, maxAttempts, backoff, e.nameAndStatus(), LogPath.atDebug(e.message))
                delay(backoff)
            } catch (e: java.io.IOException) {
                attempt++
                if (attempt >= maxAttempts) throw e
                val backoff = 2000L * (1L shl (attempt - 1))
                LogPath.warn(log, "Graph delta I/O failed (attempt {}/{}), retrying in {}ms: {}: {}", attempt, maxAttempts, backoff, e.nameAndStatus(), LogPath.atDebug(e.message))
                delay(backoff)
            }
        }
    }

    // An item that does not decode is skipped instead of failing the page (Graph has sent such shapes), never silently: its
    // tracked row is held, or the item counted. No error message in the log: it quotes the JSON, names included.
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

    // A flagged item is never fetched: the row is quarantined, not retried, as refused content rather than a gone file. Graph
    // marks it with the `malware` facet; a content request may also answer 403 `malwareDetected` (that shape is unverified).
    private fun refuseIfMalware(
        item: DriveItem,
        itemId: String,
    ) {
        if (item.malware != null) throw malwareRefusal(itemId)
    }

    // A package's content endpoint does not serve the notebook. Listings leave it out; an already tracked row is refused here.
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

    // The second 401/403 on a pre-authenticated URL: returns while a re-resolve is still to be tried, throws otherwise.
    private fun refuseExpiredUrl(
        outcome: DownloadOutcome.ExpiredUrl,
        itemId: String,
        alreadyReresolved: Boolean,
    ) {
        if (outcome.statusCode == HttpStatusCode.Forbidden.value && isMalwareDetected(outcome.body)) throw malwareRefusal(itemId)
        if (!alreadyReresolved) return
        // Only a 401 is an authentication failure; a 403 on a fresh URL is an access refusal and must not latch stale auth.
        throw if (outcome.statusCode == HttpStatusCode.Forbidden.value) {
            GraphApiException("Download failed: ${HttpStatusCode.Forbidden} - ${outcome.body}", outcome.statusCode)
        } else {
            AuthenticationException("Authentication failed (${outcome.statusCode}) on a re-resolved download URL for item $itemId")
        }
    }

    // A fresh item for a stale or HTML-serving URL, published to the URL cache unless the id was observed anew meanwhile.
    private suspend fun reresolvedItem(itemId: String): DriveItem {
        val expected = downloadUrls.revision(itemId)
        val fresh = fetchItem(itemId).also { refuseIfMalware(it, itemId) }
        downloadUrls.put(listOf(fresh), mapOf(itemId to expected))
        return fresh
    }

    /** The bytes written, and the item metadata they were read by. */
    data class DownloadedFile(val bytes: Long, val item: DriveItem)

    /** [downloadFile] that also answers the item whose URL served the bytes, so the caller names the version that came down. */
    suspend fun downloadFileReading(
        itemId: String,
        destPath: Path,
    ): DownloadedFile {
        // A held URL spares the metadata GET; the refusals and hashes work on the held item as on a live read.
        val source = itemForDownload(itemId)
        var item = source.item.also { refuseIfMalware(it, itemId) }.also { refuseIfPackage(it, itemId) }
        // Held out of the cache while this download runs and put back on success: a failed download leaves nothing for the
        // retry to trust.
        downloadUrls.forget(itemId)
        var downloadedBytes = 0L
        var url = item.downloadUrl ?: "${itemUrl(itemId)}/content"
        var authNeeded = item.downloadUrl == null
        var flakeAttempts = 0
        var throttleAttempts = 0
        var totalThrottleWaitMs = 0L
        var authRefreshed = false
        // An edge serving an HTML throttle page (HTTP 200) cannot be got past on the same URL.
        var htmlReresolved = false
        // The downloadUrl's tempauth token expires (~1 h): a 401/403 on it says nothing about account auth, so the item is
        // re-resolved once first.
        var authUrlReresolved = false
        // A refused Range is not repeated: the next attempt asks for the whole object.
        var rangeRefusals = 0
        val slowRedial = OneDriveSlowRedial(slowStreams, destPath, itemId, onSlowStreamGauge) // bounded re-dials of a slow stream
        // The token a 401 refused, for the forced refresh of that replay alone: a throttled replay must not rotate again.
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
                        // Ktor's request timeout runs to the end of `execute`, so it is sized from the file like an upload's.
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
                        // Put back only if nothing observed the id anew while this download ran.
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
                        // Re-resolve once before surfacing a refusal.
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
                // HTTP-status failures aren't short-read flakes.
                if (e.statusCode == HttpStatusCode.Forbidden.value && isMalwareDetected(e.message)) {
                    throw malwareRefusal(itemId, e)
                }
                throw e
            } catch (e: kotlinx.coroutines.CancellationException) {
                 throw e
            } catch (e: Exception) {
                // An HTML page can persist on one CDN URL: resolve a fresh one once, then the bounded flake retry.
                if (isHtmlBodyFailure(e) && !htmlReresolved) {
                    htmlReresolved = true
                    LogPath.warn(
                        log,
                        "Download itemId={} returned an HTML page instead of bytes — re-resolving the download URL and retrying once: {}: {}",
                        itemId, e.nameAndStatus(), LogPath.atDebug(e.message),
                    )
                    item = reresolvedItem(itemId)
                    url = item.downloadUrl ?: "${itemUrl(itemId)}/content"
                    authNeeded = item.downloadUrl == null
                    continue
                }
                flakeAttempts++
                if (flakeAttempts >= MAX_FLAKE_ATTEMPTS) {
                    LogPath.warn(log, "Graph download failed after {} attempts for itemId={}: {}: {}", flakeAttempts, itemId, e.nameAndStatus(), LogPath.atDebug(e.message))
                    throw e
                }
                val backoff = 2000L * (1L shl (flakeAttempts - 1)) // 2s, 4s
                LogPath.warn(
                    log,
                    "Graph download failed (attempt {}/{}), retrying in {}ms: {}: {}",
                    flakeAttempts, MAX_FLAKE_ATTEMPTS, backoff, e.nameAndStatus(), LogPath.atDebug(e.message),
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
        // The parent folder id to address by id instead of path when creating a new file.
        parentId: String? = null,
    ): DriveItem {
        log.debug("Upload (simple): {} ({} bytes, conflictBehavior={})", remotePath, size, conflictBehavior)
        val encoded = encodePath(remotePath.removePrefix("/"))
        val uploadTimeoutMs = UploadTimeoutPolicy.computeRequestTimeoutMs(size)

        // "replace" for an update, "fail" for a create so an existing remote is never overwritten; the same on both upload
        // paths, so the policy does not shift with the file size.
        val contentUrl =
            when {
                itemId != null -> "${itemUrl(itemId)}/content"
                parentId != null -> "${itemUrl(parentId)}:/${encodePath(remotePath.substringAfterLast('/'))}:/content?@microsoft.graph.conflictBehavior=$conflictBehavior"
                else -> "$driveBase/root:/$encoded:/content?@microsoft.graph.conflictBehavior=$conflictBehavior"
            }
        val response =
            sendThrottled(contentUrl, HttpMethod.Put) {
                timeout {
                    requestTimeoutMillis = uploadTimeoutMs
                    socketTimeoutMillis = uploadTimeoutMs
                }
                contentType(ContentType.Application.OctetStream)
                // If-Match: a concurrent edit since the plan is a 412 instead of a silent overwrite. Null: a new file.
                if (ifMatchETag != null) header(HttpHeaders.IfMatch, ifMatchETag)
                setRequestBody()
            }

        requireSuccess(response, "Upload")

        val body = response.bodyAsText()
        val item = json.decodeFromString<DriveItem>(body)
        // Any held download URL for this id serves the old bytes from now on.
        downloadUrls.invalidate(itemId ?: item.id)
        // A content PUT cannot carry fileSystemInfo: the times take a follow-up PATCH.
        return if (fileSystemInfo != null) patchFileSystemInfo(itemId ?: item.id, fileSystemInfo) else item
    }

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
                // A 412 instead of destroying a version the engine never saw.
                if (ifMatchETag != null) header(HttpHeaders.IfMatch, ifMatchETag)
            }

        // 404 is "already gone", a delete's own success.
        if (response.status != HttpStatusCode.NotFound) requireSuccess(response, "Delete")
    }

    /**
     * Permanent delete, bypassing the recycle bin (`rm --permanent` only). 404 is already gone; a SharePoint library can
     * answer 501 for what its settings do not allow.
     */
    suspend fun permanentDeleteItem(itemId: String) {
        val response = sendThrottled("${itemUrl(itemId)}/permanentDelete", HttpMethod.Post)

        if (response.status != HttpStatusCode.NotFound) requireSuccess(response, "Permanent delete")
    }

    suspend fun createFolder(
        name: String,
        parentPath: String?,
        parentId: String? = null,
    ): DriveItem {
        log.debug("mkdir: {}/{}", parentPath ?: "/", name)
        val url =
            when {
                parentId != null -> "${itemUrl(parentId)}/children"
                parentPath == null || parentPath == "/" -> "$driveBase/root/children"
                else -> {
                    val clean = parentPath.removePrefix("/")
                    "$driveBase/root:/${encodePath(clean)}:/children"
                }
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

    // An item of another user's drive cannot be PATCHed into a folder of the caller's own drive.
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
        newParentId: String? = null,
    ): DriveItem {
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
                    val resolvedParentId =
                        newParentId ?: if (newParentPath.isEmpty()) {
                            getItemByPath("").id
                        } else {
                            getItemByPath(newParentPath).id
                        }
                    putJsonObject("parentReference") {
                        put("id", resolvedParentId)
                    }
                }
            }

        val response =
            sendThrottled(itemUrl(itemId), HttpMethod.Patch) {
                contentType(ContentType.Application.Json)
                // If-Match: a concurrent edit is a 412 instead of a silent overwrite.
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
        parentId: String? = null,
    ): DriveItem {
        val fileSize = source.length
        log.debug("Upload (chunked): {} ({} bytes, conflictBehavior={})", remotePath, fileSize, conflictBehavior)

        // A session alive at resolveUploadSession can be gone by the first chunk, so it is retried once with a fresh one. Only
        // the session's own 404/410: a 404 from the create or a path lookup (parent gone) surfaces at once.
        var lastSessionGone: GraphApiException? = null
        repeat(2) { attempt ->
            try {
                return uploadLargeFileOnce(source, UploadTarget(remotePath, itemId, parentId), fileSize, onProgress, fileSystemInfo, conflictBehavior, ifMatchETag)
            } catch (e: UploadSessionGoneException) {
                if (attempt == 0) {
                    LogPath.info(
                        log,
                        "OneDrive upload session for {} was gone (status {}); creating a fresh session and retrying once",
                        LogPath.hashed(remotePath), e.statusCode,
                    )
                    sessionStore.delete(remotePath)
                    lastSessionGone = e
                } else {
                    throw e
                }
            }
        }
        // Session gone both times.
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
                // Streamed from the file on each try, never held on the heap.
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
            // Gone: nothing to cancel.
            sessionStore.delete(remotePath)
            throw e
        } catch (e: GraphApiException) {
            // 408/429/5xx keep the session so a later attempt resumes; a terminal answer leaves a live session, cancelled here.
            if (e.statusCode in 400..499 && e.statusCode != 408 && e.statusCode != 429) {
                discardSession(remotePath, uploadUrl)
                if (conflictBehavior == "fail" && itemId == null) dropOwnEmptyItem(remotePath)
            }
            throw e
        }

        // Every byte is with the session but no item came back. The item at the target is this upload's only when it holds
        // these bytes, not a sibling a `rename` avoided or the file a `fail` met.
        val uploadedItem = result ?: committedAfterLostAnswer(source, target, fileSize)
        if (uploadedItem == null) {
            // The session never committed, so resuming it would end the same way every time.
            discardSession(remotePath, uploadUrl)
            throw UploadSessionGoneException(
                "OneDrive upload session for $remotePath holds every byte but returned no item and none at the target " +
                    "holds these bytes; discarding the session",
                410,
            )
        }
        // Graph removes a completed session itself.
        sessionStore.delete(remotePath)
        uploadReservations.release(remotePath)
        downloadUrls.invalidate(itemId ?: uploadedItem.id)
        return uploadedItem
    }

    // Graph removes a session once its upload completes, so a lost answer to the last PUT looks like an expired session. When
    // the item holds these bytes (size and quickXorHash) the upload is done: not restarted from 0, and a replace does not meet
    // its own write as a 412. Null when that cannot be told.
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
        LogPath.info(
            log,
            "OneDrive upload of {}: the upload session returned no item, but the item holds these bytes (same size and quickXorHash); the upload is complete",
            LogPath.hashed(target.remotePath),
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
            sessionStore.getSession(remotePath)?.takeIf { source.resumeKey != null } // no resume key, no resume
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
        // Resuming on different local bytes would assemble OLD[0..offset) + NEW[offset..) on the remote: silent corruption.
        if (stored.localSize != fileSize || stored.localMtimeMillis != localMtimeMillis) {
            LogPath.info(
                log,
                "OneDrive upload session for {} was for a different local revision (stored {}B/{}, now {}B/{}); discarding and creating a fresh session",
                LogPath.hashed(remotePath), stored.localSize,
                stored.localMtimeMillis,
                fileSize,
                localMtimeMillis,
            )
            discardSession(remotePath, stored.uploadUrl)
            return null
        }
        // Resuming a session that could overwrite more than this upload allows would skip its If-Match check. It is not
        // discarded either: a create that found the name taken goes on as a guarded replace or keep-both, and its replay must
        // find that second step's session.
        if (!mayResume(stored, conflictBehavior, ifMatchETag)) {
            LogPath.info(
                log,
                "OneDrive upload session for {} was created under a different If-Match guard or conflict behaviour " +
                    "(stored={}/{}, now={}/{}); keeping it for an upload that asks for that and creating a fresh session",
                LogPath.hashed(remotePath), stored.ifMatchETag,
                stored.conflictBehavior,
                ifMatchETag,
                conflictBehavior,
            )
            return null
        }
        if (stored.conflictBehavior != null && (stored.conflictBehavior != conflictBehavior || stored.ifMatchETag != ifMatchETag)) {
            LogPath.info(
                log,
                "OneDrive upload of {} resumes its session of conflictBehavior={} (If-Match {}) although this attempt asks for {} (If-Match {}): " +
                    "one session per file revision, its progress is kept",
                LogPath.hashed(remotePath), stored.conflictBehavior,
                stored.ifMatchETag,
                conflictBehavior,
                ifMatchETag,
            )
        }
        return stored
    }

    // The stored expiry is only a hint: Graph extends a session on activity. Only "gone or unusable" discards it; a transient
    // probe failure is retried and then thrown with the session kept, so a dropping uplink does not lose the progress.
    private suspend fun resumeStoredSession(
        remotePath: String,
        stored: UploadSessionStore.StoredSession,
    ): Pair<String, Long>? {
        val parsedSession =
            when (val probe = probeStoredSession(remotePath, stored.uploadUrl)) {
                is SessionProbe.Alive -> probe.session
                is SessionProbe.Unusable -> {
                    LogPath.info(log, "Upload session for {} is gone or unusable ({}); creating new session", LogPath.hashed(remotePath), probe.reason)
                    if (probe.gone) sessionStore.delete(remotePath) else discardSession(remotePath, stored.uploadUrl)
                    return null
                }
            }
        // Refresh the hint from the server: an active session stretches, up to 14 d.
        parsedSession.expirationDateTime
            ?.let { runCatching { java.time.Instant.parse(it) }.getOrNull() }
            ?.let { sessionStore.put(remotePath, stored.copy(expiresAt = it.toString())) }
        // A live session that names no range expects no more bytes: from 0 the whole file would be sent into 416s.
        val committedOffset = parsedSession.nextExpectedRanges.nextExpectedStart() ?: stored.localSize
        LogPath.info(
            log,
            "Upload session resumed: {} at offset {} (server expiry {})",
            LogPath.hashed(remotePath), committedOffset,
            parsedSession.expirationDateTime,
        )
        return stored.uploadUrl to committedOffset
    }

    // Throws the last transient failure when the tries are spent.
    private suspend fun probeStoredSession(
        remotePath: String,
        uploadUrl: String,
    ): SessionProbe {
        for ((attempt, delayMs) in CHUNK_RETRY_DELAYS_MS.withIndex()) {
            when (val probe = probeStoredSessionOnce(uploadUrl, delayMs)) {
                is SessionProbe -> return probe
                is TransientProbe -> {
                    if (attempt == CHUNK_RETRY_DELAYS_MS.lastIndex) throw probe.failure
                    LogPath.info(
                        log,
                        "Upload session status probe for {} failed ({}: {}); keeping the session and asking again (retry {} of {})",
                        LogPath.hashed(remotePath), probe.failure.nameAndStatus(), LogPath.atDebug(probe.failure.message),
                        attempt + 1, CHUNK_RETRY_DELAYS_MS.lastIndex,
                    )
                    delay(probe.waitMs)
                }
            }
        }
        // Unreachable: the last try returns or throws.
        throw GraphApiException("Upload session status probe for $remotePath ended without an answer")
    }

    // TransientProbe: the probe broke off, or the server answered 408, 429 or 5xx.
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
                // Waits the same bounded value it records.
                val waitMs = boundedThrottleWaitMs(parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"]), delayMs)
                throttleBudget.recordThrottle(waitMs)
                TransientProbe(GraphApiException("Upload session status probe was rate limited: ${response.status}", status), waitMs)
            }
            status == 408 || status >= 500 -> {
                if (status == 503) throttleBudget.recordThrottle(delayMs)
                TransientProbe(GraphApiException("Upload session status probe failed: ${response.status}", status), delayMs)
            }
            // 404 (documented for a gone session), 410 and any other 4xx: unusable, the chunk loop's rule.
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
        val own = if (conflictBehavior == "fail" && itemId == null) createUploadItem(remotePath, fileSystemInfo, target.parentId) else null
        val sessionResponse =
            if (own != null) {
                requestSessionOfOwnItem(remotePath, own.id, fileSystemInfo)
            } else {
                requestUploadSession(target, conflictBehavior, ifMatchETag, fileSystemInfo)
            }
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

        // The store keeps one session per path, so the replaced one is cancelled.
        sessionStore.getSession(remotePath)?.uploadUrl?.takeIf { it != url }?.let { cancelUploadSession(remotePath, it) }
        sessionStore.put(remotePath, url, expiresAt, fileSize, localMtimeMillis, ifMatchETag, conflictBehavior)
        if (conflictBehavior == "fail" && itemId == null && own == null) recordReservedItem(remotePath, serverTimeOf(sessionResponse.headers[HttpHeaders.Date]))
        LogPath.info(log, "Upload session created: {} ({} bytes, conflictBehavior={})", LogPath.hashed(remotePath), fileSize, conflictBehavior)
        return url to 0L
    }

    /**
     * Retries one chunk on 408, 5xx, 429, 416 (the server already holds part of the range) or a broken PUT. Before a retry
     * (except after 429) the session is asked for the committed offset, so accepted bytes are not sent again. When the
     * retries are spent the last failure is thrown and the stored session stays.
     */
    private suspend fun uploadChunkWithRetry(
        uploadUrl: String,
        source: org.krost.unidrive.UploadSource,
        offset: Long,
        endByte: Long,
        fileSize: Long,
    ): ChunkUploadResult {
        var currentOffset = offset
        // Set once a try ended without the chunk's answer: the server may hold the chunk anyway.
        var answerLost = false

        for ((attempt, delayMs) in CHUNK_RETRY_DELAYS_MS.withIndex()) {
            val lastTry = attempt == CHUNK_RETRY_DELAYS_MS.lastIndex
            // Chunks take a slot too, so an open throttle circuit holds them back.

            throttleBudget.awaitSlot()
            val response =
                try {
                    putChunk(uploadUrl, source, currentOffset, endByte, fileSize)
                } catch (e: java.io.IOException) {
                    if (lastTry || !retryableChunkIo(e)) throw e
                    LogPath.info(
                        log,
                        "Chunk upload {}-{}/{} broke off ({}: {}); probing the session and sending the chunk again (retry {} of {})",
                        currentOffset, endByte, fileSize, e.nameAndStatus(), LogPath.atDebug(e.message), attempt + 1, CHUNK_RETRY_DELAYS_MS.lastIndex,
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

    // One chunk PUT under the write-progress watchdog: a server can take the body and never answer (one PUT hung for more
    // than 28 minutes with no error). The engine's own timeouts are the outer net.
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
            log.warn("Chunk upload {}-{} was cut by the upload watchdog ({})", from, endByte, e.reason)
            throw e
        }
    }

    // For a non-2xx answer to a chunk PUT. Throws when the answer is final or the retries are spent.
    private suspend fun chunkRetryAfterAnswer(
        response: HttpResponse,
        currentOffset: Long,
        delayMs: Long,
        lastTry: Boolean,
    ): ChunkRetry {
        val status = response.status.value
        val failure =
            when {
                // uploadLargeFileFrom retries this type with a fresh session.
                status == 404 || status == 410 ->
                    UploadSessionGoneException(
                        "OneDrive upload session is gone (status $status) at offset $currentOffset; " +
                            "the server cleaned it up between probe and PUT — a fresh session will be created on retry",
                        status,
                    )
                status == 429 -> {
                    // The same bounded value is waited and recorded.
                    val waitMs = boundedThrottleWaitMs(parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"]), delayMs)
                    throttleBudget.recordThrottle(waitMs)
                    if (!lastTry) return ChunkRetry(waitMs, probe = false)
                    GraphApiException("Rate limited (429) at offset $currentOffset after ${CHUNK_RETRY_DELAYS_MS.size} retries: ${response.status}", status)
                }
                // The drive is full; the stored session can resume once space is freed.
                status == INSUFFICIENT_STORAGE -> remoteSpaceRefused("Chunk upload at offset $currentOffset", truncateErrorBody(response.bodyAsText()), extractRequestId(response))
                // 5xx, 408, or 416 (a resend after a broken PUT whose probe told nothing).
                status == 408 || status == 416 || status >= 500 -> {
                    if (status == 503) throttleBudget.recordThrottle(delayMs) // 503 is a throttle signal, as on reads
                    if (!lastTry) return ChunkRetry(delayMs, probe = true)
                    GraphApiException("Chunk upload failed after ${CHUNK_RETRY_DELAYS_MS.size} retries at offset $currentOffset: ${response.status}", status)
                }
                else -> GraphApiException("Chunk upload failed at offset $currentOffset: ${response.status} - ${response.bodyAsText()}", status)
            }
        throw failure
    }

    // Null when the probe told nothing; a session the server reports gone throws.
    private suspend fun probeCommittedOffset(
        uploadUrl: String,
        currentOffset: Long,
    ): Long? {
        val statusResponse =
            try {
                httpClient.get(uploadUrl)
            } catch (e: java.io.IOException) {
                LogPath.info(log, "Upload session status probe at offset {} broke off ({}: {}); retrying the chunk from the offset it had", currentOffset, e.nameAndStatus(), LogPath.atDebug(e.message))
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
                LogPath.info(log, "Upload session status probe at offset {} broke off ({}: {}); retrying the chunk from the offset it had", currentOffset, e.nameAndStatus(), LogPath.atDebug(e.message))
                return null
            }
        return runCatching { json.decodeFromString<UploadSession>(body) }.getOrNull()?.nextExpectedRanges.nextExpectedStart()
    }

    // For an upload given up for good. The record stays until the server acknowledged the cancel, so a failed one is asked again.
    internal suspend fun discardStoredSession(remotePath: String) {
        val stored = sessionStore.getSession(remotePath) ?: return
        if (!cancelUploadSession(remotePath, stored.uploadUrl)) throw GraphApiException("the upload session of $remotePath was not cancelled")
        sessionStore.delete(remotePath)
    }

    private suspend fun discardSession(
        remotePath: String,
        uploadUrl: String,
    ) {
        sessionStore.delete(remotePath)
        cancelUploadSession(remotePath, uploadUrl)
    }

    // Cancelled so the server does not keep the session and its bytes until it expires. The upload URL is pre-authenticated
    // and Graph wants no Authorization header on it, so this bypasses sendThrottled. A failure never fails the upload.
    // True when the server answered for good (success, 404 or another terminal 4xx).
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
     * The one path for every non-streaming Graph request: a slot from the shared [throttleBudget] per attempt (so a throttle
     * storm brakes writes too), one forced token refresh on 401, bounded retries on 429/503 (the Graph row of the matrix in
     * [HttpRetryBudget]).
     *
     * [configure] builds the request afresh for every attempt. The final response is returned whatever its status. Only 401,
     * 429 and 503 are retried: the answers Graph gives instead of acting. A 409, 412 or other 5xx can mean the write took
     * effect, so it is never repeated here.
     */
    internal suspend fun sendThrottled(
        endpoint: String,
        method: HttpMethod,
        configure: suspend HttpRequestBuilder.() -> Unit = {},
    ): HttpResponse {
        // Paging and delta links come from response bodies: the bearer token goes only to the Graph origin.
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
                    log.info("Got 401 on {} — forcing token refresh and retrying once", graphEndpointClass(method, endpoint))
                    RetryOutcome.RetryAuth
                }
                shouldBackoff(response, throttleAttempts, totalThrottleWaitMs) -> {
                    val waitMs = pickBackoffMs(response, throttleAttempts, totalThrottleWaitMs)
                    log.warn(
                        "Got {} on {} — throttled, waiting {}ms (attempt {}/{})",
                        response.status.value,
                        graphEndpointClass(method, endpoint),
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

    // [what] names a write in the message ("Upload failed: ...").
    internal suspend fun requireSuccess(
        response: HttpResponse,
        what: String? = null,
    ): HttpResponse {
        if (response.status == HttpStatusCode.Unauthorized) {
            throw AuthenticationException(
                "Authentication failed (401): ${truncateErrorBody(response.bodyAsText())}",
                requestId = extractRequestId(response),
            )
        }
        if (!response.status.isSuccess()) {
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

    // Matched by type, never by message, which can carry server HTML.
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
        // The server's Retry-After, else exponential backoff,
        val retryAfterMs =
            boundedThrottleWaitMs(parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"]), DEFAULT_BACKOFF_START_MS * (1L shl attempts))
        // capped at what is left of the sequence's budget.
        val remainingBudget = MAX_TOTAL_THROTTLE_WAIT_MS - totalWaitMs
        return minOf(retryAfterMs, remainingBudget)
    }

    // Every throttle wait is the server's hint, else [fallbackMs], within one floor and one cap: a Retry-After of 0 is not
    // resent at once, one of an hour waits five minutes.
    private fun boundedThrottleWaitMs(
        hintMs: Long?,
        fallbackMs: Long,
    ): Long = throttleWaitMs(hintMs, fallbackMs, MIN_SINGLE_BACKOFF_MS, MAX_SINGLE_BACKOFF_MS)

       private sealed class DownloadOutcome {
        data object Done : DownloadOutcome()

        data object RetryAuth : DownloadOutcome()

        // A 206 for another range; ask again without Range.
        data object RangeRefused : DownloadOutcome()

        // The downloadUrl's tempauth token expired (401/403 without our bearer).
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
        private const val MIN_SINGLE_BACKOFF_MS = 1_000L // a Retry-After of 0 still waits a second
        private const val MAX_TOTAL_THROTTLE_WAIT_MS = 900_000L // 15 min budget per request
        private const val DEFAULT_BACKOFF_START_MS = 2_000L
        private const val MAX_FLAKE_ATTEMPTS = 3

        // Ten million children at 999 a page: far above any folder.
        private const val MAX_PAGES = 10_000

        // At most 60 URLs read ahead of the downloads.
        private const val PREFETCH_BATCH = 20
        private const val PREFETCH_AHEAD_MAX = 60

        // Two downloads in one folder this close are a pin, not an open.
        private const val DEMAND_WINDOW_MS = 2_000L
        private const val DEMAND_FOLDERS_MAX = 256

        // A dropped connection is retried as a chunk, not as a whole attempt.
        private val CHUNK_RETRY_DELAYS_MS = listOf(2_000L, 4_000L, 8_000L)

        // Far below any usable link.
        private const val CHUNK_OUTER_MIN_THROUGHPUT_BYTES_PER_SECOND = 10L * 1024

        // Microsoft publishes no TTL for delta delete markers; about 30 days is seen on personal tenants, business ones may be
        // shorter. A warning floor, not a guarantee.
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
            LogPath.warn(log, "Failed to create sharing link: {}: {}", response.status, LogPath.atDebug(response.bodyAsText()))
            return null
        }

        return try {
            val linkResponse = json.decodeFromString<SharingLinkResponse>(response.bodyAsText())
            linkResponse.link?.webUrl
        } catch (e: Exception) {
            LogPath.warn(log, "Failed to parse sharing link response: {}: {}", e.nameAndStatus(), LogPath.atDebug(e.message))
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
                LogPath.warn(log, "Failed to create subscription: {}: {}", response.status, LogPath.atDebug(response.bodyAsText()))
                return null
            }
            val respBody = response.bodyAsText()
            json.decodeFromString<SubscriptionResponse>(respBody).toSubscription()
        } catch (e: Exception) {
            LogPath.warn(log, "Failed to create subscription: {}: {}", e.nameAndStatus(), LogPath.atDebug(e.message))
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
            LogPath.warn(log, "Failed to renew subscription: {}: {}", e.nameAndStatus(), LogPath.atDebug(e.message))
            false
        }
    }

    /**
     * The socket.io endpoint of the drive's change notifications. Its `notificationUrl` carries a token, so neither it nor the
     * reply body is ever logged.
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
            LogPath.warn(log, "Failed to delete subscription: {}: {}", e.nameAndStatus(), LogPath.atDebug(e.message))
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
    // Items that did not decode: by id, and the count of those without a readable one.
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

/** The `createLink` body. [expiryHours] <= 0 gives no expiry, which OneDrive personal without a premium plan can still create. */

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
