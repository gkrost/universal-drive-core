package org.krost.unidrive.dropbox

import io.ktor.client.HttpClient
import io.ktor.client.HttpClientConfig
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.plugins.HttpRequestTimeoutException
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.plugins.HttpTimeoutConfig
import io.ktor.client.plugins.UserAgent
import io.ktor.client.plugins.timeout
import io.ktor.client.request.HttpRequestBuilder
import io.ktor.client.request.bearerAuth
import io.ktor.client.request.header
import io.ktor.client.request.prepareRequest
import io.ktor.client.request.request
import io.ktor.client.request.setBody
import io.ktor.client.request.url
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsChannel
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentLength
import io.ktor.http.content.OutgoingContent
import io.ktor.http.contentType
import io.ktor.http.isSuccess
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.HttpDefaults
import org.krost.unidrive.ProviderException
import org.krost.unidrive.http.EndpointClassifier
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.http.RequestId
import org.krost.unidrive.http.RequestMetricsSink
import org.krost.unidrive.http.RequestMetricsTap
import org.krost.unidrive.http.parseRetryAfterHeader
import org.krost.unidrive.http.RetryOutcome
import org.krost.unidrive.http.UploadProgress
import org.krost.unidrive.http.UploadTimeoutPolicy
import org.krost.unidrive.http.UploadWatchdogException
import org.krost.unidrive.http.UploadWatchdogLimits
import org.krost.unidrive.http.readBoundedErrorBody
import org.krost.unidrive.http.retryingAuthenticated
import org.krost.unidrive.http.unidriveHttpClient
import org.krost.unidrive.http.truncateErrorBody
import org.krost.unidrive.http.throttleWaitMs
import org.krost.unidrive.http.withUploadWatchdog
import org.krost.unidrive.http.writeStagedDownload
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import java.nio.file.Path

/** A refusal of the Dropbox API: [summary] is the `error_summary` (`path/not_found/..`), [error] the structured `error` object if any. */
class DropboxApiException(
    message: String,
    val status: Int,
    val summary: String,
    val error: JsonObject? = null,
    requestId: String? = null,
) : ProviderException(message, requestId = requestId, httpStatus = status) {
    /** True when the summary starts with [prefix] (`path/not_found`, `to/conflict`, `reset`). */
    fun isA(prefix: String): Boolean = summary.startsWith(prefix)
}

/**
 * The Dropbox HTTP API (v2): RPC calls on the API host, uploads and downloads on the content host (arguments in the
 * `Dropbox-API-Arg` header), the tokenless long-poll on the notify host.
 *
 * [send] retries once on 401 after a forced token refresh (naming the refused token, so the auth layer can reuse one
 * another caller already rotated in) and waits the server's own time on 429 and 503. Anything else reaches the caller
 * as it is, so a write that may have taken effect is never repeated here.
 */
class DropboxApi(
    private val config: DropboxConfig,
    private val accessToken: suspend (forceRefresh: Boolean, rejectedToken: String?) -> String,
    engine: HttpClientEngine? = null,
    private val budget: HttpRetryBudget = HttpRetryBudget(maxConcurrency = MAX_CONCURRENCY),
    private val uploadWatchdog: UploadWatchdogLimits = UploadWatchdogLimits.DEFAULT,
    private val requestInFlight: org.krost.unidrive.http.RequestInFlight = org.krost.unidrive.http.RequestInFlight(),
) : AutoCloseable {
    private val log = org.slf4j.LoggerFactory.getLogger(DropboxApi::class.java)
    private val json = org.krost.unidrive.UnidriveJson
    private val metrics = RequestMetricsTap()

    val httpClient: HttpClient = dropboxHttpClient(metrics, config.userAgent, engine, profile = config.tokenPath.fileName.toString(), inFlight = requestInFlight)

    /** The `Dropbox-API-Path-Root` header value; set at sign-in when the root namespace is not the home one (a team space). */
    @Volatile
    var pathRoot: String? = null

    fun attachRequestMetrics(sink: RequestMetricsSink?) {
        metrics.sink = sink
    }

    /** The budget paces without a permit (see [HttpRetryBudget.withPermit]), so free slots move only when a throttle storm has halved the bound. */
    fun requestStatus(): org.krost.unidrive.http.RequestStatusSnapshot =
        org.krost.unidrive.http.RequestStatusSnapshot(
            requestInFlight.snapshot(),
            mapOf("api" to budget.freeSlots()),
            requestInFlight.totals(),
            mapOf("api" to budget.reservedSlots),
        )

    override fun close() = httpClient.close()

    /** An RPC call on the API host. [args] null sends the literal `null` the argument-less endpoints take. */
    suspend fun rpc(
        endpoint: String,
        args: JsonElement? = null,
    ): JsonObject {
        val response =
            send("${config.apiBase}/$endpoint") {
                contentType(ContentType.Application.Json)
                setBody(json.encodeToString(JsonElement.serializer(), args ?: JsonNull))
            }
        return parseOrThrow(response, endpoint)
    }

    suspend fun content(
        endpoint: String,
        args: JsonElement,
        requestTimeoutMs: Long? = null,
        body: () -> Any,
    ): JsonObject {
        val response =
            send("${config.contentBase}/$endpoint") {
                header(API_ARG, headerSafeJson(args))
                // The socket timeout is a read-idle timer from the start of the request, and Dropbox is silent until
                // the body is in: left at 60 s it cuts every upload a slow uplink needs longer than that for (archive#1058).
                if (requestTimeoutMs != null) {
                    timeout {
                        requestTimeoutMillis = requestTimeoutMs
                        socketTimeoutMillis = requestTimeoutMs
                    }
                }
                contentType(ContentType.Application.OctetStream)
                setBody(body())
            }
        return parseOrThrow(response, endpoint)
    }

    /**
     * An upload under the write-progress watchdog: it cuts the request when no byte was written for the idle window, or
     * Dropbox did not answer in time after the last byte. Request and socket timeouts are only an outer net.
     */
    suspend fun contentWatched(
        endpoint: String,
        args: JsonElement,
        sizeBytes: Long,
        body: (UploadProgress) -> OutgoingContent,
    ): JsonObject {
        val response =
            send("${config.contentBase}/$endpoint", watchedBytes = sizeBytes) { progress ->
                header(API_ARG, headerSafeJson(args))
                timeout {
                    val outer = outerLimitMs(sizeBytes)
                    requestTimeoutMillis = outer
                    socketTimeoutMillis = outer
                }
                contentType(ContentType.Application.OctetStream)
                setBody(body(progress!!))
            }
        return parseOrThrow(response, endpoint)
    }

    private fun responseWaitMs(sizeBytes: Long): Long = UploadTimeoutPolicy.computeResponseWaitMs(sizeBytes, uploadWatchdog.responseWaitFloorMs)

    private fun outerLimitMs(sizeBytes: Long): Long =
        UploadTimeoutPolicy.computeWatchedOuterLimitMs(
            fileSize = sizeBytes,
            minThroughputBytesPerSecond = UploadTimeoutPolicy.DEFAULT_MIN_THROUGHPUT_BYTES_PER_SECOND,
            idleWindowMs = uploadWatchdog.idleWindowMs,
            responseWaitMs = responseWaitMs(sizeBytes),
        )

    /** Downloads [path] via a staging file moved over [destination] only when complete; returns the `Dropbox-API-Result` metadata and the bytes written. */
    suspend fun download(
        path: String,
        destination: Path,
    ): Pair<JsonObject, Long> {
        return budget.retryingAuthenticated(accessToken) { token, refreshed, retries ->
            val statement =
                httpClient.prepareRequest {
                    url("${config.contentBase}/files/download")
                    method = HttpMethod.Post
                    bearerAuth(token)
                    pathRoot?.let { header(PATH_ROOT, it) }
                    header(API_ARG, headerSafeJson(obj("path" to path)))
                    // Ktor counts the request timeout to the end of `execute` and the size is unknown before the headers: the
                    // call is unbounded here and the body is capped in writeCapped. The socket timeout stays the stall detector.
                    timeout { requestTimeoutMillis = HttpTimeoutConfig.INFINITE_TIMEOUT_MS }
                }
            statement.execute { response ->
                when {
                    response.status == HttpStatusCode.Unauthorized && !refreshed -> RetryOutcome.RetryAuth
                    isThrottle(response.status) && retries < MAX_THROTTLE_ATTEMPTS ->
                        RetryOutcome.Retry(backoffMs(response, readBoundedErrorBody(response), retries), throttle = true)
                    !response.status.isSuccess() -> throw failure(response, readBoundedErrorBody(response), "files/download")
                    else -> {
                        budget.recordSuccess()
                        val meta =
                            response.headers[API_RESULT]?.let { json.parseToJsonElement(it).jsonObject }
                                ?: throw ProviderException("Dropbox download of '$path' came without its metadata")
                        RetryOutcome.Done(meta to writeCapped(response, destination, path, meta["size"]?.jsonPrimitive?.longOrNull))
                    }
                }
            }
        }
    }

    /** One long-poll: blocks up to [timeoutSeconds] until something under [cursor] changes; the answer may carry a `backoff`. */
    suspend fun longpoll(
        cursor: String,
        timeoutSeconds: Int,
    ): JsonObject {
        val response =
            httpClient.request {
                url("${config.notifyBase}/files/list_folder/longpoll")
                method = HttpMethod.Post
                // Dropbox adds up to 90 s of jitter to the requested wait.
                timeout {
                    requestTimeoutMillis = (timeoutSeconds + 120) * 1000L
                    socketTimeoutMillis = (timeoutSeconds + 120) * 1000L
                }
                contentType(ContentType.Application.Json)
                setBody(json.encodeToString(JsonElement.serializer(), obj("cursor" to cursor, "timeout" to timeoutSeconds)))
            }
        return parseOrThrow(response, "files/list_folder/longpoll")
    }

    private suspend fun send(
        endpoint: String,
        watchedBytes: Long? = null,
        configure: HttpRequestBuilder.(UploadProgress?) -> Unit,
    ): HttpResponse {
        return budget.retryingAuthenticated(accessToken) { token, refreshed, retries ->
            // One progress record per attempt: a replay starts its idle clock afresh.
            val progress = watchedBytes?.let { UploadProgress(it) }
            val request: suspend () -> HttpResponse = {
                httpClient.request {
                    url(endpoint)
                    method = HttpMethod.Post
                    bearerAuth(token)
                    pathRoot?.let { header(PATH_ROOT, it) }
                    configure(progress)
                }
            }
            val response =
                if (progress == null) {
                    request()
                } else {
                    try {
                        withUploadWatchdog(
                            progress = progress,
                            idleWindowMs = uploadWatchdog.idleWindowMs,
                            responseWaitMs = responseWaitMs(progress.totalBytes),
                            tickMs = uploadWatchdog.tickMs,
                            what = "Dropbox upload (${endpoint.substringAfter("/2/")})",
                            block = request,
                        )
                    } catch (e: UploadWatchdogException) {
                        LogPath.warn(log, "Dropbox upload watchdog cut the request ({}: {}): {}", e.nameAndStatus(), e.reason, LogPath.atDebug(e.message))
                        throw e
                    }
                }
            when {
                response.status == HttpStatusCode.Unauthorized && !refreshed -> {
                    log.info("Dropbox answered 401 on {}; refreshing the token and retrying once", endpoint.substringAfter("/2/"))
                    RetryOutcome.RetryAuth
                }
                isThrottle(response.status) && retries < MAX_THROTTLE_ATTEMPTS -> {
                    // Bounded read: a gateway page must not become a megabyte String. A full drive answers 429-shaped:
                    // surface the typed space refusal at once instead of waiting out six of them.
                    val peeked = readBoundedErrorBody(response)
                    if (errorSummaryOf(peeked).startsWith(INSUFFICIENT_SPACE)) {
                        throw remoteSpaceRefused("Dropbox ${endpoint.substringAfter("/2/")}", truncateErrorBody(peeked), response.headers[REQUEST_ID])
                    }
                    val waitMs = backoffMs(response, peeked, retries)
                    log.warn("Dropbox answered {} on {}; waiting {} ms", response.status.value, endpoint.substringAfter("/2/"), waitMs)
                    RetryOutcome.Retry(waitMs, throttle = true)
                }
                else -> {
                    if (response.status.isSuccess()) budget.recordSuccess()
                    RetryOutcome.Done(response)
                }
            }
        }
    }

    private suspend fun parseOrThrow(
        response: HttpResponse,
        endpoint: String,
    ): JsonObject {
        val body = response.bodyAsText()
        if (!response.status.isSuccess()) throw failure(response, body, endpoint)
        if (body.isBlank() || body == "null") return JsonObject(emptyMap())
        return json.parseToJsonElement(body).jsonObject
    }

    private fun failure(
        response: HttpResponse,
        body: String,
        endpoint: String,
    ): ProviderException {
        val requestId = response.headers[REQUEST_ID]
        val parsed = runCatching { json.parseToJsonElement(body).jsonObject }.getOrNull()
        val summary = parsed?.get("error_summary")?.jsonPrimitive?.contentOrNull ?: ""
        val message = "Dropbox $endpoint failed (${response.status.value}): ${truncateErrorBody(summary.ifEmpty { body })}"
        if (response.status == HttpStatusCode.Unauthorized) return AuthenticationException(message, requestId = requestId)
        // A full drive is the typed space refusal, so the engine defers the row instead of retrying into it.
        if (summary.startsWith(INSUFFICIENT_SPACE)) {
            return remoteSpaceRefused("Dropbox $endpoint", truncateErrorBody(summary.ifEmpty { body }), requestId)
        }
        return DropboxApiException(message, response.status.value, summary, parsed?.get("error") as? JsonObject, requestId)
    }

    private fun isThrottle(status: HttpStatusCode): Boolean = status.value == 429 || status.value == 503

    // Dropbox's own wait (Retry-After header, or retry_after in the body), else exponential backoff.
    private fun backoffMs(
        response: HttpResponse,
        body: String,
        attempt: Int,
    ): Long {
        val header = parseRetryAfterHeader(response.headers["Retry-After"], responseDateHeader = response.headers["Date"])
        val inBody =
            runCatching {
                json.parseToJsonElement(body).jsonObject["error"]?.jsonObject?.get("retry_after")?.jsonPrimitive?.intOrNull?.toLong()
            }.getOrNull()
        val hintMs = header ?: inBody?.let { it * 1000L }
        return throttleWaitMs(hintMs, (MIN_WAIT_MS shl attempt.coerceAtMost(6)).coerceAtMost(MAX_WAIT_MS), MIN_WAIT_MS, MAX_WAIT_MS)
    }

    companion object {
        const val API_ARG = "Dropbox-API-Arg"
        const val API_RESULT = "Dropbox-API-Result"
        const val PATH_ROOT = "Dropbox-API-Path-Root"
        private const val REQUEST_ID = "X-Dropbox-Request-Id"
        const val MAX_CONCURRENCY = 8
        private const val MAX_THROTTLE_ATTEMPTS = 6
        private const val MIN_WAIT_MS = 1_000L
        private const val MAX_WAIT_MS = 300_000L

        /** [value] as JSON for a header: Dropbox needs every character above 0x7E as a `\uXXXX` escape, or refuses or misreads it. */
        fun headerSafeJson(value: JsonElement): String {
            val raw = org.krost.unidrive.UnidriveJson.encodeToString(JsonElement.serializer(), value)
            val out = StringBuilder(raw.length + 16)
            for (c in raw) {
                if (c.code > 0x7E) out.append("\\u").append(c.code.toString(16).padStart(4, '0')) else out.append(c)
            }
            return out.toString()
        }

        fun obj(vararg fields: Pair<String, Any?>): JsonObject =
            JsonObject(
                fields
                    .filter { it.second != null }
                    .associate { (k, v) ->
                        k to
                            when (v) {
                                is JsonElement -> v
                                is String -> kotlinx.serialization.json.JsonPrimitive(v)
                                is Number -> kotlinx.serialization.json.JsonPrimitive(v)
                                is Boolean -> kotlinx.serialization.json.JsonPrimitive(v)
                                else -> error("unsupported JSON value ${v!!::class.simpleName}")
                            }
                    },
            )
    }
}

internal object DropboxEndpoints {
    val classifier =
        EndpointClassifier(
            apiHosts =
                setOf(DropboxConfig.API_BASE, DropboxConfig.CONTENT_BASE, DropboxConfig.NOTIFY_BASE).mapTo(HashSet()) {
                    java.net.URI(it).host
                },
            literals =
                setOf(
                    "2", "files", "list_folder", "continue", "get_latest_cursor", "longpoll", "get_metadata", "download", "upload",
                    "upload_session", "start", "append_v2", "finish", "delete_v2", "move_v2", "create_folder_v2", "users",
                    "get_space_usage", "get_current_account", "sharing", "create_shared_link_with_settings", "list_shared_links",
                    "revoke_shared_link", "oauth2", "token", "auth", "revoke", "permanently_delete",
                ),
        )
}

internal fun dropboxHttpClient(
    tap: RequestMetricsTap,
    userAgent: String,
    engine: HttpClientEngine? = null,
    profile: String? = null,
    inFlight: org.krost.unidrive.http.RequestInFlight? = null,
): HttpClient {
    val configure: HttpClientConfig<*>.() -> Unit = {
        install(HttpTimeout) {
            connectTimeoutMillis = HttpDefaults.CONNECT_TIMEOUT_MS
            socketTimeoutMillis = HttpDefaults.SOCKET_TIMEOUT_MS
            requestTimeoutMillis = HttpDefaults.REQUEST_TIMEOUT_MS
        }
        install(UserAgent) { agent = userAgent }
        // The token path's leaf is the profile name; Dropbox maps no server request id header.
        install(RequestId) {
            metrics = tap
            this.inFlight = inFlight
            provider = "dropbox"
            endpoints = DropboxEndpoints.classifier
            this.profile = profile
        }
    }
    return if (engine != null) HttpClient(engine, configure) else unidriveHttpClient(configure = configure)
}

// The body's time cap comes from Content-Length, or for a chunked answer from the `size` in Dropbox-API-Result. It runs
// on IO so that it uses the wall clock (a runTest dispatcher's timer is virtual).
private suspend fun writeCapped(
    response: HttpResponse,
    destination: Path,
    path: String,
    metadataSize: Long?,
): Long {
    val declared = response.contentLength()
    val limitMs = downloadBodyCapMs(declared, metadataSize)
    return withContext(Dispatchers.IO) {
        withTimeoutOrNull(limitMs) { writeStagedDownload(response.bodyAsChannel(), destination, declared, "Dropbox download of '$path'") }
    } ?: throw HttpRequestTimeoutException(response.call.request.url.toString(), limitMs)
}

internal fun downloadBodyCapMs(
    contentLength: Long?,
    metadataSize: Long?,
): Long = UploadTimeoutPolicy.computeRequestTimeoutMs(contentLength ?: metadataSize ?: 0L)
