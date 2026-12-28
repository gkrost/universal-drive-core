package org.krost.unidrive.s3

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.engine.mock.toByteArray
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.decodeURLPart
import io.ktor.http.headersOf
import java.security.MessageDigest
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * An in-memory S3 bucket behind a MockEngine, just enough of the API for the provider: objects with metadata, ListObjectsV2
 * (prefix, delimiter, start-after, continuation), HEAD, conditional PUT (If-Match, If-None-Match: *), multipart (with ListParts and part copies), copy,
 * delete and DeleteObjects. Every request must carry a SigV4 Authorization; [requests] records them all.
 */
class FakeS3(
    private val bucket: String = "b",
    private val pageSize: Int = 1000,
) {
    class Obj(
        val bytes: ByteArray?,
        val size: Long,
        val etag: String?,
        val meta: Map<String, String>,
        val lastModified: Instant,
        /** `x-amz-server-side-encryption` a HEAD answers with (a listing does not carry it). */
        val sse: String? = null,
        val sseCustomer: String? = null,
        /** The `Content-Type` a HEAD answers with, when set (#968: a copy onto itself must send it again). */
        val contentType: String? = null,
    )

    class Request(
        val method: HttpMethod,
        val key: String?,
        val query: Map<String, String>,
        val headers: Map<String, String>,
        val body: ByteArray,
        val encodedPath: String,
    )

    // The engine runs its handler on several threads at once (S3RequestPatternTest drives four transfers, FakeS3ConcurrencyTest
    // many more), so every piece of state below is safe for that: concurrent collections, atomics, or one lock where a check and
    // its write belong together. A plain list or counter here once lost requests and answered one scripted failure many times.
    val objects = java.util.concurrent.ConcurrentSkipListMap<String, Obj>()

    /** Every request, in arrival order. Safe to read while requests are still being recorded. */
    val requests = java.util.concurrent.CopyOnWriteArrayList<Request>()

    @Volatile
    var onHead: ((key: String, count: Int) -> Unit)? = null

    /** Runs for every recorded request, outside any lock of the fake: a test may block in it to hold one request back. */
    @Volatile
    var onRequest: ((Request) -> Unit)? = null

    /** Runs when a request arrives, before its body is read: what a test uses to change a file between the client's pre-read and the PUT. */
    var beforeBody: ((method: HttpMethod, key: String?) -> Unit)? = null
    private val headCount = java.util.concurrent.atomic.AtomicInteger()
    private val uploads = java.util.concurrent.ConcurrentHashMap<String, Pair<String, MutableMap<Int, Obj>>>()
    private val uploadMeta = java.util.concurrent.ConcurrentHashMap<String, Map<String, String>>()
    private val tick = java.util.concurrent.atomic.AtomicReference(Instant.parse("2026-01-01T00:00:00Z"))
    private val uploadCounter = java.util.concurrent.atomic.AtomicInteger()

    /** Held while a conditional write checks the key and stores, so two creates with `If-None-Match: *` cannot both win. */
    private val writeLock = Any()

    /** Answers the next request [matching] with [status] and an S3 error [code] instead of serving it, once. */
    val failures = java.util.concurrent.CopyOnWriteArrayList<Triple<(Request) -> Boolean, Int, String>>()

    /** Keys DeleteObjects reports as refused (an `Error` entry in its answer) and leaves in place. */
    val undeletable: MutableSet<String> = java.util.concurrent.ConcurrentHashMap.newKeySet()

    /**
     * The fake's own clock, when set: a request signed more than 15 minutes from it is refused the way S3 refuses it,
     * 403 `RequestTimeTooSkewed` with `ServerTime` in the body (none for a HEAD) and the time in `Date`.
     */
    @Volatile
    var serverClock: Instant? = null

    /** The `Retry-After` value every scripted failure carries, when set. */
    @Volatile
    var failureRetryAfter: String? = null

    /**
     * The next N list answers claim `IsTruncated` and repeat the continuation token they were asked with (or `tok`),
     * like a server or proxy that loops its pages (#82 F). After them the listing ends normally.
     */
    @Volatile
    var repeatTokenResponses: Int = 0

    /** Whether a PUT's answer carries a `Date` equal to the stored object's Last-Modified. */
    @Volatile
    var putAnswersDate: Boolean = true

    /** The `x-amz-server-side-encryption` value a PUT's answer names, when set. */
    @Volatile
    var putAnswersSse: String? = null

    fun put(
        key: String,
        content: String,
        meta: Map<String, String> = emptyMap(),
    ) {
        val bytes = content.toByteArray()
        objects[key] = Obj(bytes, bytes.size.toLong(), md5Hex(bytes), meta, nextTime())
    }

    /** An object the listing reports without an ETag, the way real S3 lists some archived objects. */
    fun putWithoutEtag(
        key: String,
        content: String,
    ) {
        val bytes = content.toByteArray()
        objects[key] = Obj(bytes, bytes.size.toLong(), null, emptyMap(), nextTime())
    }

    /** An object S3 reports with [size] but whose bytes the fake does not hold (for copies above 5 GiB). */
    fun putSized(
        key: String,
        size: Long,
    ) {
        objects[key] = Obj(null, size, "big-1", emptyMap(), nextTime())
    }

    fun text(key: String): String? = objects[key]?.bytes?.toString(Charsets.UTF_8)

    fun count(predicate: (Request) -> Boolean): Int = requests.count(predicate)

    val engine =
        MockEngine { request ->
            val segments = request.url.encodedPath.removePrefix("/").split("/", limit = 2)
            check(segments[0] == bucket) { "path-style request expected, got ${request.url.encodedPath}" }
            val key = segments.getOrNull(1)?.takeIf { it.isNotEmpty() }?.decodeURLPart()
            beforeBody?.invoke(request.method, key)
            val auth = request.headers["Authorization"] ?: ""
            check(auth.startsWith("AWS4-HMAC-SHA256 Credential=") && request.headers["x-amz-date"] != null) { "unsigned request" }
            val r =
                Request(
                    request.method,
                    key,
                    request.url.parameters.entries().associate { it.key to it.value.first() },
                    // The engine keeps Content-Type on the body, not among the headers.
                    request.headers.entries().associate { it.key.lowercase() to it.value.first() } +
                        listOfNotNull(request.body.contentType?.let { "content-type" to it.toString() }),
                    request.body.toByteArray(),
                    request.url.encodedPath,
                )
            requests += r
            onRequest?.invoke(r)
            // Finding the scripted failure and taking it out of the list is one step: it answers one request, however many are in flight.
            val failure = synchronized(failures) { failures.firstOrNull { it.first(r) }?.also { failures.remove(it) } }
            if (failure != null) return@MockEngine error(failure.second, failure.third)
            serverClock?.let { now -> skewRefusal(r, now)?.let { return@MockEngine it } }
            serve(request, r)
        }

    private fun MockRequestHandleScope.serve(
        request: HttpRequestData,
        r: Request,
    ): HttpResponseData {
        val q = r.query
        return when {
            r.method == HttpMethod.Get && r.key == null && q["list-type"] == "2" -> list(q)
            r.method == HttpMethod.Post && r.key == null && "delete" in q -> deleteMany(r.body)
            "uploads" in q || "uploadId" in q -> multipart(r)
            r.method == HttpMethod.Put && r.headers["x-amz-copy-source"] != null -> copy(r)
            r.method == HttpMethod.Put -> put(r)
            r.method == HttpMethod.Head -> {
                onHead?.invoke(r.key!!, headCount.incrementAndGet())
                val obj = objects[r.key] ?: return respond("", HttpStatusCode.NotFound)
                val headers =
                    listOfNotNull(
                        obj.etag?.let { "ETag" to listOf("\"$it\"") },
                        "Content-Length" to listOf(obj.size.toString()),
                        "Last-Modified" to listOf(DateTimeFormatter.RFC_1123_DATE_TIME.format(obj.lastModified.atZone(ZoneOffset.UTC))),
                        obj.contentType?.let { "Content-Type" to listOf(it) },
                    ) + obj.meta.map { "x-amz-meta-${it.key}" to listOf(it.value) } +
                    listOfNotNull(
                        obj.sse?.let { "x-amz-server-side-encryption" to listOf(it) },
                        obj.sseCustomer?.let { "x-amz-server-side-encryption-customer-algorithm" to listOf(it) },
                    )
                respond("", HttpStatusCode.OK, headersOf(*headers.toTypedArray()))
            }
            r.method == HttpMethod.Get -> {
                val obj = objects[r.key] ?: return error(404, "NoSuchKey")
                respond(obj.bytes!!, HttpStatusCode.OK, headersOf("Content-Length", obj.size.toString()))
            }
            r.method == HttpMethod.Delete -> {
                objects.remove(r.key)
                respond("", HttpStatusCode.NoContent)
            }
            else -> error(400, "Unsupported ${request.method.value}")
        }
    }

    // CopyObject. Like S3: `x-amz-metadata-directive: REPLACE` takes the request's metadata and Content-Type in place of the
    // source's; a copy onto itself that replaces nothing is refused (400 InvalidRequest); `x-amz-copy-source-if-match` naming
    // another ETag is 412, and so is `If-None-Match: *` for a taken destination. The copy is encrypted as the request's `x-amz-server-side-encryption` says, else not (a bucket
    // without default encryption). The answer names the copy's ETag and Last-Modified.
    private fun MockRequestHandleScope.copy(r: Request): HttpResponseData {
        val sourceKey = copySourceKey(r)
        val replace = r.headers["x-amz-metadata-directive"] == "REPLACE"
        if (sourceKey == r.key && !replace) return error(400, "InvalidRequest")
        val stored =
            synchronized(writeLock) {
                val source = objects[sourceKey] ?: return error(404, "NoSuchKey")
                val ifMatch = r.headers["x-amz-copy-source-if-match"]?.trim('"')
                if (ifMatch != null && source.etag != ifMatch) return error(412, "PreconditionFailed")
                if (r.headers["if-none-match"] == "*" && objects[r.key!!] != null) return error(412, "PreconditionFailed")
                Obj(
                    source.bytes, source.size, source.etag,
                    if (replace) meta(r) else source.meta,
                    nextTime(),
                    sse = r.headers["x-amz-server-side-encryption"],
                    contentType = if (replace) r.headers["content-type"] else source.contentType,
                ).also { objects[r.key!!] = it }
            }
        return xml("<CopyObjectResult><LastModified>${stored.lastModified}</LastModified><ETag>\"${stored.etag}\"</ETag></CopyObjectResult>")
    }

    private fun MockRequestHandleScope.put(r: Request): HttpResponseData {
        // Like S3: a Content-MD5 the body does not match is a 400 BadDigest and nothing is stored (#570).
        digestRefusal(r)?.let { return it }
        val stored = Obj(r.body, r.body.size.toLong(), md5Hex(r.body), meta(r), nextTime())
        val ifMatch = r.headers["if-match"]?.trim('"')
        val refused =
            synchronized(writeLock) {
                val current = objects[r.key!!]
                when {
                    ifMatch != null && current?.etag != ifMatch -> if (current == null) 404 else 412
                    r.headers["if-none-match"] == "*" && current != null -> 412
                    else -> null.also { objects[r.key] = stored }
                }
            }
        if (refused != null) return error(refused, "PreconditionFailed")
        val answer =
            listOfNotNull(
                "ETag" to listOf("\"${stored.etag}\""),
                // Like a vendor whose Date is the object's Last-Modified (what `s3_no_head` assumes, #574).
                if (putAnswersDate) "Date" to listOf(DateTimeFormatter.RFC_1123_DATE_TIME.format(stored.lastModified.atZone(ZoneOffset.UTC))) else null,
                putAnswersSse?.let { "x-amz-server-side-encryption" to listOf(it) },
            )
        return respond("", HttpStatusCode.OK, headersOf(*answer.toTypedArray()))
    }

    /** The 400 S3 answers when a PUT's `Content-MD5` is malformed (`InvalidDigest`) or is not the MD5 of its body (`BadDigest`); null when it is fine or absent. */
    private fun MockRequestHandleScope.digestRefusal(r: Request): HttpResponseData? {
        val declared = r.headers["content-md5"] ?: return null
        if (runCatching { java.util.Base64.getDecoder().decode(declared).size }.getOrDefault(-1) != 16) return error(400, "InvalidDigest")
        val actual = java.util.Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(r.body))
        return if (declared == actual) null else error(400, "BadDigest")
    }

    private fun MockRequestHandleScope.multipart(r: Request): HttpResponseData {
        val q = r.query
        return when {
            r.method == HttpMethod.Post && "uploads" in q -> {
                val id = "up${uploadCounter.incrementAndGet()}"
                uploads[id] = r.key!! to java.util.concurrent.ConcurrentSkipListMap<Int, Obj>()
                uploadMeta[id] = meta(r)
                xml("<InitiateMultipartUploadResult><UploadId>$id</UploadId></InitiateMultipartUploadResult>")
            }
            r.method == HttpMethod.Put -> part(r)
            r.method == HttpMethod.Get -> listParts(q.getValue("uploadId"))
            r.method == HttpMethod.Post -> complete(r)
            else -> {
                uploads.remove(q.getValue("uploadId"))
                respond("", HttpStatusCode.NoContent)
            }
        }
    }

    private fun MockRequestHandleScope.list(q: Map<String, String>): HttpResponseData {
        val prefix = q["prefix"] ?: ""
        val delimiter = q["delimiter"]
        val after = q["continuation-token"] ?: q["start-after"] ?: ""
        val max = minOf(q["max-keys"]?.toInt() ?: 1000, pageSize)
        val entries = mutableListOf<Pair<String, Obj?>>()
        val seenPrefixes = mutableSetOf<String>()
        for ((key, obj) in objects) {
            if (!key.startsWith(prefix) || key <= after) continue
            val rest = key.removePrefix(prefix)
            if (delimiter != null && rest.contains(delimiter)) {
                val common = prefix + rest.substringBefore(delimiter) + delimiter
                if (seenPrefixes.add(common)) entries += common to null
            } else {
                entries += key to obj
            }
        }
        val page = entries.take(max)
        val repeating =
            synchronized(this) {
                (repeatTokenResponses > 0).also { if (it) repeatTokenResponses-- }
            }
        val truncated = entries.size > max || repeating
        // Like S3: with encoding-type=url the Key and Prefix elements are URL-encoded (spaces as '+') and the answer says so;
        // without it they are raw, which XML 1.0 cannot carry for a control character.
        val urlEncoded = q["encoding-type"] == "url"
        val name: (String) -> String = { if (urlEncoded) java.net.URLEncoder.encode(it, Charsets.UTF_8) else esc(it) }
        val body =
            buildString {
                append("<ListBucketResult><IsTruncated>$truncated</IsTruncated>")
                if (urlEncoded) append("<EncodingType>url</EncodingType>")
                if (truncated) {
                    val token =
                        if (repeating) {
                            q["continuation-token"] ?: "tok"
                        } else {
                            page.last().first
                        }
                    append("<NextContinuationToken>${esc(token)}</NextContinuationToken>")
                }
                page.forEach { (key, obj) ->
                    if (obj == null) {
                        append("<CommonPrefixes><Prefix>${name(key)}</Prefix></CommonPrefixes>")
                    } else {
                        append("<Contents><Key>${name(key)}</Key><LastModified>${obj.lastModified}</LastModified>")
                        if (obj.etag != null) append("<ETag>&quot;${obj.etag}&quot;</ETag>")
                        append("<Size>${obj.size}</Size></Contents>")
                    }
                }
                append("</ListBucketResult>")
            }
        return xml(body)
    }

    private fun MockRequestHandleScope.part(r: Request): HttpResponseData {
        val (key, parts) = uploads[r.query.getValue("uploadId")] ?: return error(404, "NoSuchUpload")
        check(key == r.key)
        val number = r.query.getValue("partNumber").toInt()
        val copySource = r.headers["x-amz-copy-source"]
        if (copySource != null) {
            val ifMatch = r.headers["x-amz-copy-source-if-match"]?.trim('"')
            if (ifMatch != null && objects[copySourceKey(r)]?.etag != ifMatch) return error(412, "PreconditionFailed")
            val range = r.headers.getValue("x-amz-copy-source-range").removePrefix("bytes=").split("-").map { it.toLong() }
            parts[number] = Obj(null, range[1] - range[0] + 1, "copy$number", emptyMap(), tick.get())
            return xml("<CopyPartResult><ETag>\"copy$number\"</ETag></CopyPartResult>")
        }
        val md5 = java.util.Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(r.body))
        if (r.headers["content-md5"] != md5) return error(400, "BadDigest")
        parts[number] = Obj(r.body, r.body.size.toLong(), md5Hex(r.body), emptyMap(), tick.get())
        return respond("", HttpStatusCode.OK, headersOf("ETag", "\"${md5Hex(r.body)}\""))
    }

    private fun MockRequestHandleScope.listParts(uploadId: String): HttpResponseData {
        val (_, parts) = uploads[uploadId] ?: return error(404, "NoSuchUpload")
        return xml(
            "<ListPartsResult><IsTruncated>false</IsTruncated>" +
                parts.entries.joinToString("") { "<Part><PartNumber>${it.key}</PartNumber><ETag>\"${it.value.etag}\"</ETag><Size>${it.value.size}</Size></Part>" } +
                "</ListPartsResult>",
        )
    }

    private fun MockRequestHandleScope.complete(r: Request): HttpResponseData {
        val id = r.query.getValue("uploadId")
        val (key, parts) = uploads[id] ?: return error(404, "NoSuchUpload")
        val ifMatch = r.headers["if-match"]?.trim('"')
        val numbers = Regex("<PartNumber>(\\d+)</PartNumber>").findAll(r.body.toString(Charsets.UTF_8)).map { it.groupValues[1].toInt() }.toList()
        val refused =
            synchronized(writeLock) {
                when {
                    ifMatch != null && objects[key]?.etag != ifMatch -> true
                    r.headers["if-none-match"] == "*" && objects[key] != null -> true
                    else -> {
                        check(numbers == numbers.sorted() && numbers.toSet() == parts.keys) { "complete lists $numbers, held ${parts.keys}" }
                        val bytes = if (parts.values.all { it.bytes != null }) numbers.map { parts.getValue(it).bytes!! }.reduce { a, b -> a + b } else null
                        val size = numbers.sumOf { parts.getValue(it).size }
                        objects[key] = Obj(bytes, size, "multi-${numbers.size}", uploadMeta[id] ?: emptyMap(), nextTime())
                        false
                    }
                }
            }
        if (refused) return error(412, "PreconditionFailed")
        uploads.remove(id)
        return xml("<CompleteMultipartUploadResult><ETag>\"multi-${numbers.size}\"</ETag></CompleteMultipartUploadResult>")
    }

    // The keys as an XML parser reads the body, as S3 does: a literal CR in a key arrives as LF.
    private fun MockRequestHandleScope.deleteMany(body: ByteArray): HttpResponseData {
        val nodes = S3Api.xml(body.toString(Charsets.UTF_8)).getElementsByTagName("Key")
        val keys = (0 until nodes.length).map { nodes.item(it).textContent }
        val refused = keys.filter { it in undeletable }
        (keys - refused.toSet()).forEach { objects.remove(it) }
        return respond(
            "<DeleteResult>" + refused.joinToString("") { "<Error><Key>${esc(it)}</Key><Code>AccessDenied</Code><Message>$DELETE_REFUSAL_MESSAGE</Message></Error>" } + "</DeleteResult>",
            HttpStatusCode.OK,
            headersOf("Content-Type" to listOf("application/xml"), "x-amz-request-id" to listOf(DELETE_REQUEST_ID)),
        )
    }

    val openUploads: Int get() = uploads.size

    private fun copySourceKey(r: Request): String = r.headers.getValue("x-amz-copy-source").removePrefix("/$bucket/").decodeURLPart()

    private fun meta(r: Request): Map<String, String> =
        r.headers.filterKeys { it.startsWith("x-amz-meta-") }.mapKeys { it.key.removePrefix("x-amz-meta-") }

    private fun nextTime(): Instant = tick.getAndUpdate { it.plusSeconds(1) }

    private fun MockRequestHandleScope.skewRefusal(
        r: Request,
        now: Instant,
    ): HttpResponseData? {
        val signedAt =
            java.time.LocalDateTime
                .parse(r.headers.getValue("x-amz-date"), java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'"))
                .toInstant(java.time.ZoneOffset.UTC)
        if (kotlin.math.abs(java.time.Duration.between(signedAt, now).toMinutes()) < 15) return null
        val date = java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME.format(now.atZone(java.time.ZoneOffset.UTC))
        val body =
            if (r.method == HttpMethod.Head) {
                ""
            } else {
                "<Error><Code>RequestTimeTooSkewed</Code><Message>skewed</Message><RequestTime>${r.headers["x-amz-date"]}</RequestTime>" +
                    "<ServerTime>$now</ServerTime></Error>"
            }
        return respond(body, HttpStatusCode.Forbidden, headersOf("Content-Type" to listOf("application/xml"), "Date" to listOf(date)))
    }

    private fun MockRequestHandleScope.xml(body: String) = respond(body, HttpStatusCode.OK, headersOf("Content-Type", "application/xml"))

    private fun MockRequestHandleScope.error(
        status: Int,
        code: String,
    ) = respond(
        "<Error><Code>$code</Code><Message>$code</Message></Error>",
        HttpStatusCode.fromValue(status),
        headersOf("Content-Type" to listOf("application/xml"), *listOfNotNull(failureRetryAfter?.let { "Retry-After" to listOf(it) }).toTypedArray()),
    )

    companion object {
        fun md5Hex(bytes: ByteArray): String = MessageDigest.getInstance("MD5").digest(bytes).joinToString("") { "%02x".format(it) }

        const val DELETE_REFUSAL_MESSAGE = "Access Denied by object lock"
        const val DELETE_REQUEST_ID = "REQ-DEL-1"

        private fun esc(s: String) = s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    }
}
