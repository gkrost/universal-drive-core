package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.cancel
import io.ktor.utils.io.writeFully
import io.ktor.utils.io.writer
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.GlobalScope
import org.krost.unidrive.testing.RangeReply
import org.krost.unidrive.testing.ResumeBackend
import org.krost.unidrive.testing.ResumeScript
import org.krost.unidrive.testing.ScriptedAnswer
import org.krost.unidrive.testing.StagedReset
import org.krost.unidrive.testing.TestScratch
import java.io.IOException

/**
 * The resume contracts' backend for [OneDriveProvider] (#47 item 2, #9): Graph answers the item with a
 * `@microsoft.graph.downloadUrl`, and the fake CDN behind that URL answers by the [ResumeScript].
 */
internal object OneDriveResumeBackend {
    private const val ITEM_ID = "resume-item"
    private const val CDN_URL = "https://fake-cdn.sharepoint.com/dl/resume-item"

    // 4000 bytes with no period that divides the break point.
    private val content = ByteArray(4_000) { ((it * 7 + it / 13) % 251).toByte() }

    fun create(reply: RangeReply): ResumeBackend {
        val script = ResumeScript(content, breakAt = 1_500, reply = reply)
        // No quickXorHash: the eTag alone names the version, so the resumed result is not re-hashed and the Content-Range check
        // is the only thing between a mismatched 206 and a spliced file. The contracts then see that check, not the hash behind it.
        val itemJson =
            """{"id":"$ITEM_ID","name":"resumed.bin","size":${content.size},"eTag":"etag-resume","@microsoft.graph.downloadUrl":"$CDN_URL",""" +
                """"file":{"mimeType":"application/octet-stream"},"parentReference":{"path":"/drive/root:"}}"""
        val engine =
            MockEngine { request ->
                if (request.url.toString() == CDN_URL) {
                    answer(script.answer(request.headers[HttpHeaders.Range]))
                } else {
                    respond(itemJson, HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "application/json"))
                }
            }
        val config = OneDriveConfig(tokenPath = TestScratch.directory("conformance-od-resume"))
        val api = GraphApiService(config = config, httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" })
        return ResumeBackend(OneDriveProvider(config, graphApi = api), ITEM_ID, "/resumed.bin", content, script)
    }

    private fun MockRequestHandleScope.answer(a: ScriptedAnswer): HttpResponseData {
        val headers =
            listOfNotNull(
                HttpHeaders.ContentType to listOf("application/octet-stream"),
                HttpHeaders.ContentLength to listOf(a.contentLength.toString()),
                a.contentRange?.let { HttpHeaders.ContentRange to listOf(it) },
            )
        val status = HttpStatusCode.fromValue(a.status)
        val reset = a.reset ?: return respond(a.body, status, headersOf(*headers.toTypedArray()))
        return respond(brokenBody(a.body, reset), status, headersOf(*headers.toTypedArray()))
    }

    @OptIn(DelicateCoroutinesApi::class)
    private fun brokenBody(
        bytes: ByteArray,
        reset: StagedReset,
    ): ByteReadChannel =
        GlobalScope
            .writer(autoFlush = true) {
                reset.sendUntilStaged(bytes.size) { from, to -> channel.writeFully(bytes, from, to) }
                channel.cancel(IOException("connection reset"))
            }.channel
}
