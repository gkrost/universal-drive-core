package org.krost.unidrive.internxt

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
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
import java.security.MessageDigest

/**
 * The resume contracts' backend for [InternxtProvider] (#47 item 2, #9): the drive answers the file's metadata, the bridge
 * its one shard, and the storage host behind the signed shard URL answers by the [ResumeScript]. The host stores the
 * ciphertext, so a Range offset is a ciphertext offset; AES-CTR keeps the length, so it is the plaintext offset too.
 */
internal object InternxtResumeBackend {
    private const val FILE_UUID = "resume-file-uuid"
    private const val FILE_ID = "resume-object"
    private const val BUCKET = "6928426c1a2316b856c9ab81"
    private const val ROOT_UUID = "root-folder-uuid"
    private const val MNEMONIC = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about"
    private val INDEX64 = "22".repeat(32)

    // 5000 bytes; the break point is not a multiple of the 16-byte cipher block.
    private val plaintext = ByteArray(5_000) { ((it * 31 + it / 17) % 251).toByte() }

    fun create(reply: RangeReply): ResumeBackend {
        val ciphertext = encrypted(plaintext)
        val script = ResumeScript(ciphertext, breakAt = 1_603, reply = reply)
        val payloadB64 = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString("""{"exp":9999999999}""".toByteArray())
        val provider =
            InternxtProvider(
                InternxtConfig(credentialProtector = null, tokenPath = TestScratch.file("conformance-ix-resume-token", ".tmp")),
                httpClient = HttpClient(MockEngine { request -> handle(request, script, ciphertext) }),
                credentials =
                    org.krost.unidrive.internxt.model.InternxtCredentials(
                        jwt = "header.$payloadB64.signature",
                        mnemonic = MNEMONIC,
                        rootFolderId = ROOT_UUID,
                        email = "conformance@example.invalid",
                        bridgeUser = "bridge-user",
                        bridgeUserId = "bridge-secret",
                        bucket = BUCKET,
                    ),
            )
        return ResumeBackend(provider, FILE_UUID, "/resumed.bin", plaintext, script)
    }

    private fun encrypted(content: ByteArray): ByteArray {
        val crypto = InternxtCrypto()
        val indexBytes = InternxtCrypto.hexToBytes(INDEX64)
        val fileKey = crypto.deriveFileKey(crypto.deriveBucketKey(crypto.mnemonicToSeed(MNEMONIC), BUCKET), indexBytes)
        return crypto.createContentEncryptCipher(fileKey, indexBytes.copyOfRange(0, 16)).doFinal(content)
    }

    private fun sha256Hex(bytes: ByteArray) = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }

    private fun MockRequestHandleScope.handle(
        request: HttpRequestData,
        script: ResumeScript,
        ciphertext: ByteArray,
    ): HttpResponseData {
        val path = request.url.encodedPath
        val json = headersOf(HttpHeaders.ContentType, "application/json")
        return when {
            path == "/drive/files/$FILE_UUID/meta" && request.method == HttpMethod.Get ->
                respond(
                    """{"uuid":"$FILE_UUID","plainName":"resumed","type":"bin","bucket":"$BUCKET","fileId":"$FILE_ID","size":"${plaintext.size}",""" +
                        """"status":"EXISTS","folderUuid":"$ROOT_UUID","modificationTime":"2026-11-05T12:00:00.000Z","updatedAt":"2026-11-05T12:00:00.000Z"}""",
                    HttpStatusCode.OK,
                    json,
                )
            path == "/buckets/$BUCKET/files/$FILE_ID/info" && request.method == HttpMethod.Get ->
                respond(
                    """{"bucket":"$BUCKET","id":"$FILE_ID","index":"$INDEX64","shards":[{"index":0,"hash":"${sha256Hex(ciphertext)}",""" +
                        """"url":"https://shard-host.invalid/get/$FILE_ID"}]}""",
                    HttpStatusCode.OK,
                    json,
                )
            request.url.host == "shard-host.invalid" && request.method == HttpMethod.Get -> answer(script.answer(request.headers[HttpHeaders.Range]))
            else -> respond("""{"error":"unexpected: ${request.method} ${request.url}"}""", HttpStatusCode.NotFound, json)
        }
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
