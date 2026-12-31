package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.SerializationException
import kotlin.test.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse

class OAuthServiceDeviceCodeDecodeTest {
    private val accessToken = "made-up-access-token"
    private val refreshToken = "made-up-refresh-token"

    @Test
    fun `device-code answer that cannot be decoded names neither token anywhere in the cause chain`() =
        runTest {
            val body =
                """{"access_token":"$accessToken","refresh_token":"$refreshToken","token_type":"Bearer","expires_in":"soon"}"""
            val engine =
                MockEngine {
                    respond(body, HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "application/json"))
                }
            OAuthService(OneDriveConfig(), httpClient = HttpClient(engine)).use { service ->
                val failure = assertFailsWith<SerializationException> { service.pollForToken("device-code", 1) }

                val told = generateSequence<Throwable>(failure) { it.cause }.joinToString("\n") { it.toString() }
                assertFalse(accessToken in told, "the access token is quoted")
                assertFalse(refreshToken in told, "the refresh token is quoted")
            }
        }
}
