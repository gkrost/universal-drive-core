package org.krost.unidrive.dropbox

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.ClientVersion
import org.krost.unidrive.testing.TestScratch
import kotlin.test.Test
import kotlin.test.assertEquals

/** The `User-Agent` Dropbox sees: the engine's name and the running build's version. */
class DropboxUserAgentTest {
    private fun sentUserAgent(): String? {
        var seen: String? = null
        val engine =
            MockEngine { request ->
                seen = request.headers[HttpHeaders.UserAgent]
                respond("{}", HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "application/json"))
            }
        val config = DropboxConfig(appKey = "key", tokenPath = TestScratch.directory("dbx-user-agent"))
        DropboxApi(config, accessToken = { _, _ -> "tok" }, engine = engine).use { api ->
            runBlocking { api.rpc("users/get_current_account") }
        }
        return seen
    }

    // The announced version is process-wide: each test sets it itself and holds the lock, so none depends on run order.
    private fun <T> withAnnounced(
        version: String?,
        block: () -> T,
    ): T =
        synchronized(ClientVersion) {
            val before = System.getProperty(ClientVersion.PROPERTY)
            try {
                if (version == null) System.clearProperty(ClientVersion.PROPERTY) else ClientVersion.announce(version)
                block()
            } finally {
                if (before == null) System.clearProperty(ClientVersion.PROPERTY) else System.setProperty(ClientVersion.PROPERTY, before)
            }
        }

    @Test
    fun `the user agent names the engine and the running build's version`() {
        assertEquals("universal-drive-core/0.0.5+abc", withAnnounced("0.0.5+abc") { sentUserAgent() })
    }

    @Test
    fun `without an announced build the fixed default version is sent`() {
        assertEquals("universal-drive-core/0.0.1", withAnnounced(null) { sentUserAgent() })
    }
}
