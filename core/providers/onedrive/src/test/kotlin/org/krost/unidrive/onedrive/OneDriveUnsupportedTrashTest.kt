package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respondError
import io.ktor.http.HttpStatusCode
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.TrashItem
import org.krost.unidrive.testing.TestScratch
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs

/**
 * #1519: OneDrive lists no trash (Graph restores by id and lists nothing), so it declares no [Capability.RemoteTrash]. The
 * destructive trash verbs answer [CapabilityResult.Unsupported] from the SPI default, and that answer costs no request: a
 * purge on an unsupported provider never reaches the wire.
 */
class OneDriveUnsupportedTrashTest {
    @Test
    fun `purge on an unsupported provider sends no request`() =
        runBlocking<Unit> {
            val engine = MockEngine { respondError(HttpStatusCode.InternalServerError) }
            val config = OneDriveConfig(tokenPath = TestScratch.directory("od-unsupported-trash"))
            val api = GraphApiService(config = config, httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" })
            val provider = OneDriveProvider(config, graphApi = api)
            try {
                assertFalse(Capability.RemoteTrash in provider.capabilities(), "the premise: OneDrive declares no trash listing")
                val item = TrashItem(id = "01ABC", isFolder = false, name = "gone.txt")

                val purged = assertIs<CapabilityResult.Unsupported>(provider.purgeTrash(listOf(item)))
                assertEquals(Capability.RemoteTrash, purged.capability)
                assertIs<CapabilityResult.Unsupported>(provider.emptyTrash())
                assertIs<CapabilityResult.Unsupported>(provider.listTrash())

                assertEquals(0, engine.requestHistory.size, "no request: ${engine.requestHistory.map { "${it.method.value} ${it.url}" }}")
            } finally {
                provider.close()
            }
        }
}
