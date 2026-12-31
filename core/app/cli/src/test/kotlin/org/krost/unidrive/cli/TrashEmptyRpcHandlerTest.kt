package org.krost.unidrive.cli

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.ScanContext
import org.krost.unidrive.TrashEmptyOutcome
import org.krost.unidrive.TrashItem
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.PresencePolicy
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * The `trash.empty` verb (presence-destructive-verbs-design.md section 3.2): it empties the provider's whole trash with one
 * provider call and answers the words of `trash purge --remote --all --json`; a refusal deletes nothing and runs no
 * follow-up. The presence gate in front of it is IpcAuth's (the verb is ADMIN class and presence-destructive).
 */
class TrashEmptyRpcHandlerTest {
    private class Provider(
        val items: List<TrashItem>,
        val answer: TrashEmptyOutcome = TrashEmptyOutcome.Completed,
        val hasTrash: Boolean = true,
        val failure: Exception? = null,
        // The capability declared, the verbs left at the SPI's default answer (Unsupported).
        val spiDefault: Boolean = false,
    ) : CloudProvider {
        override val id = "fake"
        override val displayName = "Fake"
        override var isAuthenticated = true
        var emptied = 0
        var listed = 0

        override fun capabilities(): Set<Capability> = if (hasTrash) setOf(Capability.RemoteTrash) else emptySet()

        override suspend fun listTrash(): CapabilityResult<List<TrashItem>> {
            listed++
            return if (spiDefault) super.listTrash() else CapabilityResult.Success(items)
        }

        override suspend fun emptyTrash(): CapabilityResult<TrashEmptyOutcome> {
            failure?.let { throw it }
            if (spiDefault) return super.emptyTrash()
            emptied++
            return CapabilityResult.Success(answer)
        }

        override suspend fun purgeTrash(items: List<TrashItem>): CapabilityResult<org.krost.unidrive.TrashPurgeOutcome> =
            error("trash.empty never purges selected items")

        override suspend fun authenticate() {}
        override suspend fun quota(): org.krost.unidrive.QuotaInfo = error("not used")
        override suspend fun listChildren(path: String): List<CloudItem> = error("not used")
        override suspend fun getMetadata(path: String): CloudItem = error("not used")
        override suspend fun download(remotePath: String, destination: Path): Long = error("not used")
        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")
        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("not used")
        override suspend fun createFolder(path: String): CloudItem = error("not used")
        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")
        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: ScanContext?): DeltaPage = error("not used")
    }

    private val two =
        listOf(
            TrashItem(id = "a", isFolder = false, name = "a.txt"),
            TrashItem(id = "b", isFolder = true, name = "Old"),
        )

    // 30 bytes in the files: a folder's size and an unknown one add nothing.
    private val sized =
        listOf(
            TrashItem(id = "a", isFolder = false, name = "a.txt", sizeBytes = 30),
            TrashItem(id = "b", isFolder = true, name = "Old", sizeBytes = 999),
            TrashItem(id = "c", isFolder = false, name = "c.txt", sizeBytes = null),
        )

    private var followUps = 0

    private fun handler(provider: CloudProvider) = TrashEmptyRpcHandler(provider, afterEmpty = { followUps++ }, io = Dispatchers.Unconfined)

    @Test
    fun `an empty answers emptied with the count at listing time and runs the follow-up`() =
        runTest {
            val provider = Provider(two)
            assertEquals("""{"ok":true,"result":"emptied","count":2}""", handler(provider).handle("""{"verb":"trash.empty"}"""))
            assertEquals(1, provider.emptied, "one provider call empties the trash")
            assertEquals(1, followUps, "a completed empty refreshes the quota")
        }

    @Test
    fun `a provider that only enqueues the deletion answers queued and runs no follow-up`() =
        runTest {
            val provider = Provider(two, answer = TrashEmptyOutcome.Queued)
            assertEquals("""{"ok":true,"result":"queued","count":2}""", handler(provider).handle("""{"verb":"trash.empty","expected_count":2}"""))
            assertEquals(1, provider.emptied)
            assertEquals(0, followUps, "the quota follows only when the provider finishes")
        }

    @Test
    fun `an empty trash answers emptied with count 0`() =
        runTest {
            assertEquals("""{"ok":true,"result":"emptied","count":0}""", handler(Provider(emptyList())).handle("""{"verb":"trash.empty","expected_count":0}"""))
        }

    @Test
    fun `trash_empty_refuses_changed_count_before_provider_call`() =
        runTest {
            val provider = Provider(two)
            for (expected in listOf(1, 3)) {
                assertEquals(
                    """{"ok":false,"error":"trash_changed","count":2}""",
                    handler(provider).handle("""{"verb":"trash.empty","expected_count":$expected}"""),
                    "expected $expected",
                )
            }
            assertEquals(0, provider.emptied, "nothing is deleted when the count moved")
            assertEquals(0, followUps)
        }

    @Test
    fun `a malformed expected_count is refused before the trash is read`() =
        runTest {
            val provider = Provider(two)
            for (bad in listOf("\"2\"", "-1", "1.5", "true", "[2]", "{}", "99999999999")) {
                assertEquals(
                    """{"ok":false,"error":"invalid_expected_count"}""",
                    handler(provider).handle("""{"verb":"trash.empty","expected_count":$bad}"""),
                    bad,
                )
            }
            assertEquals(0, provider.listed)
            assertEquals(0, provider.emptied)
        }

    @Test
    fun `trash_empty_refuses_changed_bytes_at_the_same_count_before_provider_call`() =
        runTest {
            val provider = Provider(sized)
            for (request in listOf(""""expected_count":3,"expected_bytes":29""", """"expected_bytes":31""", """"expected_count":2,"expected_bytes":30""")) {
                assertEquals(
                    """{"ok":false,"error":"trash_changed","count":3,"file_bytes":30}""",
                    handler(provider).handle("""{"verb":"trash.empty",$request}"""),
                    request,
                )
            }
            assertEquals(0, provider.emptied, "nothing is deleted when the size moved")
            assertEquals(0, followUps)
        }

    @Test
    fun `the expected bytes of an unchanged trash with folders and unknown sizes empty it`() =
        runTest {
            val provider = Provider(sized)
            assertEquals(
                """{"ok":true,"result":"emptied","count":3}""",
                handler(provider).handle("""{"verb":"trash.empty","expected_count":3,"expected_bytes":30}"""),
            )
            assertEquals(1, provider.emptied)
        }

    @Test
    fun `a caller that sends no expected_bytes gets a trash_changed without file_bytes`() =
        runTest {
            for (request in listOf(""""expected_count":2""", """"expected_count":2,"expected_bytes":null""")) {
                assertEquals("""{"ok":false,"error":"trash_changed","count":3}""", handler(Provider(sized)).handle("""{"verb":"trash.empty",$request}"""), request)
            }
        }

    @Test
    fun `a malformed expected_bytes is refused before the trash is read`() =
        runTest {
            val provider = Provider(sized)
            for (bad in listOf("\"30\"", "-1", "1.5", "true", "[30]", "{}", "99999999999999999999")) {
                assertEquals(
                    """{"ok":false,"error":"invalid_expected_bytes"}""",
                    handler(provider).handle("""{"verb":"trash.empty","expected_count":3,"expected_bytes":$bad}"""),
                    bad,
                )
            }
            assertEquals(0, provider.listed)
            assertEquals(0, provider.emptied)
        }

    @Test
    fun `a null expected_count is the same as none`() =
        runTest {
            assertEquals("""{"ok":true,"result":"emptied","count":2}""", handler(Provider(two)).handle("""{"verb":"trash.empty","expected_count":null}"""))
        }

    @Test
    fun `a provider without a trash of its own is unsupported before anything else`() =
        runTest {
            val provider = Provider(two, hasTrash = false)
            for (request in listOf("""{"verb":"trash.empty"}""", """{"verb":"trash.empty","expected_count":"x"}""")) {
                assertEquals("""{"ok":false,"error":"unsupported"}""", handler(provider).handle(request), request)
            }
            assertEquals(0, provider.listed)
            assertEquals(0, provider.emptied)
        }

    @Test
    fun `a provider failure is provider_error with the redacted message and no follow-up`() =
        runTest {
            val provider = Provider(two, failure = ProviderException("empty failed at https://example.org/x?token=SECRET"))
            val reply = handler(provider).handle("""{"verb":"trash.empty"}""")
            assertTrue(reply.startsWith("""{"ok":false,"error":"provider_error","message":"""), reply)
            assertFalse("SECRET" in reply, reply)
            assertEquals(0, followUps)
        }

    @Test
    fun `trash_empty_maps_the_spi_default_refusal_to_unsupported`() =
        runTest {
            val provider = Provider(two, spiDefault = true)
            assertEquals("""{"ok":false,"error":"unsupported"}""", handler(provider).handle("""{"verb":"trash.empty"}"""))
            assertEquals(0, provider.emptied)
            assertEquals(0, followUps)
        }

    // #1519: the SPI answers Unsupported instead of throwing; the wire keeps the token it had (`unsupported`).
    @Test
    fun `trash empty on a provider without trash refuses with the same token and exit code as before`() =
        runTest {
            for (provider in listOf(Provider(two, hasTrash = false), Provider(two, spiDefault = true))) {
                for (request in listOf("""{"verb":"trash.empty"}""", """{"verb":"trash.empty","expected_count":2}""")) {
                    assertEquals("""{"ok":false,"error":"unsupported"}""", handler(provider).handle(request), request)
                }
                assertEquals(0, provider.emptied, "nothing was emptied")
            }
            assertEquals(0, followUps)
        }

    @Test
    fun `the verb is admin class and needs a presence proof exactly when the policy is not off`() {
        assertEquals(IpcAuth.VerbClass.ADMIN, IpcAuth.classOf(TrashEmptyRpcHandler.VERB))
        assertTrue(TrashEmptyRpcHandler.VERB in IpcAuth.PRESENCE_DESTRUCTIVE_VERBS)
        assertFalse(PresencePolicy.OFF.guards(TrashEmptyRpcHandler.VERB), "require_presence off: no proof, no prompt")
        assertTrue(PresencePolicy.DESTRUCTIVE.guards(TrashEmptyRpcHandler.VERB))
        assertTrue(PresencePolicy.ADMIN.guards(TrashEmptyRpcHandler.VERB))
    }
}
