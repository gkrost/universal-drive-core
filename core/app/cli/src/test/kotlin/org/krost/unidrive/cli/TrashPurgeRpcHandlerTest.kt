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
import org.krost.unidrive.TrashItem
import org.krost.unidrive.TrashPurgeOutcome
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.PresencePolicy
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * The `trash.purge` verb: it purges exactly the named items of the provider's trash, after checking each against a fresh
 * listing; any id the trash does not hold refuses the whole request and nothing is purged. The words are those of
 * `trash purge --remote --id ... --json`.
 */
class TrashPurgeRpcHandlerTest {
    private class Provider(
        val items: List<TrashItem>,
        val hasTrash: Boolean = true,
        val refusal: Exception? = null,
        // The ids still in the trash when the provider looks again right before the delete; null: every listed one is.
        val stillTrashed: Set<String>? = null,
        // The capability declared, the verbs left at the SPI's default answer (Unsupported).
        val spiDefault: Boolean = false,
    ) : CloudProvider {
        override val id = "fake"
        override val displayName = "Fake"
        override var isAuthenticated = true
        val purged = mutableListOf<List<TrashItem>>()
        var listed = 0

        override fun capabilities(): Set<Capability> = if (hasTrash) setOf(Capability.RemoteTrash) else emptySet()

        override suspend fun listTrash(): CapabilityResult<List<TrashItem>> {
            listed++
            return CapabilityResult.Success(items)
        }

        override suspend fun purgeTrash(items: List<TrashItem>): CapabilityResult<TrashPurgeOutcome> {
            refusal?.let { throw it }
            if (spiDefault) return super.purgeTrash(items)
            val (present, gone) = items.partition { stillTrashed?.contains(it.id) ?: true }
            purged += items
            return CapabilityResult.Success(TrashPurgeOutcome(present, gone))
        }

        override suspend fun emptyTrash(): CapabilityResult<org.krost.unidrive.TrashEmptyOutcome> = error("trash.purge never empties the whole trash")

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

    private val a = TrashItem(id = "a", isFolder = false, name = "a.txt")
    private val b = TrashItem(id = "b", isFolder = true, name = "Old")
    private val c = TrashItem(id = "c", isFolder = false, name = "c.txt")

    private var followUps = 0

    private fun handler(provider: CloudProvider) = TrashPurgeRpcHandler(provider, afterPurge = { followUps++ }, io = Dispatchers.Unconfined)

    @Test
    fun `a purge hands the provider exactly the selected items and answers purged with the count`() =
        runTest {
            val provider = Provider(listOf(a, b, c))
            assertEquals("""{"ok":true,"result":"purged","count":2,"skipped":0}""", handler(provider).handle("""{"verb":"trash.purge","ids":["c","a"]}"""))
            assertEquals(listOf(listOf(c, a)), provider.purged, "one provider call with exactly the named items, in request order")
            assertEquals(1, followUps, "a purge refreshes the quota")
        }

    @Test
    fun `a repeated id is purged once`() =
        runTest {
            val provider = Provider(listOf(a, b))
            assertEquals("""{"ok":true,"result":"purged","count":1,"skipped":0}""", handler(provider).handle("""{"verb":"trash.purge","ids":["a","a"]}"""))
            assertEquals(listOf(listOf(a)), provider.purged)
        }

    @Test
    fun `an id the trash does not hold refuses the whole request and nothing is purged`() =
        runTest {
            val provider = Provider(listOf(a, b))
            assertEquals(
                """{"ok":false,"error":"not_in_trash","ids":["nope","gone"]}""",
                handler(provider).handle("""{"verb":"trash.purge","ids":["a","nope","gone"]}"""),
            )
            assertTrue(provider.purged.isEmpty(), "the known id is not purged either")
            assertEquals(0, followUps)
        }

    @Test
    fun `an id the listing reports twice is not_in_trash, as on the CLI`() =
        runTest {
            val provider = Provider(listOf(a, a.copy(name = "a again")))
            assertEquals("""{"ok":false,"error":"not_in_trash","ids":["a"]}""", handler(provider).handle("""{"verb":"trash.purge","ids":["a"]}"""))
            assertTrue(provider.purged.isEmpty())
        }

    @Test
    fun `absent or empty ids are missing_ids before the trash is read`() =
        runTest {
            val provider = Provider(listOf(a))
            for (request in listOf("""{"verb":"trash.purge"}""", """{"verb":"trash.purge","ids":[]}""", """{"verb":"trash.purge","ids":"a"}""", """{"verb":"trash.purge","ids":null}""", "not json")) {
                assertEquals("""{"ok":false,"error":"missing_ids"}""", handler(provider).handle(request), request)
            }
            assertEquals(0, provider.listed)
            assertTrue(provider.purged.isEmpty())
        }

    @Test
    fun `a member that is not a non-empty string is invalid_ids`() =
        runTest {
            val provider = Provider(listOf(a))
            for (bad in listOf("""["a",7]""", """["a",""]""", """[null]""", """[["a"]]""")) {
                assertEquals("""{"ok":false,"error":"invalid_ids"}""", handler(provider).handle("""{"verb":"trash.purge","ids":$bad}"""), bad)
            }
            assertEquals(0, provider.listed)
            assertTrue(provider.purged.isEmpty())
        }

    @Test
    fun `a provider without a trash of its own is unsupported before anything else`() =
        runTest {
            val provider = Provider(listOf(a), hasTrash = false)
            for (request in listOf("""{"verb":"trash.purge","ids":["a"]}""", """{"verb":"trash.purge"}""")) {
                assertEquals("""{"ok":false,"error":"unsupported"}""", handler(provider).handle(request), request)
            }
            assertEquals(0, provider.listed)
        }

    @Test
    fun `a provider that refuses the selective purge answers provider_error with its reason and no follow-up`() =
        runTest {
            val provider = Provider(listOf(a), refusal = ProviderException("selective purge is refused: see https://example.org/x?token=SECRET"))
            val reply = handler(provider).handle("""{"verb":"trash.purge","ids":["a"]}""")
            assertTrue(reply.startsWith("""{"ok":false,"error":"provider_error","message":"selective purge is refused"""), reply)
            assertFalse("SECRET" in reply, reply)
            assertEquals(0, followUps)
        }

    @Test
    fun `trash_purge_counts_what_the_provider_purged_and_names_the_skipped`() =
        runTest {
            val provider = Provider(listOf(a, b, c), stillTrashed = setOf("a"))
            assertEquals(
                """{"ok":true,"result":"purged","count":1,"skipped":1}""",
                handler(provider).handle("""{"verb":"trash.purge","ids":["c","a"]}"""),
                "c was restored since the listing: the provider left it alone",
            )
            assertEquals(1, followUps, "something was purged: the quota is refreshed")
        }

    @Test
    fun `trash_purge_runs_no_quota_refresh_when_every_item_was_skipped`() =
        runTest {
            val provider = Provider(listOf(a, c), stillTrashed = emptySet())
            assertEquals("""{"ok":true,"result":"purged","count":0,"skipped":2}""", handler(provider).handle("""{"verb":"trash.purge","ids":["a","c"]}"""))
            assertEquals(0, followUps, "nothing was purged: the quota has not moved")
        }

    @Test
    fun `trash_purge_maps_the_spi_default_refusal_to_unsupported`() =
        runTest {
            val provider = Provider(listOf(a), spiDefault = true)
            assertEquals("""{"ok":false,"error":"unsupported"}""", handler(provider).handle("""{"verb":"trash.purge","ids":["a"]}"""))
            assertEquals(emptyList(), provider.purged, "nothing was purged")
            assertEquals(0, followUps)
        }

    @Test
    fun `trash_purge_is_admin_class_and_needs_a_presence_proof_exactly_when_the_policy_is_not_off`() {
        assertEquals(IpcAuth.VerbClass.ADMIN, IpcAuth.classOf(TrashPurgeRpcHandler.VERB))
        assertTrue(TrashPurgeRpcHandler.VERB in IpcAuth.PRESENCE_DESTRUCTIVE_VERBS)
        assertFalse(PresencePolicy.OFF.guards(TrashPurgeRpcHandler.VERB), "require_presence off: no proof, no prompt")
        assertTrue(PresencePolicy.DESTRUCTIVE.guards(TrashPurgeRpcHandler.VERB))
        assertTrue(PresencePolicy.ADMIN.guards(TrashPurgeRpcHandler.VERB))
    }
}
