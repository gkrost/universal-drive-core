package org.krost.unidrive.cli

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.RemoteVersion
import org.krost.unidrive.ScanContext
import org.krost.unidrive.VersionRestoreOutcome
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.PresencePolicy
import java.nio.file.Path
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #850: `versions.list` and `versions.restore`. An unsupported provider answers `unsupported` before anything else; a
 * restore runs the daemon's follow-up (the mount invalidation) only when it landed; the restore is presence-guarded.
 */
class VersionsRpcHandlerTest {
    private class Provider(
        val versioned: Boolean = true,
        val restoreAnswer: VersionRestoreOutcome = VersionRestoreOutcome.Restored("/Docs/a.txt"),
        val failure: Exception? = null,
        // The capability declared, the verbs left at the SPI's default answer.
        val spiDefault: Boolean = false,
    ) : CloudProvider {
        override val id = "fake"
        override val displayName = "Fake"
        override var isAuthenticated = true
        val calls = mutableListOf<String>()

        override fun capabilities(): Set<Capability> = if (versioned) setOf(Capability.RemoteVersions) else emptySet()

        override suspend fun listVersions(remotePath: String, remoteId: String?): CapabilityResult<List<RemoteVersion>> {
            calls += "list $remotePath $remoteId"
            failure?.let { throw it }
            if (spiDefault) return super.listVersions(remotePath, remoteId)
            return CapabilityResult.Success(
                listOf(
                    RemoteVersion("v3", Instant.ofEpochMilli(3000), 30, author = "Ada", current = true),
                    RemoteVersion("v1", null, null, archived = Instant.ofEpochMilli(1000)),
                ),
            )
        }

        override suspend fun restoreVersion(remotePath: String, versionId: String, remoteId: String?): CapabilityResult<VersionRestoreOutcome> {
            calls += "restore $remotePath $versionId $remoteId"
            failure?.let { throw it }
            if (spiDefault) return super.restoreVersion(remotePath, versionId, remoteId)
            return CapabilityResult.Success(restoreAnswer)
        }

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

    private val followed = mutableListOf<String?>()

    private fun handler(provider: CloudProvider) = VersionsRpcHandler(provider, afterRestore = { followed += it }, io = Dispatchers.Unconfined)

    @Test
    fun `versions list answers the versions newest first with null for what the provider does not report`() =
        runTest {
            val provider = Provider()
            assertEquals(
                """{"ok":true,"versions":[""" +
                    """{"id":"v3","current":true,"modified_ms":3000,"size_bytes":30,"author":"Ada","archived_ms":null},""" +
                    """{"id":"v1","current":false,"modified_ms":null,"size_bytes":null,"author":null,"archived_ms":1000}]}""",
                handler(provider).list("""{"verb":"versions.list","path":"/Docs/a.txt","id":"r1"}"""),
            )
            assertEquals(listOf("list /Docs/a.txt r1"), provider.calls)
        }

    @Test
    fun `an unsupported provider answers unsupported for both verbs before anything else`() =
        runTest {
            val undeclared = handler(Provider(versioned = false))
            for (body in listOf("""{"verb":"versions.list"}""", """{"verb":"versions.list","path":"/a.txt"}""")) {
                assertEquals("""{"ok":false,"error":"unsupported"}""", undeclared.list(body), body)
            }
            for (body in listOf("""{"verb":"versions.restore"}""", """{"verb":"versions.restore","path":"/a.txt","version_id":"v1"}""")) {
                assertEquals("""{"ok":false,"error":"unsupported"}""", undeclared.restore(body), body)
            }
            val spiDefault = handler(Provider(spiDefault = true))
            assertEquals("""{"ok":false,"error":"unsupported"}""", spiDefault.list("""{"verb":"versions.list","path":"/a.txt"}"""))
            assertEquals("""{"ok":false,"error":"unsupported"}""", spiDefault.restore("""{"verb":"versions.restore","path":"/a.txt","version_id":"v1"}"""))
            assertEquals(emptyList(), followed)
        }

    @Test
    fun `the request shapes are refused before the provider is asked`() =
        runTest {
            val provider = Provider()
            val h = handler(provider)
            assertEquals("""{"ok":false,"error":"missing_path"}""", h.list("""{"verb":"versions.list"}"""))
            assertEquals("""{"ok":false,"error":"missing_path"}""", h.list("""{"verb":"versions.list","path":7}"""))
            for (bad in listOf("a.txt", "/", "/a/../b", "//a")) {
                assertEquals("""{"ok":false,"error":"invalid_path"}""", h.list("""{"verb":"versions.list","path":"$bad"}"""), bad)
            }
            assertEquals("""{"ok":false,"error":"missing_id"}""", h.restore("""{"verb":"versions.restore","path":"/a.txt"}"""))
            assertEquals("""{"ok":false,"error":"missing_id"}""", h.restore("""{"verb":"versions.restore","path":"/a.txt","version_id":""}"""))
            assertEquals(emptyList(), provider.calls)
        }

    @Test
    fun `a restore answers restored and runs the follow-up with the path`() =
        runTest {
            val provider = Provider()
            assertEquals(
                """{"ok":true,"result":"restored","path":"/Docs/a.txt"}""",
                handler(provider).restore("""{"verb":"versions.restore","path":"/Docs/a.txt","version_id":"v1"}"""),
            )
            assertEquals(listOf("restore /Docs/a.txt v1 null"), provider.calls)
            assertEquals(listOf<String?>("/Docs/a.txt"), followed)
        }

    @Test
    fun `a restore that changed nothing is refused and runs no follow-up`() =
        runTest {
            val body = """{"verb":"versions.restore","path":"/a.txt","version_id":"v3"}"""
            assertEquals("""{"ok":false,"error":"already_current"}""", handler(Provider(restoreAnswer = VersionRestoreOutcome.AlreadyCurrent)).restore(body))
            assertEquals("""{"ok":false,"error":"not_a_version"}""", handler(Provider(restoreAnswer = VersionRestoreOutcome.NotAVersion)).restore(body))
            assertEquals(emptyList(), followed)
        }

    @Test
    fun `a missing file is not_found and a provider failure provider_error with the redacted message`() =
        runTest {
            val gone = Provider(failure = RemoteItemNotFoundException("gone"))
            assertEquals("""{"ok":false,"error":"not_found"}""", handler(gone).list("""{"verb":"versions.list","path":"/a.txt"}"""))
            val broken = Provider(failure = ProviderException("failed at https://example.org/x?token=SECRET"))
            val reply = handler(broken).restore("""{"verb":"versions.restore","path":"/a.txt","version_id":"v1"}""")
            assertTrue(reply.startsWith("""{"ok":false,"error":"provider_error","message":"""), reply)
            assertFalse("SECRET" in reply, reply)
            assertEquals(emptyList(), followed)
        }

    @Test
    fun `versions list is read class and versions restore is admin and presence-guarded`() {
        assertEquals(IpcAuth.VerbClass.READ, IpcAuth.classOf(VersionsRpcHandler.LIST))
        assertEquals(IpcAuth.VerbClass.ADMIN, IpcAuth.classOf(VersionsRpcHandler.RESTORE))
        assertTrue(VersionsRpcHandler.RESTORE in IpcAuth.PRESENCE_DESTRUCTIVE_VERBS)
        assertFalse(VersionsRpcHandler.LIST in IpcAuth.PRESENCE_DESTRUCTIVE_VERBS)
        assertTrue(PresencePolicy.DESTRUCTIVE.guards(VersionsRpcHandler.RESTORE))
        assertFalse(PresencePolicy.OFF.guards(VersionsRpcHandler.RESTORE))
    }
}
