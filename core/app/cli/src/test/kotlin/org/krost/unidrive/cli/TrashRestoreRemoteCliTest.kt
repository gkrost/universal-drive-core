package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.TrashItem
import org.krost.unidrive.TrashRestoreOutcome
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#664: `trash restore --remote <id|original path>` puts an item of the provider's own trash back in the
 * folder it was trashed from, behind the confirmation `purge --remote` asks for, and answers every refusal typed. The
 * provider is a fake behind `Main.createProvider`.
 */
class TrashRestoreRemoteCliTest {
    private lateinit var configDir: Path
    private lateinit var syncRoot: Path
    private val originalOut = System.out
    private val originalErr = System.err
    private lateinit var out: ByteArrayOutputStream

    @BeforeTest
    fun setUp() {
        configDir = TestScratch.directory("ud-trash-restore-cfg")
        syncRoot = TestScratch.directory("ud-trash-restore-local")
        val remoteRoot = TestScratch.directory("ud-trash-restore-remote")
        Files.writeString(
            configDir.resolve("config.toml"),
            """
            |[providers.localtest]
            |type = "localfs"
            |mode = "mount"
            |sync_root = "${syncRoot.toString().replace('\\', '/')}"
            |root_path = "${remoteRoot.toString().replace('\\', '/')}"
            """.trimMargin(),
        )
        out = ByteArrayOutputStream()
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(ByteArrayOutputStream(), true, Charsets.UTF_8))
    }

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        System.setErr(originalErr)
        for (dir in listOf(configDir, syncRoot)) runCatching { dir.toFile().deleteRecursively() }
    }

    /** A trash of [items]; the folder `/Docs` is live (id `docs`), every other path is not found. */
    private class RestoreProvider(
        val items: List<TrashItem>,
        val answer: TrashRestoreOutcome? = null,
        val restorable: Boolean = true,
        // OneDrive: restores by id and lists no trash (no RemoteTrash capability).
        val listsTrash: Boolean = true,
    ) : CloudProvider {
        var listed = 0
        override val id = "fake-trash"
        override val displayName = "Fake (trash restore test)"
        override var isAuthenticated = true
        val restored = mutableListOf<String>()

        override fun capabilities(): Set<Capability> =
            (if (listsTrash) setOf(Capability.RemoteTrash) else emptySet()) + (if (restorable) setOf(Capability.RemoteTrashRestore) else emptySet())

        override suspend fun authenticate() {}

        override suspend fun listTrash(): org.krost.unidrive.CapabilityResult<List<TrashItem>> = org.krost.unidrive.CapabilityResult.Success(items.also { listed++ })

        override suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome {
            restored += item.id
            return answer ?: TrashRestoreOutcome.Restored("/Docs/${item.name}")
        }

        override suspend fun getMetadata(path: String): CloudItem =
            if (path == "/Docs") CloudItem("docs", "Docs", "/Docs", 0, true, null, null, null, null) else throw RemoteItemNotFoundException("not found: $path")

        override suspend fun quota(): QuotaInfo = error("not used")
        override suspend fun listChildren(path: String): List<CloudItem> = error("not used")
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
        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage = error("not used")
    }

    private val inDocs = TrashItem(id = "uuid-a", isFolder = true, name = "Projects", originalParentId = "docs", originalParentLive = true)
    private val parentTrashed = TrashItem(id = "uuid-b", isFolder = false, name = "b.txt", originalParentId = "old", originalParentLive = false)

    private fun run(
        provider: CloudProvider,
        vararg args: String,
    ): Int =
        CommandLine(object : Main() {
            override fun createProvider(): CloudProvider = provider
        }).also { it.executionExceptionHandler = cliExecutionExceptionHandler }
            .execute("-c", configDir.toString(), "-p", "localtest", "trash", "restore", *args)

    private fun reply(): JsonObject = Json.parseToJsonElement(out.toString(Charsets.UTF_8).trim().lines().single()).jsonObject

    private fun JsonObject.str(key: String): String? = (this[key] as? JsonPrimitive)?.takeUnless { it is JsonNull }?.content

    @Test
    fun `restore --remote by id answers restored with the original path`() {
        val provider = RestoreProvider(listOf(inDocs))
        assertEquals(0, run(provider, "--remote", "uuid-a", "--yes", "--json"))
        assertEquals(mapOf("ok" to "true", "result" to "restored", "path" to "/Docs/Projects"), reply().mapValues { (k, _) -> reply().str(k) })
        assertEquals(listOf("uuid-a"), provider.restored)
    }

    @Test
    fun `restore --remote on a provider that lists no trash restores by the id alone`() {
        val provider = RestoreProvider(emptyList(), listsTrash = false, answer = TrashRestoreOutcome.Restored("/Docs/x.txt"))
        assertEquals(0, run(provider, "--remote", "graph-id-1", "--yes", "--json"))
        assertEquals("/Docs/x.txt", reply().str("path"))
        assertEquals(listOf("graph-id-1"), provider.restored)
        assertEquals(0, provider.listed, "there is no listing to read")
    }

    @Test
    fun `restore --remote by path on a provider that lists no trash names the id instead`() {
        val provider = RestoreProvider(emptyList(), listsTrash = false)
        assertEquals(1, run(provider, "--remote", "/Docs/x.txt", "--yes", "--json"))
        assertEquals("remote_trash_unsupported", reply().str("error"))
        assertTrue(provider.restored.isEmpty())
    }

    @Test
    fun `restore --remote on a provider that lists no trash answers the provider's refusal typed`() {
        val provider = RestoreProvider(emptyList(), listsTrash = false, answer = TrashRestoreOutcome.NotInTrash)
        assertEquals(1, run(provider, "--remote", "graph-id-1", "--yes", "--json"))
        assertEquals("not_in_trash", reply().str("error"))
    }

    @Test
    fun `restore --remote by original path finds the item trashed from that folder`() {
        val sameNameElsewhere = TrashItem(id = "uuid-z", isFolder = true, name = "Projects", originalParentId = "other", originalParentLive = true)
        val provider = RestoreProvider(listOf(sameNameElsewhere, inDocs))
        assertEquals(0, run(provider, "--remote", "/Docs/Projects", "--yes", "--json"))
        assertEquals(listOf("uuid-a"), provider.restored, "the item whose original folder is /Docs, not the namesake")
    }

    @Test
    fun `restore --remote whose parent is trashed is parent_gone and restores nothing`() {
        val provider = RestoreProvider(listOf(parentTrashed))
        assertEquals(1, run(provider, "--remote", "uuid-b", "--yes", "--json"))
        assertEquals("parent_gone", reply().str("error"))
        assertTrue(provider.restored.isEmpty(), "the engine refuses before the provider is asked")
    }

    @Test
    fun `restore --remote where the name is taken is name_taken`() {
        val provider = RestoreProvider(listOf(inDocs), answer = TrashRestoreOutcome.NameTaken)
        assertEquals(1, run(provider, "--remote", "uuid-a", "--yes", "--json"))
        assertEquals("name_taken", reply().str("error"))
    }

    @Test
    fun `restore --remote of an id not in the trash is not_in_trash`() {
        val provider = RestoreProvider(listOf(inDocs))
        assertEquals(1, run(provider, "--remote", "uuid-x", "--yes", "--json"))
        assertEquals("not_in_trash", reply().str("error"))
        assertTrue(provider.restored.isEmpty())
    }

    @Test
    fun `missing_original_folder_is_still_refused`() {
        val provider = RestoreProvider(listOf(inDocs))
        assertEquals(1, run(provider, "--remote", "/Gone/Projects", "--yes", "--json"))
        assertEquals("not_in_trash", reply().str("error"))
        assertTrue(provider.restored.isEmpty())
    }

    @Test
    fun `metadata_lookup_that_requires_sign_in_is_not_reported_as_not_in_trash`() {
        val trash = RestoreProvider(listOf(inDocs))
        val provider = object : CloudProvider by trash {
            override suspend fun getMetadata(path: String): CloudItem = throw AuthenticationException("sign in")
        }
        assertEquals(1, run(provider, "--remote", "/Docs/Projects", "--yes", "--json"))
        assertEquals("auth_required", reply().str("error"))
        assertTrue(trash.restored.isEmpty())
    }

    @Test
    fun `provider_failure_during_folder_lookup_is_not_reported_as_not_in_trash`() {
        val trash = RestoreProvider(listOf(inDocs))
        val provider = object : CloudProvider by trash {
            override suspend fun getMetadata(path: String): CloudItem = throw ProviderException("HTTP 503", httpStatus = 503)
        }
        assertEquals(1, run(provider, "--remote", "/Docs/Projects", "--yes", "--json"))
        assertEquals("remote_trash_failed", reply().str("error"))
        assertTrue(trash.restored.isEmpty())
    }

    @Test
    fun `provider_that_cannot_restore_is_refused_before_listing_or_prompting`() {
        for (args in listOf(arrayOf("uuid-x"), arrayOf("/Docs/Projects"), arrayOf("uuid-a"))) {
            out.reset()
            val trash = RestoreProvider(if (args[0] == "uuid-x") emptyList() else listOf(inDocs), restorable = false)
            var prompts = 0
            val cli = CommandLine(object : Main() {
                override fun createProvider(): CloudProvider = trash
            }).also { it.executionExceptionHandler = cliExecutionExceptionHandler }
            cli.subcommands.getValue("trash").subcommands.getValue("restore").getCommand<TrashRestoreCommand>().console = { { prompts++; true } }
            // No --yes: a restorable provider would list, resolve and ask (console) or report confirmation_required (--json).
            val base = arrayOf("-c", configDir.toString(), "-p", "localtest", "trash", "restore", "--remote", *args)
            assertEquals(1, cli.execute(*base))
            assertEquals(1, cli.execute(*base, "--json"))
            assertEquals("remote_trash_restore_unsupported", reply().str("error"), args.toList().toString())
            assertEquals(0, trash.listed, "the trash is not listed")
            assertEquals(0, prompts)
            assertTrue(trash.restored.isEmpty())
        }
    }

    @Test
    fun `restore --remote on a provider that cannot restore is remote_trash_restore_unsupported`() {
        val provider = RestoreProvider(listOf(inDocs), restorable = false)
        assertEquals(1, run(provider, "--remote", "uuid-a", "--yes", "--json"))
        assertEquals("remote_trash_restore_unsupported", reply().str("error"))
        assertTrue(provider.restored.isEmpty())
    }

    @Test
    fun `restore --remote --json without --yes is confirmation_required and restores nothing`() {
        val provider = RestoreProvider(listOf(inDocs))
        assertEquals(1, run(provider, "--remote", "uuid-a", "--json"))
        assertEquals("confirmation_required", reply().str("error"))
        assertTrue(provider.restored.isEmpty())
    }

    @Test
    fun `restore --json without --remote is a usage error`() {
        assertEquals(2, run(RestoreProvider(emptyList()), "a.txt", "--json"))
    }

    @Test
    fun `restore --remote --yes prints the restored path`() {
        assertEquals(0, run(RestoreProvider(listOf(inDocs)), "--remote", "uuid-a", "--yes"))
        assertEquals("Restored: /Docs/Projects", out.toString(Charsets.UTF_8).trim())
    }
}
