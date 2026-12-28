package org.krost.unidrive.cli

import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.RemoteVersion
import org.krost.unidrive.ScanContext
import org.krost.unidrive.VersionPruneOutcome
import org.krost.unidrive.VersionRestoreOutcome
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/** #850: `versions list|restore --remote` and `versions prune`, a dry run unless `--apply`, against a fake provider. */
class RemoteVersionsCliTest {
    private lateinit var configDir: Path
    private lateinit var remoteRoot: Path
    private lateinit var syncRoot: Path
    private val originalOut = System.out
    private val originalErr = System.err
    private lateinit var out: ByteArrayOutputStream
    private lateinit var err: ByteArrayOutputStream

    @BeforeTest
    fun setUp() {
        configDir = TestScratch.directory("ud-versions-cfg")
        remoteRoot = TestScratch.directory("ud-versions-remote")
        syncRoot = TestScratch.directory("ud-versions-local")
        Files.writeString(
            configDir.resolve("config.toml"),
            """
            |[providers.localtest]
            |type = "localfs"
            |mode = "mount"
            |sync_root = "${toml(syncRoot)}"
            |root_path = "${toml(remoteRoot)}"
            """.trimMargin(),
        )
        out = ByteArrayOutputStream()
        err = ByteArrayOutputStream()
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(err, true, Charsets.UTF_8))
    }

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        System.setErr(originalErr)
        for (dir in listOf(configDir, remoteRoot, syncRoot)) runCatching { dir.toFile().deleteRecursively() }
    }

    private fun toml(p: Path) = p.toString().replace('\\', '/')

    private val now = Instant.now()

    private class Versions(
        val list: List<RemoteVersion>,
    ) : CloudProvider {
        override val id = "fake-versions"
        override val displayName = "Fake (versions)"
        override var isAuthenticated = true
        val pruned = mutableListOf<List<String>>()
        val restored = mutableListOf<String>()
        var failPruneOf: String? = null

        override fun capabilities(): Set<Capability> = setOf(Capability.RemoteVersions, Capability.RemoteVersionsPrune)

        override suspend fun listVersions(remotePath: String, remoteId: String?) = CapabilityResult.Success(list)

        override suspend fun restoreVersion(remotePath: String, versionId: String, remoteId: String?): CapabilityResult<VersionRestoreOutcome> {
            restored += versionId
            return CapabilityResult.Success(
                when {
                    list.first().id == versionId -> VersionRestoreOutcome.AlreadyCurrent
                    list.none { it.id == versionId } -> VersionRestoreOutcome.NotAVersion
                    else -> VersionRestoreOutcome.Restored(remotePath)
                },
            )
        }

        override suspend fun pruneVersions(remotePath: String, versions: List<RemoteVersion>, remoteId: String?): CapabilityResult<VersionPruneOutcome> {
            failPruneOf?.let { bad ->
                val at = versions.indexOfFirst { it.id == bad }
                pruned += versions.take(at).map { it.id }
                throw org.krost.unidrive.VersionPruneException(versions.take(at), versions[at], versions.drop(at + 1), emptyList(), RuntimeException("boom"))
            }
            pruned += versions.map { it.id }
            return CapabilityResult.Success(VersionPruneOutcome(versions, emptyList()))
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

    private fun version(
        id: String,
        daysAgo: Long,
        current: Boolean = false,
    ) = RemoteVersion(id, modified = now.minus(Duration.ofDays(daysAgo)), size = 10, current = current, archived = if (current) null else now.minus(Duration.ofDays(daysAgo)))

    private val sample = listOf(version("cur", 0, current = true), version("v1", 1), version("v5", 5), version("v50", 50))

    private fun run(
        provider: CloudProvider?,
        vararg args: String,
    ): Int {
        val main =
            if (provider == null) {
                Main()
            } else {
                object : Main() {
                    override fun createProvider(): CloudProvider = provider
                }
            }
        return CommandLine(main)
            .also { it.executionExceptionHandler = cliExecutionExceptionHandler }
            .execute("-c", configDir.toString(), "-p", "localtest", "versions", *args)
    }

    private fun stdout() = out.toString(Charsets.UTF_8)

    private fun stderr() = err.toString(Charsets.UTF_8)

    @Test
    fun `list --remote prints every version with the current one marked`() {
        assertEquals(0, run(Versions(sample), "list", "--remote", "/a.txt"))
        val text = stdout()
        assertTrue(Regex("""(?m)^current\s.*\scur$""").containsMatchIn(text), text)
        assertTrue("4 version(s) of /a.txt" in text, text)
    }

    @Test
    fun `prune is a dry run by default and moves nothing`() {
        val provider = Versions(sample)
        assertEquals(0, run(provider, "prune", "/a.txt", "--keep", "1"))
        assertEquals(emptyList(), provider.pruned, "a dry run sends no prune")
        val text = stdout()
        assertTrue("would prune" in text && "v5" in text && "v50" in text && "dry run" in text, text)
        assertTrue(Regex("""would prune .* v1$""", RegexOption.MULTILINE).find(text) == null, "the newest older version is kept: $text")
    }

    @Test
    fun `prune --apply --yes moves the selected versions and never the current one`() {
        val provider = Versions(sample)
        assertEquals(0, run(provider, "prune", "/a.txt", "--older-than", "30", "--apply", "--yes"))
        assertEquals(listOf(listOf("v50")), provider.pruned)
        assertTrue("Moved 1 version(s) to the provider's trash." in stdout(), stdout())
    }

    @Test
    fun `prune --apply lists the selection as selected, and as pruned only after the provider did it`() {
        val provider = Versions(sample)
        assertEquals(0, run(provider, "prune", "/a.txt", "--keep", "1", "--apply", "--yes"))
        val text = stdout()
        assertTrue(Regex("""(?m)^selected\s.*\sv50$""").containsMatchIn(text), text)
        assertTrue(Regex("""(?m)^pruned\s+v50$""").containsMatchIn(text), text)
    }

    @Test
    fun `a prune failing on the second of three reports one pruned, one failed and one not attempted`() {
        val three = sample + RemoteVersion("v9", now.minus(Duration.ofDays(900)), 1L, archived = now.minus(Duration.ofDays(900)))
        val provider = Versions(three).also { it.failPruneOf = "v50" }
        assertNotEquals(0, run(provider, "prune", "/a.txt", "--keep", "1", "--apply", "--yes"))
        val text = stdout()
        val done = Regex("""(?m)^(pruned|FAILED|not attempted)\s+(\S+)$""").findAll(text).map { it.groupValues[1] to it.groupValues[2] }.toList()
        assertEquals(listOf("pruned" to "v5", "FAILED" to "v50", "not attempted" to "v9"), done, text)
        assertTrue("then v50 failed" in stderr() && "1 were not attempted" in stderr(), stderr())
    }

    @Test
    fun `prune without a selection is a usage error`() {
        assertEquals(2, run(Versions(sample), "prune", "/a.txt"))
        assertTrue("--keep" in stderr(), stderr())
    }

    @Test
    fun `restore --remote --yes restores the version`() {
        val provider = Versions(sample)
        assertEquals(0, run(provider, "restore", "--remote", "--yes", "/a.txt", "v5"))
        assertEquals(listOf("v5"), provider.restored)
        assertTrue("Restored version v5 of /a.txt." in stdout(), stdout())
    }

    @Test
    fun `restore --remote of the current version is refused`() {
        assertNotEquals(0, run(Versions(sample), "restore", "--remote", "--yes", "/a.txt", "cur"))
        assertTrue("already_current" in stderr() || "holds now" in stderr(), stderr())
    }

    @Test
    fun `a provider without versions is remote_versions_unsupported`() {
        // The real localfs provider: it declares no RemoteVersions.
        assertNotEquals(0, run(null, "list", "--remote", "/a.txt"))
        assertNotEquals(0, run(null, "prune", "/a.txt", "--keep", "1"))
        assertTrue("keeps no versions" in stderr(), stderr())
    }
}
