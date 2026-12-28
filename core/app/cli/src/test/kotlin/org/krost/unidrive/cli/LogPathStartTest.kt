package org.krost.unidrive.cli

import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions
import picocli.CommandLine
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * The per-install log-path key (#1161) is made at the process starts. These tests go through the real start paths: the
 * one-shot commands' execution strategy (the seam `main` installs, with `-c` honoured), with a temporary config folder.
 * `LogPathTest` proves the helper once a key is given; nothing on main proves a start hands it one.
 */
class LogPathStartTest {
    // internal to :app:core, so spelled out here (a change to the name breaks this test on purpose).
    private val keyFile = "log-path.key"
    private lateinit var dir: Path
    private var savedTmpDirProperty: String? = null

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("log-path-start")
        // the start pins the sqlite folder in this test's scratch: save the property and put it back afterwards.
        savedTmpDirProperty = System.getProperty(SQLITE_TMPDIR_PROPERTY)
        System.clearProperty(SQLITE_TMPDIR_PROPERTY)
    }

    @AfterTest
    fun tearDown() {
        if (savedTmpDirProperty == null) System.clearProperty(SQLITE_TMPDIR_PROPERTY) else System.setProperty(SQLITE_TMPDIR_PROPERTY, savedTmpDirProperty!!)
        dir.toFile().deleteRecursively()
    }

    private fun oneShotStart(configDir: Path) {
        val main = Main()
        CommandLine(main).apply { executionStrategy = pinSqliteNativeDirStrategy(main) }.execute("-c", configDir.toString(), "--version")
    }

    private fun hashUnder(key: ByteArray, path: String): String {
        val mac = Mac.getInstance("HmacSHA256").apply { init(SecretKeySpec(key, "HmacSHA256")) }
        return mac.doFinal(path.toByteArray(Charsets.UTF_8)).joinToString("") { "%02x".format(it) }.take(12)
    }

    @Test
    fun `a start makes the install key owner only in the config folder`() {
        oneShotStart(dir)

        val key = dir.resolve(keyFile)
        assertTrue(Files.isRegularFile(key), "the start made no $keyFile in the config folder")
        if (Files.getFileStore(key).supportsFileAttributeView("posix")) {
            assertEquals(PosixFilePermissions.fromString("rw-------"), Files.getPosixFilePermissions(key))
        }
    }

    @Test
    fun `the hash of a path after a start is the hash under that key`() {
        oneShotStart(dir)

        val key = dir.resolve(keyFile)
        assertTrue(Files.isRegularFile(key), "the start made no $keyFile in the config folder")
        val stored = Files.readAllBytes(key)
        assertEquals(hashUnder(stored, "/Docs/report.pdf"), LogPath.of("/Docs/report.pdf"))
    }

    @Test
    fun `a second install gets its own key`() {
        oneShotStart(dir)
        val first = Files.readAllBytes(dir.resolve(keyFile))
        val firstHash = LogPath.of("/Docs/report.pdf")

        val second = TestScratch.directory("log-path-start-second")
        try {
            oneShotStart(second)
            val secondKey = second.resolve(keyFile)
            assertTrue(Files.isRegularFile(secondKey), "the second start made no $keyFile in its config folder")
            assertFalse(first.contentEquals(Files.readAllBytes(secondKey)), "a second install must get its own key")
            assertEquals(hashUnder(Files.readAllBytes(secondKey), "/Docs/report.pdf"), LogPath.of("/Docs/report.pdf"))
            assertTrue(firstHash != LogPath.of("/Docs/report.pdf"), "the second start must hash under its own key")
        } finally {
            second.toFile().deleteRecursively()
        }
    }

    @Test
    fun `a daemon start makes the install key`() = runBlocking {
        val tempDir = TestScratch.directory("log-path-daemon-start")
        val configFolder = TestScratch.directory("log-path-daemon-config")
        val socketPath = tempDir.resolve("daemon.sock")
        val runtime =
            DaemonRuntime(
                profileMode = ProfileMode.MOUNT,
                profileName = "logpath_key",
                lockFile = tempDir.resolve(".lock"),
                dbPath = tempDir.resolve("state.db"),
                syncRoot = tempDir,
                socketPath = socketPath,
                providerFactory = { StubProvider() },
                providerHasQuota = false,
                configDir = configFolder,
            )
        val daemonJob = launch { runtime.start() }
        try {
            awaitDaemonSocket(socketPath, daemonJob)
            val key = configFolder.resolve(keyFile)
            assertTrue(Files.isRegularFile(key), "the daemon start made no $keyFile in the config folder")
            assertFalse(Files.exists(tempDir.resolve(keyFile)), "the key does not live beside the lock, it lives in the config folder")
            assertEquals(hashUnder(Files.readAllBytes(key), "/Docs/report.pdf"), LogPath.of("/Docs/report.pdf"))
        } finally {
            runtime.close()
            daemonJob.join()
            runCatching { tempDir.toFile().deleteRecursively() }
            runCatching { configFolder.toFile().deleteRecursively() }
        }
    }
}

/** The always-authenticated provider the daemon starts against (the shape every daemon-driving test carries). */
private class StubProvider : CloudProvider {
    override val id: String = "stub"
    override val displayName: String = "Stub"
    override var isAuthenticated: Boolean = true

    override fun capabilities(): Set<Capability> = emptySet()

    override suspend fun authenticate() {}

    override suspend fun listChildren(path: String): List<CloudItem> = emptyList()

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

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((Int) -> Unit)?,
        scanContext: org.krost.unidrive.ScanContext?,
    ): DeltaPage = DeltaPage(items = emptyList(), cursor = "x", hasMore = false)

    override suspend fun quota(): QuotaInfo = QuotaInfo(total = 0L, used = 0L, remaining = 0L)
}
