package org.krost.unidrive.cli

import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.CredentialProof
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.testing.TestScratch
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import picocli.CommandLine

/**
 * #1319: plain `unidrive quota` itself, against a running daemon — the command asks it for a fresh read
 * (`quota.refresh`), so the daemon fetches the account's quota for this command and the freed space shows at once.
 * Pins the wiring in [QuotaCommand.run]; the decision's own invariants live in [QuotaCommandDaemonFreshTest].
 */
class QuotaCommandRunFreshTest {
    /** The daemon's provider: its `quota()` records the fetches the command causes. */
    private class Provider : CloudProvider {
        override val id = "stub"
        override val displayName = "Stub"
        override var isAuthenticated = true
        val quotaCalls = CopyOnWriteArrayList<Int>()

        override fun capabilities(): Set<Capability> = emptySet()
        override suspend fun checkCredentials(): CredentialProof = CredentialProof("Stub")
        override suspend fun quota(): QuotaInfo {
            quotaCalls += 1
            return QuotaInfo(total = 100L, used = 10L, remaining = 90L)
        }
        override suspend fun authenticate() {}
        override suspend fun listChildren(path: String) = emptyList<CloudItem>()
        override suspend fun getMetadata(path: String): CloudItem = error("not used")
        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("not used")
        override suspend fun deleteById(remoteId: String, remotePath: String) = delete(remotePath)
        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")
        override suspend fun download(remotePath: String, destination: Path): Long = error("not used")
        override suspend fun createFolder(path: String): CloudItem = error("not used")
        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")
        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: ScanContext?): DeltaPage =
            DeltaPage(items = emptyList(), cursor = "c1", hasMore = false)
    }

    @Test
    fun quota_fetches_the_account_quota_through_the_running_daemon() {
        val provider = Provider()
        runBlocking {
            val configDir = TestScratch.directory("quota-run-fresh")
            val profile = "quota-run-fresh"
            val profileDir = configDir.resolve(profile)
            Files.createDirectories(profileDir)
            Files.writeString(
                configDir.resolve("config.toml"),
                """
                [providers.$profile]
                type = "localfs"
                mode = "mount"
                sync_root = "${profileDir.toString().replace('\\', '/')}"
                root_path = "${profileDir.toString().replace('\\', '/')}"
                """.trimIndent(),
            )
            val runtime =
                DaemonRuntime(
                    profileMode = ProfileMode.MOUNT,
                    profileName = profile,
                    lockFile = profileDir.resolve(".lock"),
                    dbPath = profileDir.resolve("state.db"),
                    syncRoot = profileDir,
                    socketPath = IpcServer.defaultSocketPath(profile),
                    providerFactory = { provider },
                    quotaRefreshMs = 15 * 60_000L,
                    providerHasQuota = true,
                )
            val daemonJob = launch { runtime.start() }
            val out = ByteArrayOutputStream()
            val err = ByteArrayOutputStream()
            val originalOut = System.out
            val originalErr = System.err
            try {
                awaitDaemonSocket(IpcServer.defaultSocketPath(profile), daemonJob)
                System.setOut(PrintStream(out, true, Charsets.UTF_8))
                System.setErr(PrintStream(err, true, Charsets.UTF_8))
                val exit = CommandLine(Main()).execute("-c", configDir.toString(), "quota")
                System.out.flush()
                System.err.flush()
                assertEquals(0, exit, "the command ran: out=${out.toString(Charsets.UTF_8)} err=${err.toString(Charsets.UTF_8)}")
                assertEquals(1, provider.quotaCalls.size, "the daemon fetched the quota for this command (quota.refresh)")
                val text = out.toString(Charsets.UTF_8)
                assertTrue(text.startsWith("Storage Quota ("), text)
                assertTrue("Used:      ${CliProgressReporter.formatSize(10)}" in text, text)
                assertFalse("cached" in text, "a fresh reading is not labelled cached")
                assertEquals("", err.toString(Charsets.UTF_8))
            } finally {
                System.setOut(originalOut)
                System.setErr(originalErr)
                runtime.close()
                daemonJob.join()
                runCatching { configDir.toFile().deleteRecursively() }
            }
        }
    }
}
