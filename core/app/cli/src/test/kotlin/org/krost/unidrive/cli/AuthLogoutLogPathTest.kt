package org.krost.unidrive.cli

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.TokenRevocation
import org.krost.unidrive.auth.CredentialProtectionException
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.PendingUploads
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 (S7, `cli` group, review of #1420): the two `auth.logout` WARN lines name the profile folder only as its
 * `LogPath` hash. The exception's message is not name-free by construction, so at WARN only its simple name stands
 * (D2); the clear profile folder and the full message stay on the DEBUG line beside each WARN.
 */
class AuthLogoutLogPathTest {
    private lateinit var dir: Path
    private lateinit var db: StateDatabase
    private lateinit var appender: ListAppender<ILoggingEvent>
    private val provider = ThrowingProvider()

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("auth-logout-logpath-test")
        db = StateDatabase(dir.resolve("state.db")).also { it.initialize() }
        val logger = LoggerFactory.getLogger(AuthLogoutRpcHandler::class.java) as Logger
        appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
    }

    @AfterTest
    fun tearDown() {
        (LoggerFactory.getLogger(AuthLogoutRpcHandler::class.java) as Logger).detachAppender(appender)
        appender.stop()
        runCatching { db.close() }
    }

    private fun call(factory: () -> CloudProvider = { provider }): String =
        runBlocking { handler(factory).handle("""{"verb":"auth.logout"}""") }

    private fun handler(factory: () -> CloudProvider = { provider }): AuthLogoutRpcHandler =
        AuthLogoutRpcHandler(
            profileDir = dir,
            db = db,
            providerFactory = factory,
            forgetCredentials = {},
            pendingRows = { PendingUploads.split(db.pendingUploadRows(), { false }, null) },
        )

    private fun warnLine(marker: String): String =
        appender.list.first { it.level == ch.qos.logback.classic.Level.WARN && it.formattedMessage.contains(marker) }.formattedMessage

    private fun debugLine(marker: String): String =
        appender.list.first { it.level == ch.qos.logback.classic.Level.DEBUG && it.formattedMessage.contains(marker) }.formattedMessage

    @Test
    fun `a_credential_protection_refusal_warns_with_the_profile_hash_and_no_clear_path`() {
        provider.failure = CredentialProtectionException("keyring locked")

        call()

        val warn = warnLine("credential marker")
        assertTrue(warn.contains(LogPath.of(dir)), warn)
        assertTrue(warn.contains("CredentialProtectionException"), warn)
        assertFalse(warn.contains(dir.toString()), warn)
        assertFalse(warn.contains("keyring locked"), warn)
    }

    @Test
    fun `a_credential_protection_refusal_logs_the_profile_and_the_message_at_debug`() {
        provider.failure = CredentialProtectionException("keyring locked")

        call()

        val debug = debugLine("credential marker")
        assertTrue(debug.contains(dir.toString()), debug)
        assertTrue(debug.contains("keyring locked"), debug)
    }

    @Test
    fun `a_revocation_failure_warns_with_the_profile_hash_and_no_clear_path`() {
        // The provider's own revoke failure is mapped to Revocation.FAILED inside revokeToken and never logs;
        // the handler's catch is reached when the attempt itself fails — here the provider cannot be built.
        call(factory = { throw IllegalStateException("drive unreachable") })

        val warn = warnLine("revoking the token")
        assertTrue(warn.contains(LogPath.of(dir)), warn)
        assertTrue(warn.contains("IllegalStateException"), warn)
        assertFalse(warn.contains(dir.toString()), warn)
        assertFalse(warn.contains("drive unreachable"), warn)
    }

    @Test
    fun `a_revocation_failure_logs_the_profile_at_debug`() {
        call(factory = { throw IllegalStateException("drive unreachable") })

        val debug = debugLine("revoking the token")
        assertTrue(debug.contains(dir.toString()), debug)
    }

    private class ThrowingProvider : CloudProvider {
        override val id: String = "stub"
        override val displayName: String = "Stub"
        override var isAuthenticated: Boolean = true
        var failure: Exception? = null

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun authenticate() {}

        override suspend fun revokeToken(): TokenRevocation = TokenRevocation.UNSUPPORTED

        override suspend fun logout() {
            failure?.let { throw it }
            isAuthenticated = false
        }

        override suspend fun listChildren(path: String): List<CloudItem> = emptyList()

        override suspend fun getMetadata(path: String): CloudItem = error("not used")

        override suspend fun download(remotePath: String, destination: Path): Long = error("not used")

        override suspend fun upload(
            source: org.krost.unidrive.UploadSource,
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
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: org.krost.unidrive.ScanContext?,
        ): DeltaPage = DeltaPage(items = emptyList(), cursor = "x", hasMore = false)

        override suspend fun quota(): QuotaInfo = QuotaInfo(total = 0L, used = 0L, remaining = 0L)
    }
}
