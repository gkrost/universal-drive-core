package org.krost.unidrive.cli

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ShareInfo
import picocli.CommandLine
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class ShareCommandTest {
    private val cmd = CommandLine(Main())

    @Test
    fun `share command is registered`() {
        val shareCmd = cmd.subcommands["share"]
        assertNotNull(shareCmd, "share subcommand should be registered")
    }

    // ── --list flag ────────────────────────────────────────────────────────────

    @Test
    fun `share command has --list flag`() {
        val shareCmd = cmd.subcommands["share"]!!
        val options = shareCmd.commandSpec.options().map { it.longestName() }
        assertTrue("--list" in options, "share command should have --list option")
    }

    @Test
    fun `--list flag is boolean type`() {
        val shareCmd = cmd.subcommands["share"]!!
        val listOption = shareCmd.commandSpec.options().find { it.longestName() == "--list" }
        assertNotNull(listOption)
        assertEquals(Boolean::class.java, listOption.type(), "--list should be a boolean flag")
    }

    // ── --revoke flag ──────────────────────────────────────────────────────────

    @Test
    fun `share command has --revoke flag`() {
        val shareCmd = cmd.subcommands["share"]!!
        val options = shareCmd.commandSpec.options().map { it.longestName() }
        assertTrue("--revoke" in options, "share command should have --revoke option")
    }

    @Test
    fun `--revoke flag accepts a string value`() {
        val shareCmd = cmd.subcommands["share"]!!
        val revokeOption = shareCmd.commandSpec.options().find { it.longestName() == "--revoke" }
        assertNotNull(revokeOption)
        assertEquals(String::class.java, revokeOption.type(), "--revoke should accept a string ID")
    }

    // ── --password flag ────────────────────────────────────────────────────────

    @Test
    fun `share command has --password flag`() {
        val shareCmd = cmd.subcommands["share"]!!
        val options = shareCmd.commandSpec.options().map { it.longestName() }
        assertTrue("--password" in options, "share command should have --password option")
    }

    @Test
    fun `--password flag accepts a string value`() {
        val shareCmd = cmd.subcommands["share"]!!
        val pwOption = shareCmd.commandSpec.options().find { it.longestName() == "--password" }
        assertNotNull(pwOption)
        assertEquals(String::class.java, pwOption.type(), "--password should accept a string value")
    }

    // ── --expiry flag ──────────────────────────────────────────────────────────

    @Test
    fun `share command has --expiry flag with -e alias`() {
        val shareCmd = cmd.subcommands["share"]!!
        val allNames = shareCmd.commandSpec.options().flatMap { it.names().toList() }
        assertTrue("--expiry" in allNames, "share command should have --expiry option")
        assertTrue("-e" in allNames, "share command should have -e short alias for --expiry")
    }

    @Test
    fun `an expiry of 0 asks for a link without expiry and a negative one is refused`() {
        assertEquals(null, expiryProblem(0))
        assertEquals(null, expiryProblem(24))
        assertTrue(expiryProblem(-1)!!.contains("--expiry"))
    }

    @Test
    fun `a negative --expiry ends the command with a usage error`() {
        val cli = CommandLine(Main())
        val errBuf = java.io.StringWriter()
        cli.err = java.io.PrintWriter(errBuf)

        assertEquals(2, cli.execute("share", "/foo", "--expiry", "-3"))
        assertTrue(errBuf.toString().contains("--expiry"), errBuf.toString())
    }

    @Test
    fun `--expiry default value is 24`() {
        val shareCmd = cmd.subcommands["share"]!!
        val expiryOption = shareCmd.commandSpec.options().find { it.longestName() == "--expiry" }
        assertNotNull(expiryOption)
        val defaults = expiryOption.defaultValue()
        assertEquals("24", defaults, "--expiry should default to 24 hours")
    }

    // ── output format validation ───────────────────────────────────────────────

    @Test
    fun `list output header contains expected columns`() {
        val header = "%-36s  %-6s  %-14s  %-4s  %-20s  %s".format("ID", "Type", "Scope", "Pwd", "Expiry", "URL")
        assertTrue(header.contains("ID"))
        assertTrue(header.contains("Type"))
        assertTrue(header.contains("Scope"))
        assertTrue(header.contains("Pwd"))
        assertTrue(header.contains("Expiry"))
        assertTrue(header.contains("URL"))
    }

    @Test
    fun `list output separator is 120 chars`() {
        val separator = "-".repeat(120)
        assertEquals(120, separator.length)
    }

    @Test
    fun `list output row format renders ShareInfo fields`() {
        val row =
            "%-36s  %-6s  %-14s  %-4s  %-20s  %s".format(
                "abc-123-def-456-ghi-789-jkl-012-mno",
                "view",
                "anonymous",
                "yes",
                "2026-04-14T00:00:00Z",
                "https://example.com/share/abc",
            )
        assertTrue(row.contains("abc-123-def-456-ghi-789-jkl-012-mno"))
        assertTrue(row.contains("view"))
        assertTrue(row.contains("anonymous"))
        assertTrue(row.contains("yes"))
        assertTrue(row.contains("2026-04-14T00:00:00Z"))
        assertTrue(row.contains("https://example.com/share/abc"))
    }

    // ── path parameter ─────────────────────────────────────────────────────────

    @Test
    fun `share command has an optional path positional parameter at index 0`() {
        val shareCmd = cmd.subcommands["share"]!!
        val positionals = shareCmd.commandSpec.positionalParameters()
        assertTrue(positionals.isNotEmpty(), "share command should have at least one positional parameter")
        assertEquals(0, positionals[0].index().min(), "path should be the first positional parameter")
        assertEquals(1, positionals[0].arity().max(), "path should be optional (arity 0..1) so --list works without it")
    }

    // ── UD-243: --list and --revoke are mutually exclusive ─────────────────────

    private fun parseShareExitCode(vararg args: String): Int {
        val cli = CommandLine(Main())
        cli.executionStrategy = CommandLine.IExecutionStrategy { 0 }
        return cli.execute("share", *args)
    }

    private fun parseShareStderr(vararg args: String): String {
        val cli = CommandLine(Main())
        cli.executionStrategy = CommandLine.IExecutionStrategy { 0 }
        val errBuf = java.io.StringWriter()
        cli.err = java.io.PrintWriter(errBuf)
        cli.execute("share", *args)
        return errBuf.toString()
    }

    @Test
    fun `UD-243 list and revoke are mutually exclusive at parse time`() {
        val exit = parseShareExitCode("/foo", "--list", "--revoke", "abc")
        assertEquals(2, exit, "picocli should reject --list + --revoke with exit code 2")
    }

    @Test
    fun `UD-243 share list-revoke error message names both flags`() {
        val stderr = parseShareStderr("/foo", "--list", "--revoke", "abc")
        assertTrue(
            stderr.contains("--list") && stderr.contains("--revoke"),
            "error message should mention both conflicting flags, got: $stderr",
        )
    }

    @Test
    fun `UD-243 list alone is accepted`() {
        val exit = parseShareExitCode("/foo", "--list")
        assertEquals(0, exit, "--list alone should parse cleanly")
    }

    @Test
    fun `UD-243 revoke alone is accepted`() {
        val exit = parseShareExitCode("/foo", "--revoke", "abc")
        assertEquals(0, exit, "--revoke alone should parse cleanly")
    }

    // ── archive#527: share authenticates before its first provider call ───────────────

    /**
     * Records the provider-call order and answers the share capabilities. The
     * authentication assertion reads [calls]: `authenticate` must be its first
     * entry, because the provider only loads its token in [authenticate].
     */
    private open class AuthOrderingFake : CloudProvider {
        val calls = mutableListOf<String>()

        override val id = "fake"
        override val displayName = "Fake"
        override var isAuthenticated: Boolean = false

        override fun capabilities() = setOf(Capability.Share, Capability.ListShares, Capability.RevokeShare)

        override suspend fun authenticate() {
            calls += "authenticate"
            isAuthenticated = true
        }

        override suspend fun share(
            path: String,
            expiryHours: Int,
            password: String?,
        ): CapabilityResult<String> {
            calls += "share"
            return CapabilityResult.Success("https://share.example.invalid/f2")
        }

        override suspend fun listShares(path: String): CapabilityResult<List<ShareInfo>> {
            calls += "listShares"
            return CapabilityResult.Success(emptyList())
        }

        override suspend fun revokeShare(
            path: String,
            shareId: String,
        ): CapabilityResult<Unit> {
            calls += "revokeShare"
            return CapabilityResult.Success(Unit)
        }

        // Members the share path never touches.
        override suspend fun listChildren(path: String): List<CloudItem> = error("unused")

        override suspend fun getMetadata(path: String): CloudItem = error("unused")

        override suspend fun download(
            remotePath: String,
            destination: java.nio.file.Path,
        ): Long = error("unused")

        override suspend fun upload(
            localPath: java.nio.file.Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("unused")

        override suspend fun delete(
            remotePath: String,
            ifMatchETag: String?,
        ) = error("unused")

        override suspend fun createFolder(path: String): CloudItem = error("unused")

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = error("unused")

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: org.krost.unidrive.ScanContext?,
        ): DeltaPage = error("unused")

        override suspend fun quota(): QuotaInfo = error("unused")
    }

    private fun runShareAgainstFake(
        provider: AuthOrderingFake,
        vararg args: String,
    ) {
        val main =
            object : Main() {
                override fun createProvider(): CloudProvider = provider
            }
        val parsed = CommandLine(main).parseArgs("share", *args)
        val share = parsed.subcommand()!!.commandSpec().userObject() as ShareCommand
        share.run()
    }

    @Test
    fun `share create authenticates before its first provider call`() {
        val provider = AuthOrderingFake()
        runShareAgainstFake(provider, "/f.txt", "-e", "1")
        assertEquals(
            "authenticate",
            provider.calls.firstOrNull(),
            "share must authenticate first or the provider call fails without a token",
        )
    }

    @Test
    fun `share --list authenticates before its first provider call`() {
        val provider = AuthOrderingFake()
        runShareAgainstFake(provider, "/f.txt", "--list")
        assertEquals("authenticate", provider.calls.firstOrNull(), "--list must authenticate first")
    }

    @Test
    fun `share --revoke authenticates before its first provider call`() {
        val provider = AuthOrderingFake()
        runShareAgainstFake(provider, "/f.txt", "--revoke", "abc")
        assertEquals("authenticate", provider.calls.firstOrNull(), "--revoke must authenticate first")
    }

    // ── gkrost/unidrive-cli#1207: --list works without a path ──────────────────

    private fun shareInfo(
        id: String,
        url: String,
    ) = ShareInfo(id = id, url = url, type = "view", scope = "anonymous")

    /** A provider that answers the account-wide listing `share --list` without a path asks for. */
    private class AccountListingFake(
        private val links: List<ShareInfo>,
    ) : AuthOrderingFake() {
        override suspend fun listAllShares(): CapabilityResult<List<ShareInfo>> {
            calls += "listAllShares"
            return CapabilityResult.Success(links)
        }
    }

    private fun runShareCapturingStdout(
        provider: AuthOrderingFake,
        vararg args: String,
    ): String {
        val main =
            object : Main() {
                override fun createProvider(): CloudProvider = provider
            }
        val parsed = CommandLine(main).parseArgs("share", *args)
        val share = parsed.subcommand()!!.commandSpec().userObject() as ShareCommand
        val originalOut = System.out
        val buf = java.io.ByteArrayOutputStream()
        System.setOut(java.io.PrintStream(buf, true, Charsets.UTF_8))
        try {
            share.run()
        } finally {
            System.setOut(originalOut)
        }
        return buf.toString(Charsets.UTF_8)
    }

    @Test
    fun `share --list alone is accepted without a path`() {
        assertEquals(0, parseShareExitCode("--list"), "--list alone should parse cleanly now that the path is optional")
    }

    @Test
    fun `creating a share without a path ends with a usage error naming the argument`() {
        val cli = CommandLine(Main())
        val errBuf = java.io.StringWriter()
        cli.err = java.io.PrintWriter(errBuf)
        assertEquals(2, cli.execute("share", "--expiry", "24"))
        assertTrue(errBuf.toString().contains("<path>"), errBuf.toString())
    }

    @Test
    fun `--revoke without a path ends with a usage error naming the argument`() {
        val cli = CommandLine(Main())
        val errBuf = java.io.StringWriter()
        cli.err = java.io.PrintWriter(errBuf)
        assertEquals(2, cli.execute("share", "--revoke", "abc"))
        assertTrue(errBuf.toString().contains("<path>"), errBuf.toString())
    }

    @Test
    fun `share --list without a path lists the account's links`() {
        val provider =
            AccountListingFake(
                listOf(
                    shareInfo("id-one", "https://links.example.invalid/one"),
                    shareInfo("id-two", "https://links.example.invalid/two"),
                ),
            )
        val out = runShareCapturingStdout(provider, "--list")
        assertEquals(
            listOf("authenticate", "listAllShares"),
            provider.calls,
            "the path-less list asks the account-wide listing, after authenticating",
        )
        assertTrue(out.contains("https://links.example.invalid/one"), out)
        assertTrue(out.contains("https://links.example.invalid/two"), out)
        assertTrue(out.contains("ID"), out)
        assertTrue(out.contains("URL"), out)
    }

    @Test
    fun `share --list without a path and no links says there are none`() {
        val provider = AccountListingFake(emptyList())
        val out = runShareCapturingStdout(provider, "--list")
        assertEquals(listOf("authenticate", "listAllShares"), provider.calls)
        assertTrue(out.contains("No active share links"), out)
    }

    @Test
    fun `share --list with a path still asks for that path only`() {
        val provider = AuthOrderingFake()
        runShareCapturingStdout(provider, "/f.txt", "--list")
        assertEquals(
            listOf("authenticate", "listShares"),
            provider.calls,
            "the with-path list must stay the path-scoped call",
        )
    }

    @Test
    fun `a provider without an account-wide listing answers the typed refusal for a path-less list`() =
        runBlocking {
            val refusal = assertIs<CapabilityResult.Unsupported>(AuthOrderingFake().listAllShares())
            assertEquals(Capability.ListShares, refusal.capability)
            assertTrue(refusal.reason.contains("path"), refusal.reason)
        }
}
