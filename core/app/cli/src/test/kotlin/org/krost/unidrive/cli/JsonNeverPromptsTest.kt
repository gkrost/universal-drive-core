package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.auth.CredentialSeal
import org.krost.unidrive.auth.KeyedCredentialProtector
import org.krost.unidrive.sync.ConfigSecretSeal
import org.krost.unidrive.sync.ConfigSecrets
import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.sync.Vault
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #845 (item #749-6): a `--json` command never reads the console and always answers with one JSON object.
 * One test per invariant: (1) no console read in `--json` mode, (2) a JSON object whatever escapes the command,
 * (3) the vault refuses typed when no passphrase source answers, (4) human mode still prompts.
 */
class JsonNeverPromptsTest {
    private lateinit var dir: Path
    private val out = ByteArrayOutputStream()
    private val err = ByteArrayOutputStream()
    private val originalOut = System.out
    private val originalErr = System.err
    private val originalIn = System.`in`
    private val vaultPass = "synthetic-vault-pass"
    private var consoleReads = 0
    private var stdinReads = 0

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("json-never-prompts")
        // #1392: the vault is read only for a profile with vaulted fields, so the fixture's secret_access_key
        // lives only in the vault: the vault-backed refusals below keep their profile under the skip.
        Files.writeString(
            dir.resolve("config.toml"),
            """
            [providers.test]
            type = "s3"
            bucket = "synthetic-bucket"
            access_key_id = "synthetic-access-key-id"
            """.trimIndent() + "\n",
        )
        Vault(dir.resolve("vault.enc")).write(vaultPass.toCharArray(), mapOf("test" to mapOf("secret_access_key" to "synthetic")))
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(err, true, Charsets.UTF_8))
        System.setIn(
            object : InputStream() {
                override fun read(): Int {
                    stdinReads++
                    return -1
                }
            },
        )
    }

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        System.setErr(originalErr)
        System.setIn(originalIn)
        dir.toFile().deleteRecursively()
    }

    /** A console that is present and answers [answer]; every read is counted. */
    private fun fakeConsole(answer: String): () -> PassphraseSources =
        {
            PassphraseSources(
                env = { null },
                consolePresent = { true },
                consoleRead = {
                    consoleReads++
                    answer.toCharArray()
                },
            )
        }

    private fun newMain(console: String = vaultPass) =
        Main().apply {
            configDir = dir.toString()
            provider = "test"
            passphraseSourcesFactory = fakeConsole(console)
        }

    private fun reply(): JsonObject {
        val lines = out.toString(Charsets.UTF_8).trim().lines()
        assertEquals(1, lines.size, "stdout carries one line: ${out.toString(Charsets.UTF_8)}")
        return Json.parseToJsonElement(lines.single()).jsonObject
    }

    private fun JsonObject.str(key: String): String? = (this[key] as? JsonPrimitive)?.content

    @Test
    fun `json_command_whose_provider_construction_would_prompt_prints_json_error_without_reading_console`() {
        val main = newMain()
        val exit =
            CommandLine(main)
                .also { it.executionExceptionHandler = cliExecutionExceptionHandler }
                .execute("-c", dir.toString(), "-p", "test", "trash", "list", "--remote", "--json")
        assertEquals(0, consoleReads, "a --json run never reads the console")
        assertEquals(0, stdinReads, "a --json run never reads stdin")
        assertEquals(78, exit)
        val json = reply()
        assertEquals("false", json.str("ok"))
        assertEquals("vault_passphrase_required", json.str("error"))
    }

    @Test
    fun `json_command_hitting_an_unexpected_exception_still_prints_a_json_error_object`() {
        val cmd = CommandLine(Main())
        val parsed = cmd.parseArgs("trash", "list", "--remote", "--json")
        val exit = cliExecutionExceptionHandler.handleExecutionException(IllegalStateException("boom: secret-detail"), cmd, parsed)
        assertEquals(1, exit)
        val json = reply()
        assertEquals("false", json.str("ok"))
        assertEquals("internal_error", json.str("error"))
        assertFalse(json.toString().contains("secret-detail"), "the message of an unexpected exception is never echoed")
    }

    @Test
    fun `vault_backed_profile_with_json_and_no_passphrase_source_fails_typed_without_prompting`() {
        val main = newMain().apply { nonInteractive = true }
        val e = assertFailsWith<LifecycleError> { main.createProvider() }
        assertEquals("vault_passphrase_required", e.token)
        assertEquals(0, consoleReads)
    }

    @Test
    fun `human_mode_still_prompts_for_the_vault_passphrase`() {
        val main = newMain().apply { nonInteractive = false }
        main.createProvider().close()
        assertEquals(1, consoleReads, "without --json the passphrase is asked for on the console")
        assertTrue(err.toByteArray().isEmpty() || !err.toString(Charsets.UTF_8).contains("Error"))
    }

    @Test
    fun `human_mode_error_path_is_unchanged_for_an_unexpected_exception`() {
        val cmd = CommandLine(Main())
        val parsed = cmd.parseArgs("trash", "list", "--remote")
        val exit = cliExecutionExceptionHandler.handleExecutionException(IllegalStateException("boom"), cmd, parsed)
        assertEquals(1, exit)
        assertEquals("", out.toString(Charsets.UTF_8))
        assertTrue(err.toString(Charsets.UTF_8).contains("Error: boom"))
    }

    @Test
    fun `the --json vault refusal exits 78 and prints exactly one JSON object`() {
        val exit =
            CommandLine(newMain())
                .also { it.executionExceptionHandler = cliExecutionExceptionHandler }
                .execute("-c", dir.toString(), "-p", "test", "trash", "list", "--remote", "--json")
        assertEquals(78, exit, "the same code as the human-mode vault refusal")
        assertEquals("vault_passphrase_required", reply().str("error"))
        assertEquals(0, consoleReads)
    }

    private fun runJson(vararg args: String): Int =
        CommandLine(newMain())
            .also { it.executionExceptionHandler = cliExecutionExceptionHandler }
            .execute("-c", dir.toString(), *args)

    @Test
    fun `vault internxt-password-set with json and no passphrase-stdin refuses typed without prompting`() {
        val exit = runJson("vault", "internxt-password-set", "--json")
        assertEquals(78, exit)
        assertEquals("passphrase_stdin_required", reply().str("error"))
        assertEquals(0, consoleReads)
    }

    @Test
    fun `vault internxt-password-set with json and no password-stdin refuses typed without prompting`() {
        val exit = runJson("vault", "internxt-password-set", "--json", "--passphrase-stdin")
        assertEquals(78, exit)
        assertEquals("password_stdin_required", reply().str("error"))
        assertEquals(0, consoleReads)
    }

    @Test
    fun `vault internxt-password-clear with json and no passphrase-stdin refuses typed without prompting`() {
        val exit = runJson("vault", "internxt-password-clear", "--json")
        assertEquals(78, exit)
        assertEquals("passphrase_stdin_required", reply().str("error"))
        assertEquals(0, consoleReads)
    }

    @Test
    fun `an empty passphrase stdin under json is a typed JSON refusal and not a process exit`() {
        val e = assertFailsWith<LifecycleError> { readPassphraseStdin("--passphrase-stdin", json = true) }
        assertEquals("empty_passphrase", e.token)
        assertEquals(78, e.exitCode)
    }

    @Test
    fun `a locked vault does not fail the credential health of a profile that needs no vaulted field`() {
        val main = newMain().apply { nonInteractive = true }
        val independent =
            ProfileInfo(
                "test", "s3", dir,
                RawProvider(type = "s3", bucket = "synthetic-bucket", access_key_id = "synthetic-access-key-id", secret_access_key = "synthetic-config-secret"),
            )
        main.checkCredentialHealth(independent, dir)
        assertEquals(0, consoleReads)
    }

    private fun sealedConfig() {
        val configPath = dir.resolve("config.toml")
        val section = mapOf("key" to java.util.Base64.getEncoder().encodeToString(ByteArray(32) { 7 }), "enabled" to "true")
        Vault(dir.resolve("vault.enc")).write(vaultPass.toCharArray(), mapOf(CREDENTIAL_SEAL_SECTION to section))
        CredentialSeal.install(credentialSealFrom(mapOf(CREDENTIAL_SEAL_SECTION to section)))
        val sealed = ConfigSecrets.protectText(Files.readString(configPath) + "password = \"synthetic-secret\"\n", configPath, ConfigSecretSeal.defaultProtector())
        assertTrue(sealed.contains(KeyedCredentialProtector.PREFIX), "the fixture really is sealed")
        Files.writeString(configPath, sealed)
        CredentialSeal.clear()
    }

    @Test
    fun `an empty email-stdin line names the flag and keeps the human-mode exit code`() {
        val e = assertFailsWith<LifecycleError> { resolveEmail(emailStdin = true, email = null, stored = "kept@example.org") { "  " } }
        assertEquals("missing_email", e.token)
        assertTrue(e.message!!.contains("--email-stdin"), e.message)
        assertEquals(1, e.exitCode)
    }

    private fun envMain() =
        newMain().apply {
            passphraseSourcesFactory = { PassphraseSources(env = { if (it == "UNIDRIVE_VAULT_PASS") vaultPass else null }, consolePresent = { false }, consoleRead = { null }) }
        }

    @Test
    fun `a sealed config value opens the vault before it decodes in the lifecycle profile resolution`() {
        sealedConfig()
        resolveProfileTarget(envMain(), null)
        assertTrue(CredentialSeal.current() != null, "the vault was opened and its seal key installed before the decode")
        CredentialSeal.clear()
    }

    @Test
    fun `a sealed config value opens the vault before it decodes in the credential health check`() {
        sealedConfig()
        val main = envMain()
        main.checkCredentialHealth(main.resolveCurrentProfile(), dir)
        assertEquals(0, consoleReads)
        assertTrue(CredentialSeal.current() != null, "the vault was opened and its seal key installed before the decode")
        CredentialSeal.clear()
    }
}
