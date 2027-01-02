package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.testing.TestScratch
import org.krost.unidrive.xtra.XtraHybridKeyStore
import org.krost.unidrive.xtra.XtraKeyManager
import org.krost.unidrive.xtra.XtraSymmetricKeyStore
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
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#1283: `xtra init --passphrase-stdin --json` and `xtra export-key --json`. One JSON object on
 * stdout, a stable `error` token on a refusal, the passphrase only on standard input and never in any output.
 */
class XtraJsonTest {
    private val pass = "front-end-pass-9137"
    private lateinit var dir: Path
    private lateinit var syncRoot: Path
    private lateinit var backup: Path
    private lateinit var presence: PresenceFixture
    private val originalIn: InputStream = System.`in`
    private val originalOut = System.out
    private val originalErr = System.err
    private val out = ByteArrayOutputStream()
    private val err = ByteArrayOutputStream()

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("xtra-json")
        syncRoot = Files.createDirectories(dir.resolve("roots").resolve("work"))
        backup = Files.createDirectories(dir.resolve("backup"))
        presence = PresenceFixture(dir)
        writeConfig("off", helper = false)
    }

    @AfterTest
    fun tearDown() {
        System.setIn(originalIn)
        System.setOut(originalOut)
        System.setErr(originalErr)
        presence.close()
        dir.toFile().deleteRecursively()
    }

    private fun writeConfig(
        policy: String,
        helper: Boolean,
    ) {
        Files.writeString(
            dir.resolve("config.toml"),
            presence.general(policy, helper) +
                """
                default_profile = "work"

                [providers.work]
                type = "localfs"
                sync_root = "${syncRoot.toString().replace('\\', '/')}"
                root_path = "${dir.resolve("remote").toString().replace('\\', '/')}"
                """.trimIndent() + "\n",
        )
    }

    private class ForbiddenStdin : InputStream() {
        override fun read(): Int = throw AssertionError("standard input was read although the request gave no stdin flag")
    }

    private fun run(
        vararg args: String,
        stdin: InputStream = ByteArrayInputStream(ByteArray(0)),
    ): Int {
        out.reset()
        err.reset()
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(err, true, Charsets.UTF_8))
        System.setIn(stdin)
        val code = CommandLine(Main()).execute("-c", dir.toString(), *args)
        System.out.flush()
        System.err.flush()
        return code
    }

    private fun init(
        line: String,
        vararg more: String,
    ) = run("xtra", "init", "--passphrase-stdin", "--json", *more, stdin = ByteArrayInputStream(line.toByteArray()))

    private fun stdout(): JsonObject {
        val text = out.toString(Charsets.UTF_8).trim()
        assertEquals(1, text.lines().size, "exactly one line on stdout: $text")
        return Json.parseToJsonElement(text).jsonObject
    }

    private fun assertRefused(token: String): JsonObject {
        val obj = stdout()
        assertEquals(JsonPrimitive(false), obj["ok"])
        assertEquals(JsonPrimitive(token), obj["error"])
        return obj
    }

    private fun assertNoSecretAnywhere() {
        val all = out.toString(Charsets.UTF_8) + err.toString(Charsets.UTF_8)
        assertFalse(pass in all, "the passphrase reached stdout or stderr: $all")
    }

    private val symKey get() = dir.resolve("xtra-sym.key")

    @Test
    fun init_creates_the_symmetric_key_under_the_stdin_passphrase_and_answers_json() {
        assertEquals(0, init("$pass\n"), err.toString())
        val obj = stdout()
        assertEquals(JsonPrimitive(true), obj["ok"])
        assertEquals(JsonPrimitive("xtra-sym.key"), obj["key_file"])
        assertEquals(JsonPrimitive("aes-gcm-sym"), obj["algorithm"])
        assertEquals(JsonPrimitive("work"), obj["profile"])
        XtraSymmetricKeyStore(symKey).load(pass.toCharArray())
        assertNoSecretAnywhere()
        assertEquals("", err.toString(Charsets.UTF_8), "nothing but the JSON object is printed")
    }

    @Test
    fun init_says_the_key_exists_when_the_profile_algorithm_cannot_be_saved() {
        // The config lock cannot be opened (a folder in its place), so pinning xtra_algorithm fails after the key is made.
        Files.createDirectories(dir.resolve("config.toml.lock"))
        assertTrue(init("$pass\n") != 0, err.toString())
        assertRefused("internal_error")
        assertTrue("the key was created as xtra-sym.key" in out.toString(Charsets.UTF_8), out.toString(Charsets.UTF_8))
        XtraSymmetricKeyStore(symKey).load(pass.toCharArray())
        assertNoSecretAnywhere()
    }

    @Test
    fun init_accepts_a_crlf_terminated_line_and_ignores_what_follows() {
        assertEquals(0, init("$pass\r\nsecond line\n"), err.toString())
        XtraSymmetricKeyStore(symKey).load(pass.toCharArray())
    }

    @Test
    fun init_can_make_the_rsa_key_pair_too() {
        assertEquals(0, init("$pass\n", "--algorithm", "aes-gcm"), err.toString())
        assertEquals(JsonPrimitive("xtra.key"), stdout()["key_file"])
        XtraKeyManager(dir.resolve("xtra.key")).load(pass.toCharArray())
    }

    @Test
    fun init_can_make_the_hybrid_pq_key_pair_and_not_rsa() {
        assertEquals(0, init("$pass\n", "--algorithm", "aes-gcm-pq"), err.toString())
        val obj = stdout()
        assertEquals(JsonPrimitive(true), obj["ok"])
        assertEquals(JsonPrimitive("xtra-pq.key"), obj["key_file"])
        assertEquals(JsonPrimitive("aes-gcm-pq"), obj["algorithm"])
        val pqKey = dir.resolve("xtra-pq.key")
        assertContentEquals(XtraHybridKeyStore.MAGIC, Files.readAllBytes(pqKey).copyOfRange(0, 4))
        XtraHybridKeyStore(pqKey).load(pass.toCharArray())
        assertNoSecretAnywhere()
    }

    @Test
    fun init_refuses_a_weak_passphrase_and_creates_nothing() {
        val weak = "short"
        assertEquals(1, init("$weak\n"))
        val obj = assertRefused("weak_passphrase")
        assertEquals(JsonPrimitive(XtraKeyManager.MIN_PASSPHRASE_LENGTH), obj["min_length"])
        assertFalse(Files.exists(symKey))
        assertFalse(weak in out.toString(Charsets.UTF_8) + err.toString(Charsets.UTF_8))
    }

    @Test
    fun init_refuses_where_a_key_already_exists_and_leaves_it_untouched() {
        XtraSymmetricKeyStore(symKey).generate("the-first-passphrase".toCharArray())
        val before = Files.readAllBytes(symKey)
        assertEquals(1, run("xtra", "init", "--passphrase-stdin", "--json", stdin = ForbiddenStdin()))
        assertRefused("key_exists")
        assertContentEquals(before, Files.readAllBytes(symKey))
        assertNoSecretAnywhere()
    }

    @Test
    fun init_refuses_empty_standard_input_with_the_config_exit_code() {
        assertEquals(78, init(""))
        assertRefused("empty_passphrase")
        assertEquals(78, init("\n"))
        assertRefused("empty_passphrase")
        assertFalse(Files.exists(symKey))
    }

    @Test
    fun init_json_without_the_stdin_flag_never_reads_stdin() {
        assertEquals(1, run("xtra", "init", "--json", stdin = ForbiddenStdin()))
        assertRefused("invalid_request")
        assertFalse(Files.exists(symKey))
    }

    @Test
    fun init_names_an_unknown_profile_before_it_reads_stdin_or_makes_a_key() {
        assertEquals(1, run("-p", "nosuchprofile", "xtra", "init", "--passphrase-stdin", "--json", stdin = ForbiddenStdin()))
        assertRefused("profile_unknown")
        assertFalse(Files.exists(symKey))
    }

    @Test
    fun init_refuses_an_algorithm_that_has_its_own_verb() {
        assertEquals(1, run("xtra", "init", "--passphrase-stdin", "--json", "--algorithm", "age-v1", stdin = ForbiddenStdin()))
        assertRefused("invalid_request")
    }

    @Test
    fun the_stdin_flag_without_json_is_refused_without_reading_stdin() {
        assertEquals(1, run("xtra", "init", "--passphrase-stdin", stdin = ForbiddenStdin()))
        assertFalse(Files.exists(symKey))
    }

    @Test
    fun export_writes_the_key_as_stored_and_answers_json() {
        XtraSymmetricKeyStore(symKey).generate(pass.toCharArray())
        assertEquals(0, run("xtra", "export-key", "--json", "--output", backup.toString()), err.toString())
        val obj = stdout()
        assertEquals(JsonPrimitive(true), obj["ok"])
        assertEquals(JsonPrimitive(backup.resolve("xtra-sym.key").toString()), obj["exported"])
        assertEquals(JsonPrimitive("xtra-sym.key"), obj["key_file"])
        assertEquals(JsonPrimitive("aes-gcm-sym"), obj["algorithm"])
        assertContentEquals(Files.readAllBytes(symKey), Files.readAllBytes(backup.resolve("xtra-sym.key")))
        assertNoSecretAnywhere()
    }

    @Test
    fun export_without_a_key_is_key_missing() {
        assertEquals(1, run("xtra", "export-key", "--json", "--output", backup.toString()))
        assertRefused("key_missing")
        assertFalse(Files.exists(backup.resolve("xtra-sym.key")))
    }

    @Test
    fun export_never_overwrites_a_file_at_the_destination() {
        XtraSymmetricKeyStore(symKey).generate(pass.toCharArray())
        Files.writeString(backup.resolve("xtra-sym.key"), "mine")
        assertEquals(1, run("xtra", "export-key", "--json", "--output", backup.toString()))
        assertRefused("exists_at_destination")
        assertEquals("mine", Files.readString(backup.resolve("xtra-sym.key")))
    }

    @Test
    fun export_refuses_a_directory_inside_a_sync_root() {
        XtraSymmetricKeyStore(symKey).generate(pass.toCharArray())
        assertEquals(1, run("xtra", "export-key", "--json", "--output", syncRoot.toString()))
        assertRefused("inside_sync_root")
        assertTrue(Files.list(syncRoot).use { it.count() } == 0L, "nothing was written into the sync root")
    }

    @Test
    fun export_without_a_presence_proof_is_presence_refused_and_writes_nothing() {
        writeConfig("destructive", helper = false)
        XtraSymmetricKeyStore(symKey).generate(pass.toCharArray())
        assertEquals(1, run("xtra", "export-key", "--json", "--output", backup.toString()))
        val obj = assertRefused("presence_refused")
        assertEquals(JsonPrimitive("presence_unavailable"), obj["reason"])
        assertFalse(Files.exists(backup.resolve("xtra-sym.key")))
    }

    @Test
    fun export_for_a_profile_without_an_anchor_is_presence_refused_with_reason_presence_not_enrolled() {
        writeConfig("destructive", helper = true)
        presence.mustNotBeCalled()
        XtraSymmetricKeyStore(symKey).generate(pass.toCharArray())
        assertEquals(1, run("xtra", "export-key", "--json", "--output", backup.toString()))
        val obj = assertRefused("presence_refused")
        assertEquals(JsonPrimitive("presence_not_enrolled"), obj["reason"])
        assertFalse(Files.exists(backup.resolve("xtra-sym.key")))
    }

    @Test
    fun export_refuses_an_algorithm_that_has_its_own_verb() {
        assertEquals(1, run("xtra", "export-key", "--json", "--algorithm", "age-v1", "--output", backup.toString()))
        assertRefused("invalid_request")
    }

    @Test
    fun export_writes_the_hybrid_pq_key_and_defaults_to_it_when_sole() {
        val pqKey = dir.resolve("xtra-pq.key")
        XtraHybridKeyStore(pqKey).generate(pass.toCharArray())
        assertEquals(0, run("xtra", "export-key", "--json", "--output", backup.toString()), err.toString())
        val obj = stdout()
        assertEquals(JsonPrimitive(true), obj["ok"])
        assertEquals(JsonPrimitive(backup.resolve("xtra-pq.key").toString()), obj["exported"])
        assertEquals(JsonPrimitive("xtra-pq.key"), obj["key_file"])
        assertEquals(JsonPrimitive("aes-gcm-pq"), obj["algorithm"])
        assertContentEquals(Files.readAllBytes(pqKey), Files.readAllBytes(backup.resolve("xtra-pq.key")))
        assertNoSecretAnywhere()
    }
}
