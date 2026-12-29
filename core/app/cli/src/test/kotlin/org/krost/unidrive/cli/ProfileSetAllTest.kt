package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** #1681: `profile set --all` changes every configured profile in one write, or none. */
class ProfileSetAllTest {
    private lateinit var dir: Path
    private val out = ByteArrayOutputStream()
    private val err = ByteArrayOutputStream()
    private val originalOut = System.out
    private val originalErr = System.err

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("profile-set-all")
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(err, true, Charsets.UTF_8))
    }

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        System.setErr(originalErr)
        dir.toFile().deleteRecursively()
    }

    private val configFile: Path get() = dir.resolve("config.toml")

    private fun profile(
        name: String,
        extra: String = "",
    ) = "[providers.$name]\ntype = \"localfs\"\nmode = \"mount\"\nroot_path = \"/tmp/$name\"\n$extra"

    private val twoProfiles =
        "# my accounts\n[general]\nverify_integrity = true\n\n" +
            profile("work", "label = \"Büro\" # keep me\n") + "\n# the second one\n" + profile("home", "max_concurrent_transfers = 2\n")

    private fun writeConfig(text: String) = Files.writeString(configFile, text)

    private fun run(vararg args: String): Int {
        out.reset()
        err.reset()
        val code = CommandLine(Main()).execute("-c", dir.toString(), *args)
        System.out.flush()
        System.err.flush()
        return code
    }

    private fun set(vararg args: String): Int = run("profile", "set", "--json", *args)

    private fun config(): String = Files.readString(configFile)

    private fun json(): JsonObject = Json.parseToJsonElement(out.toString(Charsets.UTF_8).trim()).jsonObject

    private fun error(): String = json().getValue("error").jsonPrimitive.content

    private fun message(): String = json().getValue("message").jsonPrimitive.content

    private fun assertRefused(
        token: String,
        vararg args: String,
    ) {
        val before = Files.readAllBytes(configFile)
        assertEquals(1, set(*args), out.toString(Charsets.UTF_8))
        assertEquals(token, error(), message())
        assertContentEquals(before, Files.readAllBytes(configFile), "a refusal writes nothing")
    }

    @Test
    fun `set --all writes the key into every profile and keeps comments and other keys`() {
        writeConfig(twoProfiles)

        assertEquals(0, set("--all", "max_concurrent_transfers", "3"), out.toString(Charsets.UTF_8))

        val expected =
            twoProfiles
                // As `profile set` does: a new key goes after the last line of the section, a comment before the next header included.
                .replace("# the second one\n", "# the second one\nmax_concurrent_transfers = 3\n")
                .replace("max_concurrent_transfers = 2", "max_concurrent_transfers = 3")
        assertEquals(expected, config())
        val reply = json()
        assertTrue(reply.getValue("ok").jsonPrimitive.boolean)
        assertTrue(reply.getValue("all").jsonPrimitive.boolean)
        assertTrue(reply.getValue("restart_required").jsonPrimitive.boolean)
        val profiles = reply.getValue("profiles").jsonArray.map { it.jsonObject }
        assertEquals(listOf("home", "work"), profiles.map { it.getValue("profile").jsonPrimitive.content })
        assertEquals(listOf("3", "3"), profiles.map { it.getValue("value").jsonPrimitive.content })
        assertEquals(listOf("2", "null"), profiles.map { it.getValue("previous").toString() })
    }

    @Test
    fun `set --all --unset removes the key from every profile that has it`() {
        writeConfig(twoProfiles)

        assertEquals(0, set("--all", "--unset", "max_concurrent_transfers"), out.toString(Charsets.UTF_8))

        assertEquals(twoProfiles.replace("max_concurrent_transfers = 2\n", ""), config())
    }

    @Test
    fun `a value that one profile refuses leaves the file byte-identical and names the profile`() {
        // work (planned after home) keeps its trash folder under a name home does not use.
        writeConfig(twoProfiles.replace("# keep me\n", "# keep me\ntrash_folder_name = \"Weg\"\n"))

        assertRefused("invalid_value", "--all", "backups_folder_name", "Weg")

        assertTrue("profile 'work'" in message(), message())
    }

    @Test
    fun `a value no profile can take is refused`() {
        writeConfig(twoProfiles)
        assertRefused("invalid_value", "--all", "max_concurrent_transfers", "0")
        assertRefused("unknown_key", "--all", "max_transfers", "3")
    }

    @Test
    fun `a OneDrive key is refused while one profile is of another type`() {
        writeConfig("[providers.one]\ntype = \"onedrive\"\n\n" + profile("work"))

        assertRefused("key_not_for_type", "--all", "application_id", "11111111-2222-3333-4444-555555555555")

        assertTrue("profile 'work'" in message(), message())
    }

    @Test
    fun `a OneDrive key is removed while other profiles are of another type`() {
        val keys = mapOf("application_id" to "11111111-2222-3333-4444-555555555555", "authority_url" to "https://login.microsoftonline.com/organizations")
        for ((key, value) in keys) {
            val line = "$key = \"$value\"\n"
            val mixed = "[providers.one]\ntype = \"onedrive\"\n${line}label = \"Büro\" # keep me\n\n" + profile("work", "max_concurrent_transfers = 2\n")
            writeConfig(mixed)

            assertEquals(0, set("--all", "--unset", key), out.toString(Charsets.UTF_8))

            assertEquals(mixed.replace(line, ""), config(), key)
        }
    }

    @Test
    fun `a profile name together with --all is refused`() {
        writeConfig(twoProfiles)
        assertRefused("profile_with_all", "--all", "work", "max_concurrent_transfers", "3")
        assertRefused("profile_with_all", "--all", "work", "max_concurrent_transfers")
        assertRefused("profile_with_all", "work", "--all", "--unset", "max_concurrent_transfers")
        assertRefused("profile_with_all", "--all", "work", "ignore_rules")
    }

    @Test
    fun `the encryption keys and --force are refused with --all`() {
        writeConfig(twoProfiles)
        assertRefused("key_per_profile_only", "--all", "xtra_encryption", "true")
        assertRefused("key_per_profile_only", "--all", "xtra_algorithm", "aes-gcm")
        assertRefused("key_per_profile_only", "--all", "xtra_name_encryption", "true")
        assertRefused("invalid_value", "--all", "--force", "max_concurrent_transfers", "3")
    }

    @Test
    fun `set --all with no profile configured says so`() {
        writeConfig("[general]\nverify_integrity = true\n")

        assertRefused("no_profiles", "--all", "max_concurrent_transfers", "3")

        assertTrue("profile add" in message(), message())
    }

    @Test
    fun `without --all the key stays required`() {
        writeConfig(twoProfiles)
        assertEquals(2, set("work"))
        assertTrue("<key>" in err.toString(Charsets.UTF_8), err.toString(Charsets.UTF_8))
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set --all answers in words without --json`() {
        writeConfig(twoProfiles)
        assertEquals(0, run("profile", "set", "--all", "verify_integrity", "false"), err.toString(Charsets.UTF_8))
        assertTrue(out.toString(Charsets.UTF_8).startsWith("All profiles: set verify_integrity."), out.toString(Charsets.UTF_8))
    }
}
