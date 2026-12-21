package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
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
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * unidrive-cli#1298: `profile list --json` prints the effective `xtra_algorithm`, which hides an unnamed profile from
 * an explicit `aes-gcm` one. `xtra_algorithm_stored` says whether the profile names an algorithm (blank counts as not
 * named); the effective value and the other fields stay as they were.
 */
class ProfileListXtraAlgorithmStoredTest {
    private val dir: Path = TestScratch.directory("profile-list-xtra-stored")
    private val originalOut = System.out
    private val originalErr = System.err

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        System.setErr(originalErr)
        dir.toFile().deleteRecursively()
    }

    private fun listedWork(extra: String): JsonObject {
        Files.writeString(
            dir.resolve("config.toml"),
            "[providers.work]\ntype = \"localfs\"\nmode = \"mount\"\nroot_path = \"/tmp/work\"\n$extra",
        )
        val out = ByteArrayOutputStream()
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(ByteArrayOutputStream(), true, Charsets.UTF_8))
        val code = CommandLine(Main()).execute("-c", dir.toString(), "profile", "list", "--json")
        System.out.flush()
        assertEquals(0, code)
        return Json.parseToJsonElement(out.toString(Charsets.UTF_8).trim()).jsonObject
            .getValue("profiles").jsonArray
            .first { it.jsonObject.getValue("name").jsonPrimitive.content == "work" }.jsonObject
    }

    @Test
    fun `a profile that names no algorithm lists xtra_algorithm_stored false and the effective aes-gcm`() {
        val p = listedWork("")
        assertEquals(false, p.getValue("xtra_algorithm_stored").jsonPrimitive.boolean)
        assertEquals("aes-gcm", p.getValue("xtra_algorithm").jsonPrimitive.content)
    }

    @Test
    fun `a blank xtra_algorithm lists xtra_algorithm_stored false`() {
        val p = listedWork("xtra_algorithm = \"  \"\n")
        assertEquals(false, p.getValue("xtra_algorithm_stored").jsonPrimitive.boolean)
        assertEquals("aes-gcm", p.getValue("xtra_algorithm").jsonPrimitive.content)
    }

    @Test
    fun `each named algorithm lists xtra_algorithm_stored true and its own name`() {
        for (name in listOf("aes-gcm", "aes-gcm-sym", "age-v1", "tink-aes-gcm")) {
            val p = listedWork("xtra_algorithm = \"$name\"\n")
            assertEquals(true, p.getValue("xtra_algorithm_stored").jsonPrimitive.boolean, name)
            assertEquals(name, p.getValue("xtra_algorithm").jsonPrimitive.content, name)
        }
    }

    @Test
    fun `a mixed case algorithm is stored and reported by its canonical name`() {
        val p = listedWork("xtra_algorithm = \"AGE-V1\"\n")
        assertEquals(true, p.getValue("xtra_algorithm_stored").jsonPrimitive.boolean)
        assertEquals("age-v1", p.getValue("xtra_algorithm").jsonPrimitive.content)
    }

    @Test
    fun `the existing profile list fields are unchanged beside xtra_algorithm_stored`() {
        val p = listedWork("xtra_encryption = true\nxtra_algorithm = \"aes-gcm-sym\"\n")
        assertEquals(JsonPrimitive("work"), p.getValue("name"))
        assertEquals(JsonPrimitive("localfs"), p.getValue("type"))
        assertEquals(JsonPrimitive("mount"), p.getValue("mode"))
        assertEquals(JsonPrimitive(true), p.getValue("xtra_encryption"))
        assertEquals(JsonPrimitive("aes-gcm-sym"), p.getValue("xtra_algorithm"))
        for (k in listOf("mount_root", "auth", "auth_reason", "profile_dir", "account")) {
            assertEquals(true, p.containsKey(k), k)
        }
        assertEquals(false, p.containsKey("sync_root"), "a mount profile lists no sync_root (#1413)")
    }
}
