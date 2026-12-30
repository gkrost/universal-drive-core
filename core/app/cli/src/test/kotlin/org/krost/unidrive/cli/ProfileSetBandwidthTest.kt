package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.sync.BandwidthLimits
import org.krost.unidrive.sync.SyncConfig
import org.krost.unidrive.sync.bandwidthLimits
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

/** #1445: `profile set` for the two byte-rate caps, driven through the real command line against a temp config directory. */
class ProfileSetBandwidthTest {
    private lateinit var dir: Path
    private val out = ByteArrayOutputStream()
    private val err = ByteArrayOutputStream()
    private val originalOut = System.out
    private val originalErr = System.err

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("profile-bandwidth")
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

    private fun writeConfig(text: String) = Files.writeString(configFile, text)

    private val oneProfile =
        """
        [providers.work]
        type = "localfs"
        mode = "mount"
        root_path = "/tmp/work"
        sync_root = "/tmp/work-root"
        """.trimIndent() + "\n"

    private fun run(vararg args: String): Int {
        out.reset()
        err.reset()
        val code = CommandLine(Main()).execute("-c", dir.toString(), *args)
        System.out.flush()
        System.err.flush()
        return code
    }

    private fun config(): String = Files.readString(configFile)

    /** stdout must be exactly one JSON object: anything else on it breaks a front-end's parser. */
    private fun json(): JsonObject {
        val text = out.toString(Charsets.UTF_8).trim()
        assertEquals(1, text.lines().size, "stdout must be a single line of JSON, was: $text")
        return Json.parseToJsonElement(text).jsonObject
    }

    private fun stderr(): String = err.toString(Charsets.UTF_8)

    @Test
    fun `set stores each cap, the config reads it back, and unset restores the file`() {
        writeConfig(oneProfile)

        assertEquals(0, run("profile", "set", "work", "max_download_kbps", "2048", "--json"), stderr())
        val r = json()
        assertEquals(2048, r.getValue("value").jsonPrimitive.int)
        assertEquals(JsonNull, r.getValue("previous"), "unset before, so no made-up default")
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon reads it at start")
        assertEquals(0, run("profile", "set", "work", "max_upload_kbps", "0", "--json"), stderr())
        assertEquals(BandwidthLimits(downloadKib = 2048, uploadKib = 0), SyncConfig.parse(config(), "work").bandwidthLimits("work"))

        for (key in listOf("max_download_kbps", "max_upload_kbps")) assertEquals(0, run("profile", "set", "work", key, "--unset", "--json"), stderr())
        assertEquals(oneProfile, config())
    }

    @Test
    fun `a value that is not a whole number from 0 on is refused and changes nothing`() {
        writeConfig(oneProfile)
        for (key in listOf("max_download_kbps", "max_upload_kbps")) {
            for (bad in listOf("-1", "ten", "", "1.5", "2147483648")) {
                // "--" so a leading minus is a value, not an option.
                assertEquals(1, run("profile", "set", "--json", "work", key, "--", bad), "$key '$bad'")
                assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "$key '$bad'")
                assertTrue(key in json().getValue("message").jsonPrimitive.content, "the refusal names $key")
            }
        }
        assertEquals(oneProfile, config())
    }
}
