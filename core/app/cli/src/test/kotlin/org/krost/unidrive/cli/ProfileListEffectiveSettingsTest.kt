package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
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
import kotlin.test.assertEquals

/** #1681: `profile list --json` reports the transfer budget and `verify_integrity` that apply, not only the configured ones. */
class ProfileListEffectiveSettingsTest {
    private lateinit var dir: Path
    private val out = ByteArrayOutputStream()
    private val originalOut = System.out

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("profile-list-effective")
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
    }

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        dir.toFile().deleteRecursively()
    }

    private fun profile(
        name: String,
        type: String,
        extra: String = "",
    ) = "[providers.$name]\ntype = \"$type\"\nmode = \"mount\"\n$extra\n"

    private fun listed(config: String): Map<String, JsonObject> {
        Files.writeString(dir.resolve("config.toml"), config)
        out.reset()
        assertEquals(0, CommandLine(Main()).execute("-c", dir.toString(), "profile", "list", "--json"))
        System.out.flush()
        return Json
            .parseToJsonElement(out.toString(Charsets.UTF_8).trim())
            .jsonObject
            .getValue("profiles")
            .jsonArray
            .map { it.jsonObject }
            .associateBy { it.getValue("name").jsonPrimitive.content }
    }

    private fun JsonObject.text(member: String): String = getValue(member).toString()

    @Test
    fun `a value above the provider's cap is capped and one below it is kept`() {
        val profiles =
            listed(
                profile("capped", "internxt", "max_concurrent_transfers = 8") +
                    profile("uncapped", "onedrive", "max_concurrent_transfers = 2") +
                    profile("unset", "onedrive"),
            )

        val capped = profiles.getValue("capped")
        assertEquals("8", capped.text("max_concurrent_transfers"), "the configured value stays as typed")
        assertEquals("4", capped.text("max_concurrent_transfers_effective"))
        assertEquals("4", capped.text("max_concurrent_transfers_cap"))
        val uncapped = profiles.getValue("uncapped")
        assertEquals("2", uncapped.text("max_concurrent_transfers_effective"))
        assertEquals("8", uncapped.text("max_concurrent_transfers_cap"))
        val unset = profiles.getValue("unset")
        assertEquals("8", unset.text("max_concurrent_transfers_effective"))
    }

    @Test
    fun `verify_integrity is inherited from general and the profile's own value wins`() {
        val profiles =
            listed(
                "[general]\nverify_integrity = true\n\n" +
                    profile("inherits", "localfs") +
                    profile("own", "localfs", "verify_integrity = false"),
            )

        assertEquals(JsonNull, profiles.getValue("inherits").getValue("verify_integrity"))
        assertEquals("true", profiles.getValue("inherits").text("verify_integrity_effective"))
        assertEquals("false", profiles.getValue("own").text("verify_integrity_effective"))
        assertEquals("false", listed(profile("plain", "localfs")).getValue("plain").text("verify_integrity_effective"))
    }

    @Test
    fun `each direction's byte-rate cap is the profile's own, else general's, else the shared one`() {
        val profiles =
            listed(
                "[general]\nmax_bandwidth_kbps = 100\nmax_download_kbps = 200\n\n" +
                    profile("inherits", "localfs") +
                    profile("own", "localfs", "max_download_kbps = 0\nmax_upload_kbps = 30"),
            )

        fun caps(name: String) = listOf("max_download_kbps", "max_download_kbps_effective", "max_upload_kbps", "max_upload_kbps_effective").map { profiles.getValue(name).text(it) }
        assertEquals(listOf("null", "200", "null", "100"), caps("inherits"))
        assertEquals(listOf("0", "0", "30", "30"), caps("own"), "0 is no cap")
        assertEquals("0", listed(profile("plain", "localfs")).getValue("plain").text("max_upload_kbps_effective"))
        // The daemon refuses to start on a negative value, so nothing runs at it.
        assertEquals(JsonNull, listed(profile("bad", "localfs", "max_upload_kbps = -1")).getValue("bad").getValue("max_upload_kbps_effective"))
    }

    @Test
    fun `what cannot be known is null`() {
        val profiles =
            listed(profile("odd", "nosuchprovider") + profile("bad", "localfs", "max_concurrent_transfers = 0"))

        assertEquals(JsonNull, profiles.getValue("odd").getValue("max_concurrent_transfers_effective"))
        assertEquals(JsonNull, profiles.getValue("odd").getValue("max_concurrent_transfers_cap"))
        // The daemon refuses to start on an out-of-range value, so nothing runs at it.
        assertEquals(JsonNull, profiles.getValue("bad").getValue("max_concurrent_transfers_effective"))
        assertEquals("8", profiles.getValue("bad").text("max_concurrent_transfers_cap"))
    }
}
