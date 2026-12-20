package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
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
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1413 item 1 (contract level 39): `profile list` prints no `sync_root` for a mount profile. The JSON names its root
 * `mount_root` only and the text listing shows it in a ROOT column beside the mode; a mirror profile keeps `sync_root`.
 * The config key stays `sync_root`, because it holds the mount profile's local root.
 */
class ProfileListMountRootTest {
    private lateinit var dir: Path
    private val out = ByteArrayOutputStream()
    private val originalOut = System.out

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("profile-list-mount-root")
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        Files.writeString(
            dir.resolve("config.toml"),
            """
            [general]

            [providers.work]
            type = "localfs"
            mode = "mount"
            root_path = "/tmp/work"
            sync_root = "/tmp/work-root"

            [providers.home]
            type = "localfs"
            mode = "mirror"
            root_path = "/tmp/home"
            sync_root = "/tmp/home-root"
            """.trimIndent() + "\n",
        )
    }

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        dir.toFile().deleteRecursively()
    }

    private fun run(vararg args: String): String {
        out.reset()
        assertEquals(0, CommandLine(Main()).execute("-c", dir.toString(), *args))
        System.out.flush()
        return out.toString(Charsets.UTF_8)
    }

    private fun listed(name: String): JsonObject =
        Json.parseToJsonElement(run("profile", "list", "--json").trim()).jsonObject.getValue("profiles").jsonArray
            .first { it.jsonObject.getValue("name").jsonPrimitive.content == name }
            .jsonObject

    @Test
    fun `issue1413 profile list --json prints no sync_root for a mount profile and keeps it for a mirror`() {
        val work = listed("work")
        assertFalse("sync_root" in work, "a mount profile has no sync root on the wire: $work")
        assertEquals("/tmp/work-root", work.getValue("mount_root").jsonPrimitive.content)

        val home = listed("home")
        assertEquals("/tmp/home-root", home.getValue("sync_root").jsonPrimitive.content)
        assertFalse("mount_root" in home, "a mirror profile has a sync root, not a mount root: $home")
    }

    @Test
    fun `issue1413 the text profile list shows each root under ROOT beside its mode, with no SYNC ROOT heading`() {
        val lines = run("profile", "list").lines()

        assertFalse(lines.any { "SYNC ROOT" in it }, lines.joinToString("\n"))
        val header = lines.first { it.startsWith("PROFILE") }
        assertTrue(Regex("""^PROFILE\s+TYPE\s+MODE\s+ROOT\s+AUTH""").containsMatchIn(header), header)
        val work = lines.first { it.startsWith("work ") }
        assertTrue(Regex("""^work\s+localfs\s+mount\s+/tmp/work-root\s""").containsMatchIn(work), work)
        val home = lines.first { it.startsWith("home ") }
        assertTrue(Regex("""^home\s+localfs\s+mirror\s+/tmp/home-root\s""").containsMatchIn(home), home)
    }
}
