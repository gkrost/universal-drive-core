package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import org.krost.unidrive.auth.CredentialProtectors
import org.krost.unidrive.engine.NameKey
import org.krost.unidrive.sync.ConfigSecrets
import org.krost.unidrive.sync.SyncConfig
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
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * `profile list --json` and `profile set`: the machine-readable account surface for scripts and
 * front-ends. Every test drives the real command line against a temp config directory with no
 * console (the JVM under Gradle has none), the way a front-end or CI calls it, and none of them
 * may start a daemon or leave anything but config.toml behind.
 */
class ProfileJsonCommandTest {
    private val realListRoot = XtraEnableProbe.listRoot
    private lateinit var dir: Path
    private val out = ByteArrayOutputStream()
    private val err = ByteArrayOutputStream()
    private val originalOut = System.out
    private val originalErr = System.err
    private val originalIn = System.`in`

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("profile-json")
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(err, true, Charsets.UTF_8))
        XtraEnableProbe.listRoot = { _, _ -> emptyList() }
    }

    @AfterTest
    fun tearDown() {
        XtraEnableProbe.listRoot = realListRoot
        System.setOut(originalOut)
        System.setErr(originalErr)
        System.setIn(originalIn)
        dir.toFile().deleteRecursively()
    }

    private val configFile: Path get() = dir.resolve("config.toml")

    private fun writeConfig(text: String) = Files.writeString(configFile, text)

    /**
     * The file's logical text: with at-rest protection (issue#786) a config write protects the secret
     * fields, so the byte-for-byte assertions decode them back. On a host without a protector this is
     * the raw text; on one with a protector the decoded text is byte-identical to what went in.
     */
    private fun config(): String {
        val onDisk = Files.readString(configFile)
        val protector = CredentialProtectors.atRestDefaultOrNull() ?: return onDisk
        val parsed = SyncConfig.parseRaw(onDisk)
        val lines = onDisk.split("\n").toMutableList()
        var section: String? = null
        val header = Regex("""^\s*\[([^\]]+)]""")
        val fieldLine = Regex("""(\s*)(access_key_id|secret_access_key|password|client_id|client_secret)(\s*=\s*")((?:[^"\\]|\\.)*)(")""")
        for (i in lines.indices) {
            header.matchEntire(lines[i])?.groupValues?.get(1)?.trim()?.let { section = it }
            val profileName = section?.takeIf { it.startsWith("providers.") }?.substringAfter("providers.")?.substringBefore('.') ?: continue
            val m = fieldLine.matchEntire(lines[i].trimStart()) ?: continue
            val decoded = ConfigSecrets.decode(parsed.providers[profileName], profileName, configFile, protector)
            val plain =
                when (m.groupValues[2]) {
                    "access_key_id" -> decoded?.access_key_id
                    "secret_access_key" -> decoded?.secret_access_key
                    "password" -> decoded?.password
                    "client_id" -> decoded?.client_id
                    else -> decoded?.client_secret
                } ?: continue
            lines[i] =
                m.groupValues[1] + m.groupValues[2] + m.groupValues[3] +
                    plain.replace("\\", "\\\\").replace("\"", "\\\"") + m.groupValues[5]
        }
        return lines.joinToString("\n")
    }

    private fun run(vararg args: String): Int {
        out.reset()
        err.reset()
        val code = CommandLine(Main()).execute("-c", dir.toString(), *args)
        System.out.flush()
        System.err.flush()
        return code
    }

    private fun stdin(text: String) = System.setIn(text.toByteArray(Charsets.UTF_8).inputStream())

    private fun listed(name: String): JsonObject {
        assertEquals(0, run("profile", "list", "--json"))
        return json().getValue("profiles").jsonArray.first { it.jsonObject["name"]!!.jsonPrimitive.content == name }.jsonObject
    }

    private fun stdout(): String = out.toString(Charsets.UTF_8)

    private fun stderr(): String = err.toString(Charsets.UTF_8)

    /** stdout must be exactly one JSON object: anything else on it breaks a front-end's parser. */
    private fun json(): JsonObject {
        val text = stdout().trim()
        assertEquals(1, text.lines().size, "stdout must be a single line of JSON, was: $text")
        return Json.parseToJsonElement(text).jsonObject
    }

    private val twoProfiles =
        """
        [general]
        default_profile = "work"

        [providers.work]
        type = "localfs"
        mode = "mount"
        label = "Work drive"
        root_path = "/tmp/work"
        sync_root = "/tmp/work-root"
        sync_path = ["/a", "/b"]
        hydration_cache_max_bytes = 1024
        daemon_poll_seconds = 30

        [providers.old]
        type = "localfs"
        root_path = "/tmp/old"
        password = "hunter2-secret"
        """.trimIndent() + "\n"

    @Test
    fun `a mount profile in the list carries mount_root and no sync_root, a modeless one sync_root and no mount_root`() {
        writeConfig(twoProfiles)

        val work = listed("work")
        assertFalse("sync_root" in work, "#1413: a mount profile lists no sync_root")
        assertEquals(Path.of("/tmp/work-root").toAbsolutePath().toString(), work.getValue("mount_root").jsonPrimitive.content)
        assertFalse("mount_root" in listed("old"))
    }

    // -- profile default -------------------------------------------------------------

    private val oddConfig =
        "# my config\r\n[general]\r\n  poll_interval   =   60 # keep\r\ndefault_profile=\"work\"\r\nother = 1\r\n\r\n" +
            "[providers.work]\r\ntype = \"localfs\"\r\nroot_path = \"/w\"\r\n\r\n[providers.other]\r\ntype = \"localfs\"\r\nroot_path   =   \"/o\" # c\r\n"

    @Test
    fun `default changes only the default_profile line and reports the previous one`() {
        writeConfig(oddConfig)

        assertEquals(0, run("profile", "default", "other", "--json"), stderr())

        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals("other", r.getValue("default_profile").jsonPrimitive.content)
        assertEquals("work", r.getValue("previous").jsonPrimitive.content)
        assertEquals(oddConfig.replace("default_profile=\"work\"", "default_profile = \"other\""), config())
    }

    @Test
    fun `default sets the key when none exists and clear removes it, keeping every other line`() {
        val text = "# c\n[general]\n  poll_interval   =   60\n\n[providers.work]\ntype = \"localfs\"\nroot_path = \"/w\" # i\n"
        writeConfig(text)

        assertEquals(0, run("profile", "default", "work", "--json"), stderr())
        assertEquals(JsonNull, json().getValue("previous"))
        assertEquals(text.replace("[general]\n", "[general]\ndefault_profile = \"work\"\n"), config())

        assertEquals(0, run("profile", "default", "--clear", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals(JsonNull, r.getValue("default_profile"))
        assertEquals("work", r.getValue("previous").jsonPrimitive.content)
        assertEquals(text, config())

        assertEquals(0, run("profile", "default", "--clear", "--json"), "clearing nothing is not an error")
        assertEquals(JsonNull, json().getValue("previous"))
        assertEquals(text, config())
    }

    @Test
    fun `default clear keeps CRLF and the other sections byte for byte`() {
        writeConfig(oddConfig)

        assertEquals(0, run("profile", "default", "--clear", "--json"), stderr())

        assertEquals(oddConfig.replace("default_profile=\"work\"\r\n", ""), config())
    }

    @Test
    fun `default refuses an unknown or invalid name and changes nothing`() {
        writeConfig(twoProfiles)
        val before = config()

        assertEquals(1, run("profile", "default", "nope", "--json"))
        assertFalse(json().getValue("ok").jsonPrimitive.boolean)
        assertEquals("profile_not_found", json().getValue("error").jsonPrimitive.content)

        assertEquals(1, run("profile", "default", "../etc", "--json"))
        assertEquals("invalid_profile_name", json().getValue("error").jsonPrimitive.content)

        assertEquals(1, run("profile", "default", "--json"))
        assertEquals("missing_value", json().getValue("error").jsonPrimitive.content)

        assertEquals(1, run("profile", "default", "work", "--clear", "--json"))
        assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content)

        assertEquals(before, config())
    }

    @Test
    fun `default without a config is refused and starts nothing`() {
        assertEquals(1, run("profile", "default", "work", "--json"))
        assertEquals("config_not_found", json().getValue("error").jsonPrimitive.content)
        assertEquals(emptyList(), Files.list(dir).use { s -> s.map { it.fileName.toString() }.toList() })
    }

    @Test
    fun `default in plain mode prints the result and a refusal goes to stderr`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "default", "old"))
        assertTrue("old" in stdout(), stdout())

        assertEquals(1, run("profile", "default", "nope"))
        assertEquals("", stdout())
        assertTrue("nope" in stderr(), stderr())
    }

    // -- profile list --json -----------------------------------------------------

    @Test
    fun `list --json shows the stored account name, null when none was kept`() {
        writeConfig(twoProfiles)
        Files.createDirectories(dir.resolve("work"))
        org.krost.unidrive.AccountName.write(dir.resolve("work"), "Ada Lovelace")

        assertEquals(0, run("profile", "list", "--json"))

        val profiles = json().getValue("profiles").jsonArray.map { it.jsonObject }
        assertEquals("Ada Lovelace", profiles.first { it["name"]!!.jsonPrimitive.content == "work" }.getValue("account").jsonPrimitive.content)
        assertEquals(JsonNull, profiles.first { it["name"]!!.jsonPrimitive.content == "old" }.getValue("account"))
    }

    @Test
    fun `list --json reports every profile with unknown values as null and no secrets`() {
        writeConfig(twoProfiles)
        val before = config()

        assertEquals(0, run("profile", "list", "--json"))

        val root = json()
        assertEquals("work", root.getValue("default_profile").jsonPrimitive.content)
        val profiles = root.getValue("profiles").jsonArray
        assertEquals(listOf("old", "work"), profiles.map { it.jsonObject.getValue("name").jsonPrimitive.content })

        val work = profiles.first { it.jsonObject["name"]!!.jsonPrimitive.content == "work" }.jsonObject
        assertEquals("localfs", work.getValue("type").jsonPrimitive.content)
        assertEquals("mount", work.getValue("mode").jsonPrimitive.content)
        assertEquals("Work drive", work.getValue("label").jsonPrimitive.content)
        assertEquals(Path.of("/tmp/work-root").toAbsolutePath().toString(), work.getValue("mount_root").jsonPrimitive.content)
        assertEquals(listOf("/a", "/b"), work.getValue("sync_path").jsonArray.map { it.jsonPrimitive.content })
        assertEquals(1024L, work.getValue("hydration_cache_max_bytes").jsonPrimitive.long)
        assertEquals(30L, work.getValue("daemon_poll_seconds").jsonPrimitive.long)
        assertTrue(work.getValue("auth").jsonPrimitive.content in setOf("ok", "expired", "none"))

        // A modeless profile is reported as such, and unset keys are null, never a default.
        val old = profiles.first { it.jsonObject["name"]!!.jsonPrimitive.content == "old" }.jsonObject
        assertEquals(JsonNull, old.getValue("mode"))
        assertEquals(JsonNull, old.getValue("label"))
        assertEquals(JsonNull, old.getValue("sync_path"))
        assertEquals(JsonNull, old.getValue("hydration_cache_max_bytes"))
        assertEquals(JsonNull, old.getValue("daemon_poll_seconds"))

        assertFalse("hunter2-secret" in stdout(), "a credential must never reach the JSON")
        assertEquals(before, config(), "list is read-only")
    }

    // unidrive-cli#387: a profile without credentials says why and the folder the engine looked in (the table and the JSON).
    private val noCredentialsConfig = "[general]\n[providers.nocreds]\ntype = \"internxt\"\nsync_root = \"/tmp/nocreds-root\"\n"

    @Test
    fun `list --json says why a profile has no credentials and the folder it looked in`() {
        writeConfig(noCredentialsConfig)

        val profile = listed("nocreds")

        assertEquals("none", profile.getValue("auth").jsonPrimitive.content)
        assertEquals("no_credentials", profile.getValue("auth_reason").jsonPrimitive.content)
        assertEquals(dir.resolve("nocreds").toString(), profile.getValue("profile_dir").jsonPrimitive.content)
    }

    @Test
    fun `list prints the folder a profile without credentials looked in`() {
        writeConfig(noCredentialsConfig)

        assertEquals(0, run("profile", "list"))

        assertTrue(stdout().contains("no credentials in ${dir.resolve("nocreds")}"), "the AUTH column must say where it looked; was: ${stdout()}")
    }

    @Test
    fun `list --json without a config file is an empty list, not an error`() {
        assertEquals(0, run("profile", "list", "--json"))
        val root = json()
        assertEquals(JsonNull, root.getValue("default_profile"))
        assertEquals(JsonArray(emptyList()), root.getValue("profiles"))
        assertEquals(listOf<String>(), Files.list(dir).use { s -> s.map { it.fileName.toString() }.toList() }, "nothing is created")
    }

    @Test
    fun `list --json on an unparsable config is a machine-readable error that quotes nothing`() {
        writeConfig("[providers.x]\ntype = \"localfs\"\npassword = \"hunter2-secret\"\nbroken = = =\n")

        assertEquals(1, run("profile", "list", "--json"))

        val root = json()
        assertFalse(root.getValue("ok").jsonPrimitive.boolean)
        assertEquals("config_invalid", root.getValue("error").jsonPrimitive.content)
        assertFalse("hunter2-secret" in stdout() + stderr())
    }

    @Test
    fun `list without --json still prints the table`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "list"))

        assertTrue("PROFILE" in stdout() && "work" in stdout() && "old" in stdout(), stdout())
    }

    @Test
    fun `list --json still prints the JSON when one sync_root is not a path on this system`() {
        // A NUL is not a path character on any platform (TOML escape; the file itself stays text).
        writeConfig("[providers.bad]\ntype = \"localfs\"\nmode = \"mirror\"\nroot_path = \"/tmp/bad\"\nsync_root = \"a\\u0000b\"\n")

        assertEquals(0, run("profile", "list", "--json"), stderr())

        val profile = json().getValue("profiles").jsonArray.single().jsonObject
        assertEquals("bad", profile.getValue("name").jsonPrimitive.content)
        assertTrue(profile.getValue("auth").jsonPrimitive.content in setOf("ok", "expired", "none"))
    }

    // -- profile set ---------------------------------------------------------------

    @Test
    fun `set label with control characters keeps config toml valid and reads back unchanged`() {
        writeConfig(twoProfiles)
        val label = "a\u0001b\u007fc\td"

        assertEquals(0, run("profile", "set", "work", "label", label, "--json"), stderr())

        assertEquals(label, json().getValue("value").jsonPrimitive.content)
        assertTrue(config().none { (it < ' ' && it != '\n' && it != '\r') || it == '\u007f' }, "raw control characters in config.toml")
        run("profile", "list", "--json")
        val work = json().getValue("profiles").jsonArray.first { it.jsonObject["name"]!!.jsonPrimitive.content == "work" }
        assertEquals(label, work.jsonObject.getValue("label").jsonPrimitive.content)
    }

    @Test
    fun `set label writes the label, keeps the id and the folders, and needs no restart`() {
        writeConfig(twoProfiles)
        Files.createDirectory(dir.resolve("work"))

        assertEquals(0, run("profile", "set", "work", "label", "Büro \"Laufwerk\" \\ 1", "--json"))

        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals("work", r.getValue("profile").jsonPrimitive.content)
        assertEquals("label", r.getValue("key").jsonPrimitive.content)
        assertEquals("Büro \"Laufwerk\" \\ 1", r.getValue("value").jsonPrimitive.content)
        assertEquals("Work drive", r.getValue("previous").jsonPrimitive.content)
        assertFalse(r.getValue("restart_required").jsonPrimitive.boolean)

        // Stored as typed, read back through the same parser the engine uses, id untouched.
        assertTrue("[providers.work]" in config())
        assertTrue(Files.isDirectory(dir.resolve("work")), "changing a label renames no folder")
        run("profile", "list", "--json")
        val work = json().getValue("profiles").jsonArray.first { it.jsonObject["name"]!!.jsonPrimitive.content == "work" }
        assertEquals("Büro \"Laufwerk\" \\ 1", work.jsonObject.getValue("label").jsonPrimitive.content)
    }

    @Test
    fun `set on an engine key says to restart the daemon`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "daemon_poll_seconds", "120", "--json"))

        val r = json()
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean)
        assertTrue("restart the daemon" in r.getValue("message").jsonPrimitive.content.lowercase())
        assertEquals(120L, r.getValue("value").jsonPrimitive.long)
        assertEquals(30L, r.getValue("previous").jsonPrimitive.long)
        assertTrue("daemon_poll_seconds = 120" in config())
        assertFalse("daemon_poll_seconds = 30" in config())
    }

    @Test
    fun `set sync_path takes one path or a JSON list and validates the entries`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "sync_path", "/only", "--json"))
        assertEquals(listOf("/only"), json().getValue("value").jsonArray.map { it.jsonPrimitive.content })
        assertTrue("sync_path = \"/only\"" in config())

        assertEquals(0, run("profile", "set", "work", "sync_path", "[\"/x\",\"/y z\"]", "--json"))
        assertEquals(listOf("/x", "/y z"), json().getValue("value").jsonArray.map { it.jsonPrimitive.content })

        val before = config()
        for (bad in listOf("relative", "/a/../b", "[]", "[1]", "[\"/ok\", \"nope\"]", "")) {
            assertEquals(1, run("profile", "set", "work", "sync_path", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(before, config(), "a refused value changes nothing")
    }

    @Test
    fun `set refuses a number out of range or not a number`() {
        writeConfig(twoProfiles)
        val before = config()
        for ((key, bad) in listOf(
            "hydration_cache_max_bytes" to "lots",
            "hydration_cache_max_bytes" to "1.5",
            "daemon_poll_seconds" to "1.5",
            "daemon_poll_seconds" to "99999999999",
        )) {
            // "--" so a leading minus is a value, not an option.
            assertEquals(1, run("profile", "set", "--json", "work", key, "--", bad), "$key=$bad")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "$key=$bad")
        }
        assertEquals(before, config())
    }

    @Test
    fun `a negative hydration_cache_max_bytes disables the cache, and 0 stays unlimited`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "--json", "work", "hydration_cache_max_bytes", "--", "-1"))
        val disabled = json()
        assertEquals(-1L, disabled.getValue("value").jsonPrimitive.long)
        assertEquals(1024L, disabled.getValue("previous").jsonPrimitive.long)
        assertEquals(-1L, SyncConfig.parse(config(), "work").hydrationCacheMaxBytes("work"))

        assertEquals(0, run("profile", "set", "--json", "work", "hydration_cache_max_bytes", "0"))
        assertEquals(0L, json().getValue("value").jsonPrimitive.long)
    }

    @Test
    fun `set refuses unknown keys with a token and changes nothing`() {
        writeConfig(twoProfiles)
        val before = config()

        assertEquals(1, run("profile", "set", "work", "colour", "blue", "--json"))

        val r = json()
        assertFalse(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals("unknown_key", r.getValue("error").jsonPrimitive.content)
        assertTrue("label" in r.getValue("message").jsonPrimitive.content, "the reply names the settable keys")
        assertEquals(before, config())
    }

    @Test
    fun `set refuses fixed keys and credentials without echoing the value`() {
        writeConfig(twoProfiles)
        val before = config()
        for (key in listOf("type", "mode", "sync_root", "password", "secret_access_key", "client_secret")) {
            assertEquals(1, run("profile", "set", "work", key, "SECRET-VALUE-123", "--json"), key)
            assertEquals("key_not_settable", json().getValue("error").jsonPrimitive.content, key)
            assertFalse("SECRET-VALUE-123" in stdout() + stderr(), "the refusal must not echo the value ($key)")
        }
        assertEquals(before, config())
    }

    @Test
    fun `set reports a missing profile, config, value and an invalid profile name by token`() {
        assertEquals(1, run("profile", "set", "work", "label", "x", "--json"))
        assertEquals("config_not_found", json().getValue("error").jsonPrimitive.content)

        writeConfig(twoProfiles)
        assertEquals(1, run("profile", "set", "nope", "label", "x", "--json"))
        assertEquals("profile_not_found", json().getValue("error").jsonPrimitive.content)

        assertEquals(1, run("profile", "set", "work", "label", "--json"))
        assertEquals("missing_value", json().getValue("error").jsonPrimitive.content)

        assertEquals(1, run("profile", "set", "../etc", "label", "x", "--json"))
        assertEquals("invalid_profile_name", json().getValue("error").jsonPrimitive.content)
    }

    @Test
    fun `set --unset removes the key and reads back as null`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "label", "--unset", "--json"))

        val r = json()
        assertEquals(JsonNull, r.getValue("value"))
        assertEquals("Work drive", r.getValue("previous").jsonPrimitive.content)
        assertFalse("label" in config().substringAfter("[providers.work]").substringBefore("[providers.old]"))
    }

    @Test
    fun `set keeps comments, other sections and the sub-table layout`() {
        writeConfig(
            "# my config\n[general]\n\n[providers.work]\ntype = \"localfs\"\nmode = \"mirror\"\nroot_path = \"/r\" # inline\n\n" +
                "[providers.work.pin_patterns]\ninclude = [\"*.md\"]\n\n[providers.other]\ntype = \"localfs\"\nroot_path = \"/o\"\n",
        )

        assertEquals(0, run("profile", "set", "work", "label", "L", "--json"))

        val expected =
            "# my config\n[general]\n\n[providers.work]\ntype = \"localfs\"\nmode = \"mirror\"\nroot_path = \"/r\" # inline\nlabel = \"L\"\n\n" +
                "[providers.work.pin_patterns]\ninclude = [\"*.md\"]\n\n[providers.other]\ntype = \"localfs\"\nroot_path = \"/o\"\n"
        assertEquals(expected, config())
    }

    @Test
    fun `set leaves a key that spans several lines alone`() {
        val text = "[providers.work]\ntype = \"localfs\"\nroot_path = \"/r\"\nsync_path = [\n  \"/a\",\n  \"/b\",\n]\n"
        writeConfig(text)

        assertEquals(1, run("profile", "set", "work", "sync_path", "/c", "--json"))

        assertEquals("unsupported_layout", json().getValue("error").jsonPrimitive.content)
        assertEquals(text, config())
    }

    @Test
    fun `set in plain mode prints the restart hint, and a refusal goes to stderr`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "hydration_cache_max_bytes", "0"))
        assertTrue("restart the daemon" in stdout().lowercase(), stdout())

        assertEquals(1, run("profile", "set", "work", "colour", "blue"))
        assertEquals("", stdout())
        assertTrue("colour" in stderr(), stderr())
    }

    @Test
    fun `the commands leave only config toml behind and start no daemon`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "list", "--json"), "list succeeds")
        assertEquals(0, run("profile", "set", "work", "label", "x", "--json"), "set on an existing profile succeeds")
        assertEquals(1, run("profile", "set", "nope", "label", "x", "--json"), "set on a missing profile is refused")

        val names = Files.list(dir).use { s -> s.map { it.fileName.toString() }.sorted().toList() }
        assertEquals(listOf("config.toml", "config.toml.lock"), names, "no profile folder, socket, token file or temp file appears")
        assertNull(System.console(), "this suite runs the way CI does: without a console")
    }

    // -- profile set / list: the account's ignore keys --------------------------------

    private val withPoll = "daemon_poll_seconds = 30\n"

    @Test
    fun `a profile without the ignore keys lists their defaults`() {
        writeConfig(twoProfiles)

        val work = listed("work")
        assertFalse(work.getValue("honor_gitignore").jsonPrimitive.boolean)
        assertEquals(JsonArray(emptyList()), work.getValue("ignore_rules"))
    }

    @Test
    fun `set honor_gitignore turns it on and off, reports the old value and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "honor_gitignore", "true", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertTrue(r.getValue("value").jsonPrimitive.boolean)
        assertFalse(r.getValue("previous").jsonPrimitive.boolean)
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "honor_gitignore = true\n"), config())
        assertTrue(listed("work").getValue("honor_gitignore").jsonPrimitive.boolean)

        assertEquals(0, run("profile", "set", "work", "honor_gitignore", "false", "--json"), stderr())
        assertTrue(json().getValue("previous").jsonPrimitive.boolean)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "honor_gitignore = false\n"), config())

        assertEquals(0, run("profile", "set", "work", "honor_gitignore", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set honor_gitignore refuses anything but true or false`() {
        writeConfig(twoProfiles)
        for (bad in listOf("yes", "1", "", "maybe")) {
            assertEquals(1, run("profile", "set", "work", "honor_gitignore", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    // -- profile set / list: the X-tra keys ----------------------------------------------------------

    @Test
    fun `a profile without the xtra keys lists their defaults`() {
        writeConfig(twoProfiles)

        val work = listed("work")
        assertFalse(work.getValue("xtra_encryption").jsonPrimitive.boolean)
        assertEquals("aes-gcm", work.getValue("xtra_algorithm").jsonPrimitive.content)
    }

    @Test
    fun `set xtra_encryption turns it on and off, reports the old value and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)
        listOf("xtra.key", "xtra-sym.key").forEach { Files.writeString(dir.resolve(it), "k") }

        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "true", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertTrue(r.getValue("value").jsonPrimitive.boolean)
        assertFalse(r.getValue("previous").jsonPrimitive.boolean)
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon wraps the provider at start")
        assertEquals(twoProfiles.replace(withPoll, withPoll + "xtra_encryption = true\nxtra_algorithm = \"aes-gcm-sym\"\n"), config())
        assertTrue(listed("work").getValue("xtra_encryption").jsonPrimitive.boolean)

        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "false", "--json"), stderr())
        assertTrue(json().getValue("previous").jsonPrimitive.boolean)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "xtra_encryption = false\nxtra_algorithm = \"aes-gcm-sym\"\n"), config())

        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "--unset", "--json"), stderr())
        assertEquals(twoProfiles.replace(withPoll, withPoll + "xtra_algorithm = \"aes-gcm-sym\"\n"), config(), "turning it on named the algorithm")
    }

    @Test
    fun `set xtra_algorithm takes both algorithms, reports the old one and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "age-v1", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals("age-v1", r.getValue("value").jsonPrimitive.content)
        assertEquals("aes-gcm", r.getValue("previous").jsonPrimitive.content)
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon wraps the provider at start")
        assertEquals(twoProfiles.replace(withPoll, withPoll + "xtra_algorithm = \"age-v1\"\n"), config())
        assertEquals("age-v1", listed("work").getValue("xtra_algorithm").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "aes-gcm", "--json"), stderr())
        assertEquals("age-v1", json().getValue("previous").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "tink-aes-gcm", "--json"), stderr())
        assertEquals("tink-aes-gcm", json().getValue("value").jsonPrimitive.content)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "xtra_algorithm = \"tink-aes-gcm\"\n"), config())

        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set xtra_algorithm refuses anything but the two names`() {
        writeConfig(twoProfiles)
        for (bad in listOf("rsa", "age", "3des", "")) {
            assertEquals(1, run("profile", "set", "work", "xtra_algorithm", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    private fun withState() {
        Files.createDirectories(dir.resolve("work"))
        Files.write(dir.resolve("work").resolve("state.db"), byteArrayOf(1, 2, 3))
    }

    private fun errorOf(vararg args: String): String {
        assertEquals(1, run(*args, "--json"), stderr())
        return json().getValue("error").jsonPrimitive.content
    }

    @Test
    fun `set xtra keys on a profile with state is refused unless forced`() {
        writeConfig(twoProfiles)
        Files.writeString(dir.resolve("xtra.key"), "k")
        withState()

        assertEquals("state_present", errorOf("profile", "set", "work", "xtra_encryption", "true"))
        assertTrue(json().getValue("message").jsonPrimitive.content.contains("not re-encrypt"))
        assertEquals("state_present", errorOf("profile", "set", "work", "xtra_algorithm", "age-v1"))
        assertEquals(twoProfiles, config())

        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "true", "--force", "--json"), stderr())
        assertTrue(listed("work").getValue("xtra_encryption").jsonPrimitive.boolean)
    }

    @Test
    fun `set xtra key to the value already in force is allowed with state present`() {
        writeConfig(twoProfiles)
        withState()

        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "false", "--json"), stderr())
        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "aes-gcm", "--json"), stderr())
        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "--unset", "--json"), stderr())
    }

    @Test
    fun `unset of an effective xtra value is refused with state, and allowed once the profile has none`() {
        writeConfig(twoProfiles)
        listOf("xtra.key", "xtra-sym.key").forEach { Files.writeString(dir.resolve(it), "k") }
        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "true", "--json"), stderr())
        withState()

        assertEquals("state_present", errorOf("profile", "set", "work", "xtra_encryption", "--unset"))
        Files.delete(dir.resolve("work").resolve("state.db"))
        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "--unset", "--json"), stderr())
    }

    @Test
    fun `an empty state db does not count as state`() {
        writeConfig(twoProfiles)
        listOf("xtra.key", "xtra-sym.key").forEach { Files.writeString(dir.resolve(it), "k") }
        Files.createDirectories(dir.resolve("work"))
        Files.write(dir.resolve("work").resolve("state.db"), ByteArray(0))

        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "true", "--json"), stderr())
    }

    @Test
    fun `set xtra_encryption true without the aes-gcm key is refused with key_missing and --force does not bypass it`() {
        writeConfig(twoProfiles)

        assertEquals("key_missing", errorOf("profile", "set", "work", "xtra_encryption", "true"))
        assertTrue(json().getValue("message").jsonPrimitive.content.contains("unidrive xtra init"))
        assertEquals("key_missing", errorOf("profile", "set", "work", "xtra_encryption", "true", "--force"))
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set xtra_encryption true needs xtra-age key when the algorithm is age-v1`() {
        writeConfig(twoProfiles.replace(withPoll, withPoll + "xtra_algorithm = \"age-v1\"\n"))
        Files.writeString(dir.resolve("xtra.key"), "k")

        assertEquals("key_missing", errorOf("profile", "set", "work", "xtra_encryption", "true"))
        assertTrue(json().getValue("message").jsonPrimitive.content.contains("xtra init-age"))
        Files.writeString(dir.resolve("xtra-age.key"), "k")
        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "true", "--json"), stderr())
    }

    @Test
    fun `set xtra_algorithm while encryption is on needs the new algorithm's key`() {
        writeConfig(twoProfiles)
        listOf("xtra.key", "xtra-sym.key").forEach { Files.writeString(dir.resolve(it), "k") }
        assertEquals(0, run("profile", "set", "work", "xtra_encryption", "true", "--json"), stderr())

        assertEquals("key_missing", errorOf("profile", "set", "work", "xtra_algorithm", "age-v1"))
        assertTrue(json().getValue("message").jsonPrimitive.content.contains("xtra init-age"))
        Files.writeString(dir.resolve("xtra-age.key"), "k")
        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "age-v1", "--json"), stderr())

        assertEquals("key_missing", errorOf("profile", "set", "work", "xtra_algorithm", "tink-aes-gcm"))
        assertTrue(json().getValue("message").jsonPrimitive.content.contains("xtra init-tink"))
        Files.writeString(dir.resolve("xtra-tink.key"), "k")
        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "tink-aes-gcm", "--json"), stderr())

        // back to aes-gcm: its key is still there
        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "aes-gcm", "--json"), stderr())
    }

    @Test
    fun `set xtra_algorithm with encryption off needs no key`() {
        writeConfig(twoProfiles)
        assertEquals(0, run("profile", "set", "work", "xtra_algorithm", "age-v1", "--json"), stderr())
    }

    @Test
    fun `list reports a hand-written algorithm name normalised`() {
        writeConfig(twoProfiles.replace(withPoll, withPoll + "xtra_algorithm = \" AGE-V1 \"\n"))
        assertEquals("age-v1", listed("work").getValue("xtra_algorithm").jsonPrimitive.content)
    }

    // -- profile set / list: the name of the read-only trash folder --------------------------------

    @Test
    fun `a profile without a trash folder name lists null, never a made-up default`() {
        writeConfig(twoProfiles)

        assertEquals(JsonNull, listed("work").getValue("trash_folder_name"))
    }

    @Test
    fun `set trash_folder_name sets the name a client chose from its language, reports the old one and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "trash_folder_name", "Corbeille", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals("Corbeille", r.getValue("value").jsonPrimitive.content)
        assertEquals(JsonNull, r.getValue("previous"))
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon reads it at start")
        assertEquals(twoProfiles.replace(withPoll, withPoll + "trash_folder_name = \"Corbeille\"\n"), config())
        assertEquals("Corbeille", listed("work").getValue("trash_folder_name").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "trash_folder_name", "  Papelera de reciclaje ", "--json"), stderr())
        assertEquals("Corbeille", json().getValue("previous").jsonPrimitive.content)
        assertEquals("Papelera de reciclaje", json().getValue("value").jsonPrimitive.content, "surrounding blanks are not part of the name")

        assertEquals(0, run("profile", "set", "work", "trash_folder_name", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set trash_folder_name refuses anything that is not one folder name, and changes nothing`() {
        writeConfig(twoProfiles)
        for (bad in listOf("", "  ", ".", "..", "a/b", "a\\b", "a:b", "a*b", "a?b", "end.", "x".repeat(101), "tab\there")) {
            assertEquals(1, run("profile", "set", "work", "trash_folder_name", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    // -- profile set / list: the backups folder ------------------------------------------------------

    @Test
    fun `a profile without the backups keys lists null for the name and the switch`() {
        writeConfig(twoProfiles)

        val work = listed("work")
        assertEquals(JsonNull, work.getValue("backups_folder_name"))
        assertEquals(JsonNull, work.getValue("show_backups"))
    }

    @Test
    fun `set backups_folder_name persists, lists the name and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "backups_folder_name", "Sicherungen", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals("Sicherungen", r.getValue("value").jsonPrimitive.content)
        assertEquals(JsonNull, r.getValue("previous"))
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon reads it at start")
        assertEquals(twoProfiles.replace(withPoll, withPoll + "backups_folder_name = \"Sicherungen\"\n"), config())
        assertEquals("Sicherungen", listed("work").getValue("backups_folder_name").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "backups_folder_name", "  Sauvegardes ", "--json"), stderr())
        assertEquals("Sicherungen", json().getValue("previous").jsonPrimitive.content)
        assertEquals("Sauvegardes", json().getValue("value").jsonPrimitive.content, "surrounding blanks are not part of the name")

        assertEquals(0, run("profile", "set", "work", "backups_folder_name", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set backups_folder_name refuses anything that is not one folder name, and changes nothing`() {
        writeConfig(twoProfiles)
        for (bad in listOf("", "  ", ".", "..", "a/b", "a\\b", "a:b", "a*b", "a?b", "end.", "x".repeat(101), "tab\there")) {
            assertEquals(1, run("profile", "set", "work", "backups_folder_name", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set show_backups persists auto, true and false and lists them`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "show_backups", "auto", "--json"), stderr())
        val r = json()
        assertEquals("auto", r.getValue("value").jsonPrimitive.content)
        assertTrue(r.getValue("value").jsonPrimitive.isString)
        assertEquals(JsonNull, r.getValue("previous"))
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon reads it at start")
        assertEquals(twoProfiles.replace(withPoll, withPoll + "show_backups = \"auto\"\n"), config())
        assertEquals("auto", listed("work").getValue("show_backups").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "show_backups", " TRUE ", "--json"), stderr())
        assertEquals("auto", json().getValue("previous").jsonPrimitive.content)
        assertTrue(json().getValue("value").jsonPrimitive.boolean)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "show_backups = true\n"), config())
        assertTrue(listed("work").getValue("show_backups").jsonPrimitive.boolean)

        assertEquals(0, run("profile", "set", "work", "show_backups", "false", "--json"), stderr())
        assertFalse(json().getValue("value").jsonPrimitive.boolean)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "show_backups = false\n"), config())
        assertFalse(listed("work").getValue("show_backups").jsonPrimitive.boolean)

        assertEquals(0, run("profile", "set", "work", "show_backups", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
        assertEquals(JsonNull, listed("work").getValue("show_backups"))
    }

    @Test
    fun `set show_backups refuses anything but auto, true or false, and changes nothing`() {
        writeConfig(twoProfiles)
        for (bad in listOf("yes", "1", "", "maybe", "on", "auto true")) {
            assertEquals(1, run("profile", "set", "work", "show_backups", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set refuses a backups name equal to the trash folder's effective name, and the reverse`() {
        writeConfig(twoProfiles)

        assertEquals(1, run("profile", "set", "work", "backups_folder_name", "Papierkorb", "--json"), stderr())
        assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content)
        assertTrue("trash_folder_name" in json().getValue("message").jsonPrimitive.content)
        assertEquals(1, run("profile", "set", "work", "backups_folder_name", "  Papierkorb ", "--json"))
        assertTrue("trash_folder_name" in json().getValue("message").jsonPrimitive.content)
        assertEquals(1, run("profile", "set", "work", "trash_folder_name", "Backups", "--json"), stderr())
        assertTrue("backups_folder_name" in json().getValue("message").jsonPrimitive.content)
        if (NameKey.platformFoldsCase) {
            assertEquals(1, run("profile", "set", "work", "backups_folder_name", "papierkorb", "--json"))
            assertTrue("trash_folder_name" in json().getValue("message").jsonPrimitive.content)
        }
        assertEquals(twoProfiles, config())

        assertEquals(0, run("profile", "set", "work", "trash_folder_name", "Corbeille", "--json"), stderr())
        val withTrash = twoProfiles.replace(withPoll, withPoll + "trash_folder_name = \"Corbeille\"\n")
        assertEquals(1, run("profile", "set", "work", "backups_folder_name", "Corbeille", "--json"))
        assertTrue("trash_folder_name" in json().getValue("message").jsonPrimitive.content)
        assertEquals(withTrash, config())

        assertEquals(0, run("profile", "set", "work", "backups_folder_name", "Sicherungen", "--json"), stderr())
        val withBoth =
            withTrash.replace(
                "trash_folder_name = \"Corbeille\"\n",
                "trash_folder_name = \"Corbeille\"\nbackups_folder_name = \"Sicherungen\"\n",
            )
        assertEquals(withBoth, config())
        assertEquals(1, run("profile", "set", "work", "trash_folder_name", "Sicherungen", "--json"))
        assertTrue("backups_folder_name" in json().getValue("message").jsonPrimitive.content)
        assertEquals(withBoth, config())
    }

    @Test
    fun `unsetting a folder name is refused when the default would match the other root`() {
        writeConfig(twoProfiles)
        assertEquals(0, run("profile", "set", "work", "trash_folder_name", "Corbeille", "--json"), stderr())
        assertEquals(0, run("profile", "set", "work", "backups_folder_name", "Papierkorb", "--json"), stderr())
        val trashWouldCollide = config()
        assertEquals(1, run("profile", "set", "work", "trash_folder_name", "--unset", "--json"), stderr())
        assertTrue("backups_folder_name" in json().getValue("message").jsonPrimitive.content)
        assertEquals(trashWouldCollide, config())

        assertEquals(0, run("profile", "set", "work", "backups_folder_name", "Sicherungen", "--json"), stderr())
        assertEquals(0, run("profile", "set", "work", "trash_folder_name", "Backups", "--json"), stderr())
        val backupsWouldCollide = config()
        assertEquals(1, run("profile", "set", "work", "backups_folder_name", "--unset", "--json"), stderr())
        assertTrue("trash_folder_name" in json().getValue("message").jsonPrimitive.content)
        assertEquals(backupsWouldCollide, config())
    }

    // -- profile set / list: the Shared view ---------------------------------------------------------

    @Test
    fun `a profile without the Shared keys lists a null name and the default for the view, never a made-up name`() {
        writeConfig(twoProfiles)

        val work = listed("work")
        assertEquals(JsonNull, work.getValue("shared_folder_name"))
        assertEquals(SyncConfig.DEFAULT_SHARED_VIEW, work.getValue("shared_view").jsonPrimitive.boolean)
    }

    @Test
    fun `set shared_folder_name sets the name a client chose from its language, reports the old one and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "shared_folder_name", "Geteilt", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals("Geteilt", r.getValue("value").jsonPrimitive.content)
        assertEquals(JsonNull, r.getValue("previous"))
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon reads it at start")
        assertEquals(twoProfiles.replace(withPoll, withPoll + "shared_folder_name = \"Geteilt\"\n"), config())
        assertEquals("Geteilt", listed("work").getValue("shared_folder_name").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "shared_folder_name", "  Partag\u00e9s ", "--json"), stderr())
        assertEquals("Geteilt", json().getValue("previous").jsonPrimitive.content)
        assertEquals("Partag\u00e9s", json().getValue("value").jsonPrimitive.content, "surrounding blanks are not part of the name")

        assertEquals(0, run("profile", "set", "work", "shared_folder_name", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set shared_folder_name refuses anything that is not one folder name, and changes nothing`() {
        writeConfig(twoProfiles)
        for (bad in listOf("", "  ", ".", "..", "a/b", "a\b", "a:b", "a*b", "a?b", "end.", "x".repeat(101), "tab\there")) {
            assertEquals(1, run("profile", "set", "work", "shared_folder_name", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set shared_view turns the view on and off, reports the old value and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "shared_view", "true", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertTrue(r.getValue("value").jsonPrimitive.boolean)
        assertEquals(SyncConfig.DEFAULT_SHARED_VIEW, r.getValue("previous").jsonPrimitive.boolean)
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon reads it at start")
        assertEquals(twoProfiles.replace(withPoll, withPoll + "shared_view = true\n"), config())
        assertTrue(listed("work").getValue("shared_view").jsonPrimitive.boolean)

        assertEquals(0, run("profile", "set", "work", "shared_view", "false", "--json"), stderr())
        assertTrue(json().getValue("previous").jsonPrimitive.boolean)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "shared_view = false\n"), config())
        assertFalse(listed("work").getValue("shared_view").jsonPrimitive.boolean)

        assertEquals(0, run("profile", "set", "work", "shared_view", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set shared_view refuses anything but true or false, and changes nothing`() {
        writeConfig(twoProfiles)
        for (bad in listOf("yes", "1", "", "maybe")) {
            assertEquals(1, run("profile", "set", "work", "shared_view", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    // -- profile set / list: the Recents view ---------------------------------------------------------

    @Test
    fun `a profile without the Recents keys lists a null name and the defaults for the view and its length`() {
        writeConfig(twoProfiles)

        val work = listed("work")
        assertEquals(JsonNull, work.getValue("recents_folder_name"))
        assertEquals(SyncConfig.DEFAULT_RECENTS_VIEW, work.getValue("recents_view").jsonPrimitive.boolean)
        assertEquals(50, work.getValue("recents_limit").jsonPrimitive.int, "fifty files when unset")
    }

    @Test
    fun `set recents_folder_name sets and clears the name and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "recents_folder_name", "Zuletzt", "--json"), stderr())
        assertEquals("Zuletzt", json().getValue("value").jsonPrimitive.content)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "recents_folder_name = \"Zuletzt\"\n"), config())
        assertEquals("Zuletzt", listed("work").getValue("recents_folder_name").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "recents_folder_name", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set recents_folder_name refuses anything that is not one folder name, and changes nothing`() {
        writeConfig(twoProfiles)
        for (bad in listOf("", "  ", ".", "..", "a/b", "a:b", "end.", "x".repeat(101))) {
            assertEquals(1, run("profile", "set", "work", "recents_folder_name", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set recents_view turns the view on and off and refuses anything but true or false`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "recents_view", "false", "--json"), stderr())
        assertEquals(twoProfiles.replace(withPoll, withPoll + "recents_view = false\n"), config())
        assertFalse(listed("work").getValue("recents_view").jsonPrimitive.boolean)
        assertEquals(0, run("profile", "set", "work", "recents_view", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())

        for (bad in listOf("yes", "1", "", "maybe")) {
            assertEquals(1, run("profile", "set", "work", "recents_view", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set recents_limit takes 1 to 1000 and refuses everything else`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "recents_limit", "200", "--json"), stderr())
        assertEquals(twoProfiles.replace(withPoll, withPoll + "recents_limit = 200\n"), config())
        assertEquals(200, listed("work").getValue("recents_limit").jsonPrimitive.int)
        assertEquals(0, run("profile", "set", "work", "recents_limit", "1000", "--json"), stderr())
        assertEquals(0, run("profile", "set", "work", "recents_limit", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())

        for (bad in listOf("0", "1001", "-1", "ten", "", "1.5")) {
            assertEquals(1, run("profile", "set", "work", "recents_limit", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    // -- profile set / list: the Favorites view -------------------------------------------------------

    @Test
    fun `a profile without the Favorites keys lists a null name and the default for the view`() {
        writeConfig(twoProfiles)

        val work = listed("work")
        assertEquals(JsonNull, work.getValue("favorites_folder_name"))
        assertEquals(SyncConfig.DEFAULT_FAVORITES_VIEW, work.getValue("favorites_view").jsonPrimitive.boolean)
    }

    @Test
    fun `set favorites_folder_name sets and clears the name and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "favorites_folder_name", "Favoriten", "--json"), stderr())
        assertEquals("Favoriten", json().getValue("value").jsonPrimitive.content)
        assertEquals(twoProfiles.replace(withPoll, withPoll + "favorites_folder_name = \"Favoriten\"\n"), config())
        assertEquals("Favoriten", listed("work").getValue("favorites_folder_name").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "favorites_folder_name", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set favorites_folder_name refuses anything that is not one folder name, and changes nothing`() {
        writeConfig(twoProfiles)
        for (bad in listOf("", "  ", ".", "..", "a/b", "a:b", "end.", "x".repeat(101))) {
            assertEquals(1, run("profile", "set", "work", "favorites_folder_name", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set favorites_view turns the view on and off and refuses anything but true or false`() {
        writeConfig(twoProfiles)

        assertEquals(0, run("profile", "set", "work", "favorites_view", "false", "--json"), stderr())
        assertEquals(twoProfiles.replace(withPoll, withPoll + "favorites_view = false\n"), config())
        assertFalse(listed("work").getValue("favorites_view").jsonPrimitive.boolean)
        assertEquals(0, run("profile", "set", "work", "favorites_view", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())

        for (bad in listOf("yes", "1", "", "maybe")) {
            assertEquals(1, run("profile", "set", "work", "favorites_view", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    // -- profile set / list: the Microsoft authority the profile signs in at ----------------------------------------

    @Test
    fun `a profile without an authority lists null, never a made-up default`() {
        writeConfig(twoProfiles)

        assertEquals(JsonNull, listed("work").getValue("authority_url"))
    }

    @Test
    fun `set authority_url persists the organizations authority, lists it and leaves the rest byte for byte`() {
        writeConfig(twoProfiles)
        val organizations = "https://login.microsoftonline.com/organizations/oauth2/v2.0"

        assertEquals(0, run("profile", "set", "work", "authority_url", organizations, "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals(organizations, r.getValue("value").jsonPrimitive.content)
        assertEquals(JsonNull, r.getValue("previous"))
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean, "the daemon reads it at start")
        assertEquals(twoProfiles.replace(withPoll, withPoll + "authority_url = \"$organizations\"\n"), config())
        assertEquals(organizations, listed("work").getValue("authority_url").jsonPrimitive.content)

        // One tenant instead of the generic organizations: the segment stands where it does, the rest of the address is the same.
        assertEquals(0, run("profile", "set", "work", "authority_url", "https://login.microsoftonline.com/11111111-2222-3333-4444-555555555555/oauth2/v2.0", "--json"), stderr())
        assertEquals(organizations, json().getValue("previous").jsonPrimitive.content)
        assertEquals("https://login.microsoftonline.com/11111111-2222-3333-4444-555555555555/oauth2/v2.0", json().getValue("value").jsonPrimitive.content)

        // The trailing slash is not stored: the sign-in and the token calls append their own one after the address.
        assertEquals(0, run("profile", "set", "work", "authority_url", "https://login.microsoftonline.com/organizations/oauth2/v2.0/", "--json"), stderr())
        assertEquals(organizations, json().getValue("value").jsonPrimitive.content)
        // Every trailing slash goes, not only one: a doubled one would otherwise be stored and double the token path.
        assertEquals(0, run("profile", "set", "work", "authority_url", "https://login.microsoftonline.com/organizations/oauth2/v2.0//", "--json"), stderr())
        assertEquals(organizations, json().getValue("value").jsonPrimitive.content)
        assertEquals(organizations, listed("work").getValue("authority_url").jsonPrimitive.content)

        assertEquals(0, run("profile", "set", "work", "authority_url", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set authority_url refuses anything that is not a Microsoft authority address, and changes nothing`() {
        writeConfig(twoProfiles)
        for (bad in listOf(
            "",
            "  ",
            "login.microsoftonline.com/organizations/oauth2/v2.0",
            "http://login.microsoftonline.com/organizations/oauth2/v2.0",
            "https://evil.example.com/organizations/oauth2/v2.0",
            "https://login.microsoftonline.com/organizations",
            "https://login.microsoftonline.com/organizations/oauth2",
            "https://login.microsoftonline.com/organizations/v2.0/v2.0",
            "https://login.microsoftonline.com//oauth2/v2.0",
            "https://login.microsoftonline.com/organizations/oauth2/v2.0/extra",
            "https://login.microsoftonline.com/organizations/oauth2/v2.0?x=1",
            "https://user@login.microsoftonline.com/organizations/oauth2/v2.0",
            "https://login.microsoftonline.com:8443/organizations/oauth2/v2.0",
        )) {
            assertEquals(1, run("profile", "set", "work", "authority_url", bad, "--json"), "value '$bad'")
            assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content, "value '$bad'")
        }
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set ignore_rules reads the lines from stdin, changes them, and clears them on empty input`() {
        writeConfig(twoProfiles)
        val rules = listOf("*.log", "!keep.log", "# note", "sub dir/\\#x \"q\"")

        stdin("*.log\r\n!keep.log\r\n\r\n# note\r\nsub dir/\\#x \"q\"\r\n")
        assertEquals(0, run("profile", "set", "work", "ignore_rules", "--json"), stderr())
        val r = json()
        assertTrue(r.getValue("ok").jsonPrimitive.boolean)
        assertEquals(rules, r.getValue("value").jsonArray.map { it.jsonPrimitive.content })
        assertEquals(0, r.getValue("previous").jsonArray.size)
        assertTrue(r.getValue("restart_required").jsonPrimitive.boolean)
        assertEquals(rules, listed("work").getValue("ignore_rules").jsonArray.map { it.jsonPrimitive.content })
        assertEquals(twoProfiles, config().replace(Regex("ignore_rules = .*\n"), ""), "only the ignore_rules line was added")

        stdin("/build\n")
        assertEquals(0, run("profile", "set", "work", "ignore_rules", "--json"), stderr())
        assertEquals(4, json().getValue("previous").jsonArray.size)
        assertEquals(listOf("/build"), listed("work").getValue("ignore_rules").jsonArray.map { it.jsonPrimitive.content })

        stdin("\r\n \n")
        assertEquals(0, run("profile", "set", "work", "ignore_rules", "--json"), stderr())
        assertEquals(listOf("/build"), json().getValue("previous").jsonArray.map { it.jsonPrimitive.content })
        assertEquals(twoProfiles, config(), "empty input removes the key")
        assertEquals(JsonArray(emptyList()), listed("work").getValue("ignore_rules"))
    }

    @Test
    fun `set ignore_rules --unset clears without reading stdin, and a value argument is refused`() {
        writeConfig(twoProfiles)
        stdin("/x\n")
        assertEquals(0, run("profile", "set", "work", "ignore_rules", "--json"))
        stdin("/must-not-be-read\n")
        assertEquals(0, run("profile", "set", "work", "ignore_rules", "--unset", "--json"), stderr())
        assertEquals(twoProfiles, config())

        assertEquals(1, run("profile", "set", "work", "ignore_rules", "*.log", "--json"))
        assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content)
        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set ignore_rules refuses control characters and an oversized input, and changes nothing`() {
        writeConfig(twoProfiles)

        stdin("ok\n\u0001bad\n")
        assertEquals(1, run("profile", "set", "work", "ignore_rules", "--json"))
        assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content)

        stdin("a\n".repeat(40_000))
        assertEquals(1, run("profile", "set", "work", "ignore_rules", "--json"))
        assertEquals("invalid_value", json().getValue("error").jsonPrimitive.content)

        assertEquals(twoProfiles, config())
    }

    @Test
    fun `set ignore_rules on an unknown profile is refused`() {
        writeConfig(twoProfiles)
        stdin("/x\n")
        assertEquals(1, run("profile", "set", "nope", "ignore_rules", "--json"))
        assertEquals("profile_not_found", json().getValue("error").jsonPrimitive.content)
        assertEquals(twoProfiles, config())
    }
}
