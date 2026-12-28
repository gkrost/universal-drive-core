package org.krost.unidrive.sync

import com.akuleshov7.ktoml.Toml
import com.akuleshov7.ktoml.TomlInputConfig
import com.akuleshov7.ktoml.exceptions.TomlDecodingException
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.descriptors.elementNames
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#1456: a config key whose value has the wrong TOML type (a quoted number where the key takes a
 * whole number, a word where it takes true or false) fails in the house wording of the invalid escape
 * ([SyncConfigBackslashTest]): file, line, key, the type the key takes and the fix. ktoml's own text is written for
 * the developer of the class and names no file. The tests drive the real ktoml reader, no mock: a ktoml upgrade that
 * rewords its exception turns them red instead of silencing the message.
 */
class SyncConfigWrongTypeTest {
    private fun config(keyValue: String): String =
        """
        |[providers.my_drive]
        |type = "localfs"
        |$keyValue
        """.trimMargin()

    // The reader [decodeRawSyncConfig] uses, to ask ktoml for its own failure.
    private val ktoml = Toml(inputConfig = TomlInputConfig(ignoreUnknownNames = true))

    // A type the config has no key for, so the wording of its type name is still driven through the real decoder.
    @Serializable
    private data class Probe(
        val number: Double? = null,
        val letter: Char? = null,
    )

    private fun ktomlFailure(text: String): Exception = assertFailsWith<Exception> { ktoml.decodeFromString(Probe.serializer(), text) }

    // The reader's message keeps what it was given: the exception ktoml raised for the same content, message and class.
    private fun assertKtomlKept(content: String) {
        val own = assertFailsWith<TomlDecodingException> { ktoml.decodeFromString(RawSyncConfig.serializer(), content) }
        assertTrue("Cannot decode the key" in own.message.orEmpty(), "the case must be of the wrong-type shape: $content")
        val e = assertFailsWith<TomlDecodingException> { SyncConfig.parseRaw(content) }
        assertEquals(own::class, e::class, content)
        assertEquals(own.message, e.message, content)
    }

    private val pointer = "docs/config-schema/config.schema.json lists every key with the type it takes."

    private fun house(
        line: Int,
        key: String,
        wanted: String,
        example: String,
        given: String,
        source: String = "config.toml",
    ): String = "$source line $line: the key '$key' must be $wanted (e.g. $key = $example); " +
        "the file gives $given, which does not fit. $pointer"

    @Test
    fun `a quoted number for a whole-number key fails naming file line key wanted type and value`() {
        val e =
            assertFailsWith<IllegalArgumentException> {
                SyncConfig.parseRaw(config("""xtra_name_encryption_acknowledged = "1""""))
            }
        assertEquals(IllegalArgumentException::class, e::class, "the class of the escape case, not the one that exits 78")
        assertEquals(house(3, "xtra_name_encryption_acknowledged", "a whole number", "1", "'1'"), e.message)
        assertIs<TomlDecodingException>(e.cause, "ktoml's failure stays the cause")
    }

    @Test
    fun `a key that takes a Long is called a whole number too`() {
        val e = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config("""hydration_cache_max_bytes = "1073741824"""")) }
        assertEquals(house(3, "hydration_cache_max_bytes", "a whole number", "1", "'1073741824'"), e.message)
    }

    @Test
    fun `a quoted word for a boolean key fails the same way`() {
        val e = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config("""webhook = "yes"""")) }
        assertEquals(house(3, "webhook", "true or false", "true", "'yes'"), e.message)
    }

    @Test
    fun `a boolean given to a text key fails the same way`() {
        val e = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config("""label = true""")) }
        assertEquals(house(3, "label", "text", "\"text\"", "'true'"), e.message)
    }

    @Test
    fun `a list given to a key that takes one value is called a list`() {
        val lists =
            listOf(
                """region = ["eu-central-1"]""",
                "region = [\n  \"eu-central-1\",\n]",
            )
        for (list in lists) {
            val e = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config(list)) }
            assertEquals(house(3, "region", "text", "\"text\"", "a list"), e.message, list)
        }
    }

    @Test
    fun `a text value that looks like a list is quoted, not called a list`() {
        val e = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config("""webhook = "[true]"""")) }
        assertEquals(house(3, "webhook", "true or false", "true", "'[true]'"), e.message)
    }

    @Test
    fun `a value with a line break is worded the same way`() {
        val multiLine =
            assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw("[general]\npoll_interval = \"\"\"\n60\n\"\"\"\n") }
        assertEquals(house(2, "poll_interval", "a whole number", "1", "'60\n'"), multiLine.message)
        val escapedNewline =
            assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw("[general]\npoll_interval = \"5\\n6\"\n") }
        assertEquals(house(2, "poll_interval", "a whole number", "1", "'5\n6'"), escapedNewline.message)
    }

    @Test
    fun `a key that takes a number with a decimal point is called a number`() {
        assertEquals(house(1, "number", "a number", "1.0", "'1.5'"), wrongTypeMessage("config.toml", "", mapOf("number" to "kotlin.Double"), ktomlFailure("""number = "1.5"""")))
    }

    @Test
    fun `the wanted type is read from the end of ktoml's text, so a value cannot change it`() {
        val ktomlWords =
            "] and with the provided type [class java.lang.Integer (Kotlin reflection is not available)]. " +
                "Please check the type in your Serializable class or it's nullability"
        val e = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config("""webhook = "$ktomlWords"""")) }
        assertEquals(house(3, "webhook", "true or false", "true", "'$ktomlWords'"), e.message)
    }

    @Test
    fun `load names the config file by its path`() {
        val dir = TestScratch.directory("unidrive-config-wrong-type")
        try {
            val file = dir.resolve("config.toml")
            Files.writeString(file, config("""webhook = "yes""""))
            val e = assertFailsWith<IllegalArgumentException> { SyncConfig.load(file) }
            assertEquals(house(3, "webhook", "true or false", "true", "'yes'", file.toString()), e.message)
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun `a correctly typed value still parses`() {
        val raw =
            SyncConfig.parseRaw(
                config(
                    """xtra_name_encryption_acknowledged = 1
                    |hydration_cache_max_bytes = 1073741824
                    |webhook = true
                    |label = "Work"
                    |exclude_patterns = ["/logs/"]
                    """,
                ),
            )
        val provider = raw.providers["my_drive"] ?: error("the profile must be read")
        assertEquals(1, provider.xtra_name_encryption_acknowledged)
        assertEquals(1073741824L, provider.hydration_cache_max_bytes)
        assertEquals(true, provider.webhook)
        assertEquals("Work", provider.label)
        assertEquals(listOf("/logs/"), provider.exclude_patterns)
    }

    @Test
    fun `a decode failure that is not a wrong type keeps ktoml's message and class`() {
        val others =
            listOf(
                "an unterminated string" to "[general]\nlog_file = \"unterminated\n",
                "a whole number too large for the key" to "[general]\npoll_interval = 99999999999\n",
                "a number given to a text key" to "[providers.p]\nregion = 12\n",
                "a decimal given to a whole-number key" to "[general]\npoll_interval = 1.5\n",
                "one value given to a list key" to "[providers.p]\nexclude_patterns = \"/x/**\"\n",
                "a missing equals sign" to "[general]\nlog_file \"x\"\n",
            )
        for ((what, content) in others) {
            val own = assertFailsWith<TomlDecodingException> { ktoml.decodeFromString(RawSyncConfig.serializer(), content) }
            assertTrue("Cannot decode the key" !in own.message.orEmpty(), "$what must not be the wrong-type shape")
            val e = assertFailsWith<TomlDecodingException> { SyncConfig.parseRaw(content) }
            assertEquals(own::class, e::class, what)
            assertEquals(own.message, e.message, what)
        }
    }

    @Test
    fun `a whole number with a leading zero fails naming file line key and the number to write`() {
        // ktoml 0.7.1 read 060 as 60; 0.8.0 refuses it, as TOML does, in words about missing quotes.
        val cases =
            listOf(
                Triple("poll_interval", "060", "60"),
                Triple("poll_interval", "060 # seconds", "60"),
                Triple("min_poll_interval", "00", "0"),
                Triple("max_delete_absolute", "-007", "-7"),
                Triple("max_versions", "0_1_000", "1_000"),
            )
        for ((key, given, fixed) in cases) {
            val e = assertFailsWith<IllegalArgumentException>(given) { SyncConfig.parseRaw("[general]\n$key = $given\n") }
            assertEquals(leadingZero(2, key, given.substringBefore(' '), fixed), e.message)
            assertIs<TomlDecodingException>(e.cause, "ktoml's failure stays the cause")
        }
        val long = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config("hydration_cache_max_bytes = 01073741824")) }
        assertEquals(leadingZero(3, "hydration_cache_max_bytes", "01073741824", "1073741824"), long.message)
    }

    private fun leadingZero(
        line: Int,
        key: String,
        given: String,
        fixed: String,
    ): String = "config.toml line $line: the key '$key' has a number with a leading zero, $given, which TOML does not allow. Write $key = $fixed"

    @Test
    fun `a leading zero in a text key keeps ktoml's message, which asks for the quotes it needs`() {
        val content = "[providers.p]\nlabel = 060\n"
        val own = assertFailsWith<TomlDecodingException> { ktoml.decodeFromString(RawSyncConfig.serializer(), content) }
        assertTrue("should be wrapped" in own.message.orEmpty(), own.message.toString())
        val e = assertFailsWith<TomlDecodingException> { SyncConfig.parseRaw(content) }
        assertEquals(own.message, e.message)
    }

    @Test
    fun `a zero and a negative number without a leading zero still parse`() {
        val general = SyncConfig.parseRaw("[general]\nmin_poll_interval = 0\nmax_delete_absolute = -7\npoll_interval = 60\n").general
        assertEquals(listOf(0, -7, 60), listOf(general.min_poll_interval, general.max_delete_absolute, general.poll_interval))
    }

    @Test
    fun `a bare word given to a boolean key keeps ktoml's message`() {
        // The issue's second slip, `yes` without quotes, is not a value TOML knows: ktoml stops before any type is read.
        val content = "[providers.p]\nwebhook = yes\n"
        val own = assertFailsWith<TomlDecodingException> { ktoml.decodeFromString(RawSyncConfig.serializer(), content) }
        assertTrue("should be wrapped" in own.message.orEmpty(), own.message.toString())
        val e = assertFailsWith<TomlDecodingException> { SyncConfig.parseRaw(content) }
        assertEquals(own::class, e::class)
        assertEquals(own.message, e.message)
    }

    @Test
    fun `a list key keeps ktoml's message when an element has the wrong type`() {
        // ktoml names the list's key and the element, and the decoder that failed is the element's.
        assertKtomlKept("[general]\nexclude_patterns = [true]\n")
        assertKtomlKept("[providers.p]\npin_patterns = { include = [true] }\n")
    }

    @Test
    fun `a key whose serializer reads a second spelling keeps ktoml's message`() {
        // The decoder that failed is the serializer's second attempt, not the key's declared type. The value is no
        // list: ktoml renders a list by its element objects, whose hash differs from one read to the next.
        assertKtomlKept("[providers.p]\nsync_path = true\n")
    }

    @Test
    fun `a date given to a key that also takes a word is refused by the key's own serializer`() {
        // ktoml 0.8.0 reads a date as text, so the second spelling is tried and refuses it in its own words.
        val cases =
            listOf(
                "allow_drive_root" to "expected true or false, got '1979-05-27'",
                "show_backups" to "show_backups must be auto, true or false, got '1979-05-27'",
            )
        for ((key, message) in cases) {
            val e = assertFailsWith<SerializationException> { SyncConfig.parseRaw("[providers.p]\n$key = 1979-05-27\n") }
            assertEquals(message, e.message, key)
        }
    }

    @Test
    fun `a value inside a table keeps ktoml's message`() {
        // ktoml names the entry, `a`, which is no key of the config.
        assertKtomlKept("[providers.p]\nconflict_overrides = { a = true }\n")
    }

    @Test
    fun `a key of a type the house wording has no words for keeps ktoml's message`() {
        val own = ktomlFailure("""letter = true""")
        assertTrue(own.message.orEmpty().startsWith("Line 1: Cannot decode the key [letter]"), own.message.toString())
        assertNull(wrongTypeMessage("config.toml", "", mapOf("letter" to "kotlin.Char"), own))
    }

    @Test
    fun `the schema the message points to lists every config key with a type`() {
        val schemaPath =
            generateSequence(Path.of("").toAbsolutePath()) { it.parent }
                .map { it.resolve("docs/config-schema/config.schema.json") }
                .first { Files.exists(it) }
        val properties = Json.parseToJsonElement(Files.readString(schemaPath)).jsonObject["properties"]!!.jsonObject
        // A [providers.<name>] key sits under "additionalProperties" of the providers entry.
        val entriesOf =
            listOf(
                "general" to properties["general"]!!.jsonObject["properties"]!!.jsonObject,
                "providers" to properties["providers"]!!.jsonObject["additionalProperties"]!!.jsonObject["properties"]!!.jsonObject,
            )
        val keysOf =
            listOf(
                "general" to RawGeneral.serializer().descriptor.elementNames,
                "providers" to RawProvider.serializer().descriptor.elementNames,
            )
        for ((section, keys) in keysOf) {
            val entries = entriesOf.first { it.first == section }.second
            for (key in keys) {
                val entry = entries[key]?.jsonObject
                assertTrue(entry != null, "$section.$key is not in the schema")
                assertTrue("type" in entry || "oneOf" in entry, "$section.$key has no type in the schema")
            }
        }
    }
}
