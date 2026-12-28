package org.krost.unidrive.sync

import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * archive#361: a Windows path with backslashes in a double-quoted (TOML basic) string is an invalid
 * escape. These tests drive the real ktoml reader, no mock: the configs are parsed from text.
 * The backslash is built from its char code so the test source holds no escape sequences.
 */
class SyncConfigBackslashTest {
    private val bs = Char(92).toString()
    private val dq = '"'.toString()
    private val sq = "'"

    private fun config(syncRootValue: String): String =
        """
        |[general]
        |
        |[providers.my_inxt]
        |type = "localfs"
        |sync_root = $syncRootValue
        """.trimMargin()

    private val windowsPath = "C:${bs}Users${bs}me${bs}Drive"

    @Test
    fun `a backslash path in a double-quoted string fails with an error naming key line and fix`() {
        val e =
            assertFailsWith<IllegalArgumentException> {
                SyncConfig.parseRaw(config("$dq$windowsPath$dq"))
            }
        assertFalse(e is NumberFormatException, "must not leak the raw NumberFormatException: ${e.message}")
        val msg = e.message.orEmpty()
        assertTrue("config.toml" in msg, "must name the file: $msg")
        assertTrue("sync_root" in msg, "must name the key: $msg")
        assertTrue("line 5" in msg, "must name the line: $msg")
        assertTrue("${bs}U" in msg, "must show the offending escape: $msg")
        assertTrue("forward slashes" in msg, "must offer the forward-slash fix: $msg")
        assertTrue("literal string" in msg, "must offer the literal-string fix: $msg")
    }

    @Test
    fun `an escape only TOML 1_1 defines is refused too, so a path never turns into a control character`() {
        for (path in listOf("D:${bs}exports", "D:${bs}x41")) {
            val e = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config("$dq$path$dq")) }
            val msg = e.message.orEmpty()
            assertTrue("sync_root" in msg && "line 5" in msg, "must name the key and line: $msg")
            assertTrue("forward slashes" in msg, "must offer the forward-slash fix: $msg")
        }
    }

    @Test
    fun `a quoted backslash path inside a multi-line literal string is text, not an escape`() {
        val path = "${dq}D:${bs}exports$dq"
        val oneLine = SyncConfig.parseRaw(config("${sq.repeat(3)}it's $path${sq.repeat(3)}"))
        assertEquals("it's $path", oneLine.providers["my_inxt"]?.sync_root)
        val twoLines = SyncConfig.parseRaw(config("${sq.repeat(3)}\n$path${sq.repeat(3)}"))
        assertEquals(path, twoLines.providers["my_inxt"]?.sync_root)
    }

    @Test
    fun `a TOML 1_1 escape in a multi-line double-quoted string is refused on its own line`() {
        val e = assertFailsWith<IllegalArgumentException> { SyncConfig.parseRaw(config("${dq.repeat(3)}\nD:${bs}exports${dq.repeat(3)}")) }
        assertTrue("line 6, key 'sync_root'" in e.message.orEmpty(), "must name the key and line: ${e.message}")
    }

    @Test
    fun `a multi-line string does not hide a TOML 1_1 escape below it`() {
        val literal = "${sq.repeat(3)}\n$dq${bs}q$dq\n${sq.repeat(3)}"
        val folded = "${dq.repeat(3)}\n${dq}a $bs\n  b\n${dq.repeat(3)}"
        for (label in listOf(literal, folded)) {
            val content = config("${dq}D:${bs}exports$dq").replace("type = ", "label = $label\ntype = ")
            val e = assertFailsWith<IllegalArgumentException>(label) { SyncConfig.parseRaw(content) }
            assertTrue("key 'sync_root'" in e.message.orEmpty() && "'${bs}e'" in e.message.orEmpty(), "must name the key: ${e.message}")
        }
    }

    @Test
    fun `load names the config file by its path`() {
        val dir = TestScratch.directory("unidrive-config-backslash")
        try {
            val file = dir.resolve("config.toml")
            Files.writeString(file, config("$dq$windowsPath$dq"))
            val e = assertFailsWith<IllegalArgumentException> { SyncConfig.load(file) }
            assertTrue(file.toString() in e.message.orEmpty(), "must name the file path: ${e.message}")
            assertTrue("sync_root" in e.message.orEmpty(), "must name the key: ${e.message}")
        } finally {
            dir.toFile().deleteRecursively()
        }
    }

    @Test
    fun `a single-quoted literal string keeps the backslashes`() {
        val raw = SyncConfig.parseRaw(config("$sq$windowsPath$sq"))
        assertEquals(windowsPath, raw.providers["my_inxt"]?.sync_root)
    }

    @Test
    fun `doubled backslashes in a double-quoted string read back as single backslashes`() {
        val doubled = windowsPath.replace(bs, bs + bs)
        val raw = SyncConfig.parseRaw(config("$dq$doubled$dq"))
        assertEquals(windowsPath, raw.providers["my_inxt"]?.sync_root)
    }

    @Test
    fun `forward slashes work on any platform`() {
        val raw = SyncConfig.parseRaw(config("${dq}C:/Users/me/Drive$dq"))
        assertEquals("C:/Users/me/Drive", raw.providers["my_inxt"]?.sync_root)
    }

    @Test
    fun `profile setup writes a Windows sync_root that reads back unchanged`() {
        // The writer funnels through escapeTomlValue, so profile creation cannot emit a config
        // that this reader rejects (the round-trip question raised in the issue).
        val section = generateProfileToml("localfs", "my_inxt", windowsPath, emptyMap(), ProfileMode.MIRROR)
        val raw = SyncConfig.parseRaw(section)
        assertEquals(windowsPath, raw.providers["my_inxt"]?.sync_root)
    }

    @Test
    fun `the escape scan flags only escapes TOML does not define`() {
        val valid = listOf("${bs}b${bs}t${bs}n${bs}f${bs}r${bs}$dq${bs}$bs", "${bs}u00e9", "${bs}U0001F600")
        for (v in valid) {
            assertEquals(null, findInvalidTomlEscape("k = $dq$v$dq"), "valid escape flagged: $v")
        }
        assertEquals(null, findInvalidTomlEscape("k = $sq$windowsPath$sq"), "a literal string has no escapes")
        assertEquals(null, findInvalidTomlEscape("k = ${dq}ok$dq # C:${bs}Users in a comment"))
        assertEquals("${bs}U", findInvalidTomlEscape("k = ${dq}C:${bs}Users$dq")?.sequence, "a short unicode escape is invalid")
        assertEquals("${bs}P", findInvalidTomlEscape("k = ${dq}C:${bs}Program Files$dq")?.sequence)
    }

    @Test
    fun `the escape scan names the key and line of an array element`() {
        val found = findInvalidTomlEscape("[general]\nexclude_patterns = [${dq}ok$dq, ${dq}D:${bs}Data$dq]\n")
        assertEquals(InvalidTomlEscape(lineNumber = 2, key = "exclude_patterns", sequence = "${bs}D"), found)
    }

    @Test
    fun `a valid config is not touched by the escape diagnosis`() {
        // The scan only runs after a decode failure; a failure with no bad escape keeps its cause.
        val e = assertFailsWith<Exception> { SyncConfig.parseRaw("[general]\npoll_interval = \"not-a-number\"\n") }
        assertFalse("invalid escape" in e.message.orEmpty(), "unrelated failure must not be blamed on escapes: ${e.message}")
    }

    @Test
    fun `an escape whose digits are Arabic-Indic or fullwidth is invalid, only ASCII hex digits count`() {
        val arabicIndic = String(CharArray(4) { '٠' })
        val fullwidthLetters = String(CharArray(4) { 'Ａ' })
        for (digits in listOf(arabicIndic, fullwidthLetters)) {
            val found = findInvalidTomlEscape("name = $dq${bs}u$digits$dq")
            assertEquals("${bs}u", found?.sequence, "digits $digits must not satisfy a four-digit unicode escape")
        }
    }

    @Test
    fun `an escape with ASCII hex digits of either case is valid`() {
        assertEquals(null, findInvalidTomlEscape("name = $dq${bs}u00e9${bs}u00E9${bs}U0001F600$dq"))
        assertEquals("${bs}u", findInvalidTomlEscape("name = $dq${bs}u00e$dq")?.sequence)
        assertEquals("${bs}U", findInvalidTomlEscape("name = $dq${bs}U0001F60$dq")?.sequence)
        assertEquals("${bs}u", findInvalidTomlEscape("name = $dq${bs}u00g0$dq")?.sequence)
    }
}
