package org.krost.unidrive.sync

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.slf4j.LoggerFactory
import java.util.regex.PatternSyntaxException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** The matcher of `exclude_patterns` ([ExcludeGlob]) and the check that stands on its compile step ([ExcludePatterns], #218). */
class ExcludeGlobTest {
    @Test
    fun `UD-373 a glob compiles each distinct pattern exactly once (cached across calls)`() {
        // Reset the spy counter so this test sees only its own invocations even if other
        // tests in the suite ran first and warmed the cache for unrelated patterns.
        // Use patterns NOT in DEFAULT_EXCLUDE_PATTERNS to avoid cache-pre-warm from other
        // tests (e.g. LocalScannerTest) that exercise the default set before this test runs.
        ExcludeGlob.regexBuilds.set(0)
        // Same pattern, many different paths → single buildGlobRegex call.
        repeat(50) { i ->
            ExcludeGlob.matches("/dir/file-$i.zzz373", "**/*.zzz373")
        }
        // A second distinct pattern → second compile.
        repeat(50) { i ->
            ExcludeGlob.matches("/dir/file-$i.qqq373", "**/*.qqq373")
        }
        // The first pattern again — must not recompile (cache hit).
        ExcludeGlob.matches("/dir/file-99.zzz373", "**/*.zzz373")
        assertEquals(2L, ExcludeGlob.regexBuilds.get())
    }

    // Every character, alone and next to the wildcards, compiles in the matcher: there is no pattern it cannot build,
    // so the drop below is reached only through a compile step that throws.
    @Test
    fun `the matcher compiles every character in every position`() {
        val shapes = listOf("%s", "*%s?", "**/%s/**", "a/**/%s", "%s**")
        for (c in 0..0xFFFF) {
            val ch = c.toChar().toString()
            for (shape in shapes) ExcludeGlob.matchesRegex("x", shape.format(ch))
        }
        for (tricky in listOf("", "/", "//", "\\", "\\E", "\\Q", "a\\Eb", "***", "**/**/**", "/**/", "😀*")) {
            ExcludeGlob.matchesRegex("x", tricky)
        }
    }

    // The loop above quotes every UTF-16 unit on its own, so a surrogate pair never has to match a path.
    @Test
    fun `a character outside the BMP matches when the regex decides`() {
        val grin = "😀"
        val cases =
            listOf(
                "*$grin*" to "x${grin}y",
                "a/*$grin" to "a/x$grin",
                "**/$grin/x" to "dir/$grin/x",
                // A line break skips the string fast path, so this name is decided by the regex too.
                "$grin*" to "$grin\nfile",
            )
        for ((pattern, path) in cases) {
            assertTrue(ExcludeGlob.matches(path, pattern), "matches '$path' against '$pattern'")
            assertTrue(ExcludeGlob.matchesRegex(path, pattern), "matchesRegex '$path' against '$pattern'")
        }
        assertFalse(ExcludeGlob.matches("xy", "*$grin*"))
        assertFalse(ExcludeGlob.matchesRegex("a/x", "a/*$grin"))
        assertFalse(ExcludeGlob.matches("dir/$grin/y", "**/$grin/x"))
        assertFalse(ExcludeGlob.matchesRegex("x$grin\nfile", "$grin*"))
    }

    // The string fast paths (no '/') and the regex must agree on a character outside the BMP, and `?` is one character.
    @Test
    fun `a character outside the BMP is one character for question mark and on the fast paths`() {
        val grin = "😀"
        val rows =
            listOf(
                Triple("a?", "a$grin", true),
                Triple("a??", "a$grin", false),
                Triple("a/?", "a/$grin", true),
                Triple(grin, "dir/$grin", true),
                Triple("*$grin", "dir/x$grin", true),
                Triple("$grin*", "dir/${grin}x", true),
                Triple("**/$grin", "dir/$grin", true),
                Triple("**/*$grin", "dir/x$grin", true),
                Triple("**/$grin/**", "a/$grin/b", true),
                Triple("a/**/$grin", "a/$grin", true),
                Triple("a/**/$grin", "a/x/y/$grin", true),
                Triple("*", grin, true),
                // A lone surrogate is a character too; it must not combine with a neighbour.
                Triple("a\uD83D", "a\uD83D", true),
                Triple("a?", "a\uDE00", true),
            )
        for ((pattern, path, expected) in rows) {
            assertEquals(expected, ExcludeGlob.matches(path, pattern), "matches '$path' against '$pattern'")
            assertEquals(expected, ExcludeGlob.matchesRegex(path, pattern), "matchesRegex '$path' against '$pattern'")
        }
    }

    @Test
    fun `a slash double-star slash in the middle matches zero or more directories`() {
        val rows =
            listOf(
                "a/b" to true,
                "a/x/b" to true,
                "a/x/y/b" to true,
                "a//b" to false,
            )
        for ((path, expected) in rows) {
            assertEquals(expected, ExcludeGlob.matches(path, "a/**/b"), "matches '$path'")
            assertEquals(expected, ExcludeGlob.matchesRegex(path, "a/**/b"), "matchesRegex '$path'")
        }
        // a/**.log is not this shape. It still matches only a file whose name is exactly ".log".
        val unchanged =
            listOf(
                "a/.log" to true,
                "a/x/.log" to true,
                "a/b.log" to false,
                "a/x/b.log" to false,
            )
        for ((path, expected) in unchanged) {
            assertEquals(expected, ExcludeGlob.matches(path, "a/**.log"), "matches '$path'")
            assertEquals(expected, ExcludeGlob.matchesRegex(path, "a/**.log"), "matchesRegex '$path'")
        }
    }

    @Test
    fun `a pattern the compile step refuses is dropped with a warning`() {
        ExcludePatterns.forgetWarnings()
        val logger = LoggerFactory.getLogger(ExcludePatterns::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
        val accepted =
            try {
                ExcludePatterns.accepted(listOf("good", "boom", "*.log")) { pattern ->
                    if (pattern == "boom") throw PatternSyntaxException("refused", pattern, 0)
                }
            } finally {
                logger.detachAppender(appender)
            }

        assertEquals(listOf("good", "*.log"), accepted)
        val warns = appender.list.filter { it.level.levelStr == "WARN" }.map { it.formattedMessage }
        assertEquals(1, warns.count { it.startsWith("Invalid exclude pattern 'boom', skipping: refused") }, "got: $warns")
    }
}
