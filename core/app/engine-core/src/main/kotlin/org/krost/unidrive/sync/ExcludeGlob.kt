package org.krost.unidrive.sync

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/** The matcher of `exclude_patterns` and pin rules (`docs/config-schema/config.example.toml` documents the syntax). */
object ExcludeGlob {
    // UD-373: the compiled globs by pattern (without its leading '/'). Bounded by the exclude and pin patterns the user
    // configures, so nothing is evicted. Concurrent: the daemon shares it across syncs.
    private val globCache = ConcurrentHashMap<String, CompiledGlob>()

    // Visible-for-test counter so UD-373's cache-hit assertion can verify that
    // buildGlobRegex is invoked exactly once per distinct pattern.
    internal val regexBuilds = AtomicLong(0)

    fun matches(
        path: String,
        pattern: String,
    ): Boolean = compiled(pattern).matches(path.removePrefix("/"))

    /**
     * #218: builds [pattern] with the compile step [matches] uses and throws what that step throws. The one
     * check of `exclude_patterns` ([ExcludePatterns.accepted]) stands on it, so a pattern is accepted exactly when
     * the matcher can build it.
     */
    internal fun compileOrThrow(pattern: String) {
        compiled(pattern)
    }

    private fun compiled(pattern: String): CompiledGlob =
        globCache.computeIfAbsent(pattern.removePrefix("/")) {
            regexBuilds.incrementAndGet()
            compileGlob(it)
        }

    /** The regex-only answer of [matches]: the reference the fast paths are tested against (archive#552). */
    internal fun matchesRegex(
        path: String,
        pattern: String,
    ): Boolean {
        val cleanPattern = pattern.removePrefix("/")
        return compileGlob(cleanPattern).matchesRegex(path.removePrefix("/"))
    }

    // archive#552: a glob compiles to its regex and, for the shapes the default excludes and most user excludes
    // have, to a plain string test. The regex of `**/x` backtracks along the whole path; the exclude
    // patterns run once per row of state.db (hundreds of thousands) and the string tests do not.
    private class CompiledGlob(
        val regex: Regex,
        // If the pattern has no '/', it is also matched against just the filename (basename match)
        val basenameOnly: Boolean,
        val fast: ((String) -> Boolean)?,
    ) {
        fun matches(cleanPath: String): Boolean {
            // `.` in the regex stops at a line terminator, a string test does not: such names keep the regex.
            if (fast != null && !hasLineTerminator(cleanPath)) return fast.invoke(cleanPath)
            return matchesRegex(cleanPath)
        }

        fun matchesRegex(cleanPath: String): Boolean =
            if (basenameOnly) regex.matches(cleanPath.substringAfterLast('/')) else regex.matches(cleanPath)
    }

    private fun compileGlob(cleanPattern: String): CompiledGlob =
        CompiledGlob(
            regex = Regex("^${buildGlobRegex(cleanPattern)}$"),
            basenameOnly = '/' !in cleanPattern,
            fast = fastGlob(cleanPattern),
        )

    // A test for one path segment (no '/'), or null where the segment needs the regex.
    private fun segmentTest(segment: String): ((String) -> Boolean)? {
        if ("**" in segment || '/' in segment) return null
        val star = segment.indexOf('*')
        if (star < 0 && '?' !in segment) return { s -> s == segment }
        if ('?' in segment) return segmentRegexTest(segment)
        if (star == 0 && segment.indexOf('*', 1) < 0) {
            val suffix = segment.substring(1)
            return { s -> s.endsWith(suffix) }
        }
        if (star == segment.length - 1) {
            val prefix = segment.substring(0, star)
            return { s -> s.startsWith(prefix) }
        }
        return segmentRegexTest(segment)
    }

    private fun segmentRegexTest(segment: String): (String) -> Boolean {
        val regex = Regex("^${buildGlobRegex(segment)}$")
        return { s -> regex.matches(s) }
    }

    private fun fastGlob(p: String): ((String) -> Boolean)? {
        when {
            // `name`, `*.log`, `._*`: matched against the filename only.
            '/' !in p -> {
                val test = segmentTest(p) ?: return null
                return { path -> test(path.substringAfterLast('/')) }
            }
            // `**/name`, `**/*.part`: some filename. The regex's `(.+/)?` wants a non-empty text before the last '/'.
            p.startsWith("**/") && !p.endsWith("/**") -> {
                val test = segmentTest(p.substring(3)) ?: return null
                return { path ->
                    val slash = path.lastIndexOf('/')
                    slash != 0 && test(if (slash < 0) path else path.substring(slash + 1))
                }
            }
            // `**/name/**`: some segment matches, and the path goes on below it or ends there.
            p.startsWith("**/") && p.endsWith("/**") && p.length > 6 -> {
                val test = segmentTest(p.substring(3, p.length - 3)) ?: return null
                return { path ->
                    var start = 0
                    var found = false
                    while (!found) {
                        val end = path.indexOf('/', start).let { if (it < 0) path.length else it }
                        // A segment after the first needs a non-empty text before the '/' that precedes it,
                        // which fails only for the segment right after an empty first one (start == 1).
                        if (start != 1 && test(path.substring(start, end))) found = true
                        if (end >= path.length) break
                        start = end + 1
                    }
                    found
                }
            }
            // `dir/**`, `a/b/**`: the directory itself or anything below it.
            p.endsWith("/**") && p.length > 3 && wildcardFree(p.dropLast(3)) -> {
                val dir = p.dropLast(3)
                val below = "$dir/"
                return { path -> path == dir || path.startsWith(below) }
            }
        }
        return null
    }

    private fun buildGlobRegex(pattern: String): String {
        val sb = StringBuilder()
        var i = 0
        while (i < pattern.length) {
            when {
                // **/ at current position → zero or more path segments with trailing slash
                pattern.startsWith("**/", i) -> {
                    sb.append("(.+/)?")
                    i += 3
                }
                // /** at end → slash + anything (including deeper paths)
                pattern.startsWith("/**", i) && i + 3 == pattern.length -> {
                    sb.append("(/.*)?")
                    i += 3
                }
                // /**/ in the middle → no directory or any directories. The slash after ** belongs to the
                // token; leaving it compiled a/**/b to ^a/(.+/)?/b$, which matches only a//b.
                pattern.startsWith("/**/", i) -> {
                    sb.append("/(.+/)?")
                    i += 4
                }
                // /** not followed by a slash (a/**.log). What that ** means is still open.
                pattern.startsWith("/**", i) -> {
                    sb.append("/(.+/)?")
                    i += 3
                }
                // ** alone (entire pattern or remaining) → match anything
                pattern.startsWith("**", i) -> {
                    sb.append(".*")
                    i += 2
                }
                pattern[i] == '*' -> {
                    sb.append("[^/]*")
                    i++
                }
                pattern[i] == '?' -> {
                    sb.append("[^/]")
                    i++
                }
                pattern[i] == '.' -> {
                    sb.append("\\.")
                    i++
                }
                pattern[i] == '[' -> {
                    sb.append("\\[")
                    i++
                }
                pattern[i] == ']' -> {
                    sb.append("\\]")
                    i++
                }
                pattern[i] == '(' -> {
                    sb.append("\\(")
                    i++
                }
                pattern[i] == ')' -> {
                    sb.append("\\)")
                    i++
                }
                pattern[i] == '{' -> {
                    sb.append("\\{")
                    i++
                }
                pattern[i] == '}' -> {
                    sb.append("\\}")
                    i++
                }
                else -> {
                    // One code point. Quoting each UTF-16 unit splits a character outside the BMP, and
                    // Java's regex, which matches by code point, then never matches it in a path.
                    val width =
                        if (i + 1 < pattern.length && pattern[i].isHighSurrogate() && pattern[i + 1].isLowSurrogate()) {
                            2
                        } else {
                            1
                        }
                    sb.append(Regex.escape(pattern.substring(i, i + width)))
                    i += width
                }
            }
        }
        return sb.toString()
    }
}

private fun hasLineTerminator(s: String): Boolean {
    for (c in s) if (c == '\n' || c == '\r' || c == '\u0085' || c == ' ' || c == ' ') return true
    return false
}

private fun wildcardFree(s: String): Boolean = '*' !in s && '?' !in s
