package org.krost.unidrive.sync

import java.util.HexFormat

/** A backslash escape that TOML does not define, found in a double-quoted string. */
internal data class InvalidTomlEscape(
    val lineNumber: Int,
    val key: String?,
    val sequence: String,
)

/**
 * archive#361: first invalid escape in a double-quoted (basic) string of [content], or null. A Windows path like
 * `C:\Users\me` is invalid there (`\U` expects eight hex digits) and ktoml fails with an opaque NumberFormatException.
 * It explains a refusal, and refuses the TOML 1.1 `\e` and `\x` that ktoml accepts: they turn `D:\exports` into a
 * control character. Only a string in three quotes stays `open` over a line end.
 */
internal fun findInvalidTomlEscape(content: String): InvalidTomlEscape? {
    val keyRegex = Regex("""^\s*([^\s=#\[][^=]*?)\s*=""")
    var key: String? = null
    var open = ""
    content.lines().forEachIndexed { index, line ->
        if (open.length < 3) {
            open = ""
            keyRegex.find(line)?.let { key = it.groupValues[1] }
        }
        var i = 0
        while (i < line.length) {
            val c = line[i]
            when {
                open.isNotEmpty() && line.startsWith(open, i) -> {
                    i += open.length - 1
                    open = ""
                }
                open.startsWith('"') && c == '\\' -> {
                    val foldsLine = open.length == 3 && line.substring(i + 1).isBlank()
                    if (!foldsLine && !isTomlEscape(line, i + 1)) return InvalidTomlEscape(index + 1, key, line.substring(i, minOf(i + 2, line.length)))
                    i++
                }
                open.isEmpty() && (c == '"' || c == '\'') -> {
                    open = "$c".repeat(3).takeIf { line.startsWith(it, i) } ?: "$c"
                    i += open.length - 1
                }
                open.isEmpty() && c == '#' -> return@forEachIndexed
            }
            i++
        }
    }
    return null
}

private fun isTomlEscape(
    line: String,
    at: Int,
): Boolean =
    when (line.getOrNull(at)) {
        'b', 't', 'n', 'f', 'r', '"', '\\' -> true
        'u' -> hasHexDigits(line, at + 1, 4)
        'U' -> hasHexDigits(line, at + 1, 8)
        else -> false
    }

private fun hasHexDigits(
    line: String,
    from: Int,
    count: Int,
): Boolean = from + count <= line.length && (from until from + count).all { HexFormat.isHexDigit(line[it].code) }

internal fun invalidEscapeMessage(
    source: String,
    bad: InvalidTomlEscape,
): String =
    buildString {
        append("$source line ${bad.lineNumber}")
        bad.key?.let { append(", key '$it'") }
        append(": invalid escape sequence '${bad.sequence}' in a double-quoted string. ")
        append("In TOML a backslash inside \"...\" starts an escape, so a Windows path must be written with ")
        append("forward slashes (\"C:/Users/me/Drive\"), doubled backslashes (\"C:\\\\Users\\\\me\\\\Drive\"), ")
        append("or a single-quoted literal string ('C:\\Users\\me\\Drive').")
    }
