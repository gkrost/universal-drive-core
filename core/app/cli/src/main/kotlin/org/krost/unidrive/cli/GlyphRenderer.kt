package org.krost.unidrive.cli

import org.krost.unidrive.io.Os
import java.nio.charset.Charset

/**
 * Unicode or ASCII glyphs, by stdout encoding and font coverage, in three tiers:
 *   1. box drawing (U+2500–U+257F): every monospace font, needs UTF-8 only;
 *   2. dingbats (U+2700–U+27BF): UTF-8 and not legacy `conhost.exe`, which has no font fallback;
 *   3. emoji and misc symbols (U+2600–U+26FF, U+1F000+): UTF-8 and emoji-font fallback.
 *
 * `WT_SESSION` (set by Windows Terminal only) is the proxy for fallback. Misc Symbols carry VS15 (U+FE0E):
 * their emoji presentation is wide and breaks the table columns. `UNIDRIVE_ASCII=1` forces ASCII.
 */
object GlyphRenderer {
    internal var envLookup: (String) -> String? = { System.getenv(it) }
    internal var propLookup: (String) -> String? = { System.getProperty(it) }
    internal var charsetLookup: () -> Charset = { Charset.defaultCharset() }

    // VS15: forces narrow, 1-cell rendering.
    private const val VS15 = "\uFE0E"

    /** True when stdout can carry UTF-8: not `UNIDRIVE_ASCII`, and `stdout.encoding` (else the default charset) is UTF. */
    private fun isStdoutUtf8(): Boolean {
        if (isAsciiForced()) return false
        val stdoutEncoding = propLookup("stdout.encoding")
        if (stdoutEncoding != null) return isUtf(stdoutEncoding)
        return isUtf(charsetLookup().name())
    }

    /** Tier 1. */
    fun isBoxDrawingSafe(): Boolean = isStdoutUtf8()

    /** Tier 2: legacy `conhost.exe` renders dingbats as `?` even with UTF-8. */
    fun isDingbatsSafe(): Boolean = isStdoutUtf8() && !isLegacyConsole()

    /** Tier 3. */
    fun isEmojiSafe(): Boolean = isStdoutUtf8() && hasEmojiFallback()

    /** Windows without `WT_SESSION`. */
    private fun isLegacyConsole(): Boolean = isWindows() && envLookup("WT_SESSION").isNullOrBlank()

    /** Windows: only Windows Terminal falls back to an emoji font; macOS and Linux terminals do. */
    private fun hasEmojiFallback(): Boolean =
        if (isWindows()) {
            !envLookup("WT_SESSION").isNullOrBlank()
        } else {
            true
        }

    private fun isWindows(): Boolean = Os.of(propLookup("os.name")).isWindows

    private fun isAsciiForced(): Boolean {
        val value = envLookup("UNIDRIVE_ASCII") ?: return false
        return value.isNotEmpty() && value != "0"
    }

    private fun isUtf(name: String): Boolean {
        val normalised = name.uppercase().replace("-", "")
        return normalised.startsWith("UTF8") || normalised.startsWith("UTF16")
    }

    // Status badges (Dingbats)

    fun tick(): String = if (isDingbatsSafe()) "\u2714" else "[OK]"

    fun cross(): String = if (isDingbatsSafe()) "\u2718" else "[X]"

    fun dash(): String = if (isBoxDrawingSafe()) "\u2013" else "-"

    /** Encoding-only gate. */
    fun ellipsis(): String = if (isBoxDrawingSafe()) "\u2026" else "..."

    // Misc Symbols: emoji tier, all carry VS15

    fun warn(): String = if (isEmojiSafe()) "\u26A0$VS15" else "[!]"

    fun cloud(): String = if (isEmojiSafe()) "\u2601$VS15" else "[CLD]"

    fun gear(): String = if (isEmojiSafe()) "\u2699$VS15" else "[CFG]"

    fun lightning(): String = if (isEmojiSafe()) "\u26A1$VS15" else "[!]"

    // Box drawing: encoding-only gate

    fun boxHorizontal(): String = if (isBoxDrawingSafe()) "\u2500" else "-"

    fun boxVertical(): String = if (isBoxDrawingSafe()) "\u2502" else "|"

    fun boxTopLeft(): String = if (isBoxDrawingSafe()) "\u250c" else "+"

    fun boxTopRight(): String = if (isBoxDrawingSafe()) "\u2510" else "+"

    fun boxBottomLeft(): String = if (isBoxDrawingSafe()) "\u2514" else "+"

    fun boxBottomRight(): String = if (isBoxDrawingSafe()) "\u2518" else "+"

    fun boxTeeDown(): String = if (isBoxDrawingSafe()) "\u252c" else "+"

    fun boxTeeUp(): String = if (isBoxDrawingSafe()) "\u2534" else "+"

    fun boxTeeRight(): String = if (isBoxDrawingSafe()) "\u251c" else "+"

    fun boxTeeLeft(): String = if (isBoxDrawingSafe()) "\u2524" else "+"

    fun boxCross(): String = if (isBoxDrawingSafe()) "\u253c" else "+"

    // Tree connectors

    fun treeBranch(): String = if (isBoxDrawingSafe()) "\u251c\u2500" else "+--"

    fun treeLast(): String = if (isBoxDrawingSafe()) "\u2514\u2500" else "+--"

    // Composite labels

    fun okLabel(): String = if (isDingbatsSafe()) "[\u2714 OK]" else "[OK]"

    fun authFailLabel(): String = if (isDingbatsSafe()) "[\u2718 AUTH]" else "[AUTH]"

    fun errLabel(): String = if (isDingbatsSafe()) "[\u2718 ERR]" else "[ERR]"

    fun inactiveLabel(): String = if (isBoxDrawingSafe()) "[\u2013 \u2013]" else "[--]"

    fun warnLabel(msg: String): String = if (isEmojiSafe()) "[\u26A0$VS15 $msg]" else "[! $msg]"

    /** A profile directory without a config section: the provider type is unknown. */
    fun orphanLabel(): String = "[? ORPHAN]"

    /** Tracking-set profile: figures come from `tracking.db`. */
    fun trackingSetLabel(): String = "[TS]"

    /** The most permissive tier, kept for out-of-tree callers; use the tier predicates. */
    @Deprecated(
        "Use isBoxDrawingSafe() / isDingbatsSafe() / isEmojiSafe() per glyph family.",
        ReplaceWith("isEmojiSafe()"),
    )
    fun isUnicodeSafeStdout(): Boolean = isEmojiSafe()
}
