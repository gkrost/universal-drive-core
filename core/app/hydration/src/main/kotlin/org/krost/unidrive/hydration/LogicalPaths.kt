package org.krost.unidrive.hydration

// The longest name NTFS and the common Linux file systems hold, in UTF-16 units.
internal const val MAX_SEGMENT_UTF16_UNITS = 255

/**
 * Whether [path] is a logical path a verb takes: no `.`/`..` segment, control character, inner empty segment or segment
 * over [MAX_SEGMENT_UTF16_UNITS]. "", "/", "/a/" and DEL (legal on NTFS and POSIX) pass. Host file-system name rules
 * are the verb's check.
 */
internal fun isLogicalPath(path: String): Boolean {
    val segments = path.split('/')
    return segments.withIndex().none { (i, segment) ->
        val emptyInside = segment.isEmpty() && i != 0 && i != segments.lastIndex
        emptyInside || segment == "." || segment == ".." || segment.length > MAX_SEGMENT_UTF16_UNITS || segment.any { it < ' ' }
    }
}
