package org.krost.unidrive.s3

import org.krost.unidrive.PermanentUploadFailureException

/**
 * A key with a `.` or `..` path segment cannot be addressed: the client normalises
 * the URL path before it sends, so the signature would cover a different path than the one requested, and the request
 * would fail or reach another object. Such a key is left out of listings and never signed.
 */
internal object S3Keys {
    /** True when a whole `/`-separated component of [key] is `.` or `..`. `a.b`, `..x` and `x..` are ordinary names. */
    fun hasDotSegment(key: String): Boolean = key.split('/').any { it == "." || it == ".." }

    fun requireAddressable(key: String) {
        if (hasDotSegment(key)) throw S3DotSegmentKeyException(key)
    }

    /** An XML 1.0 `Char` throughout: a `DeleteObjects` body cannot carry any other key (a control character, a lone surrogate), which goes through a single DELETE. */
    fun isXmlSafe(key: String): Boolean {
        var i = 0
        while (i < key.length) {
            val cp = key.codePointAt(i)
            val ok = cp == 0x9 || cp == 0xA || cp == 0xD || cp in 0x20..0xD7FF || cp in 0xE000..0xFFFD || cp in 0x10000..0x10FFFF
            if (!ok) return false
            i += Character.charCount(cp)
        }
        return true
    }

    fun requireAddressable(keys: Collection<String>) = keys.forEach(::requireAddressable)
}

/** The key has a `.` or `..` segment, which an S3 request cannot carry intact. The same key fails the same way again: no retry. */
class S3DotSegmentKeyException(
    val key: String,
) : PermanentUploadFailureException("S3 key '$key' has a '.' or '..' path segment; a request for it cannot be signed correctly, so it is refused")
