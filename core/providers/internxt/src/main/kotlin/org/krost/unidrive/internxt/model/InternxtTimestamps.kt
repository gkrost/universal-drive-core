package org.krost.unidrive.internxt.model

import java.time.Instant

/** Lenient ISO-8601 parser: malformed or empty input is null, which the reconcile loop tolerates as `modified=null`. */
internal fun tryParseInternxtInstant(raw: String?): Instant? {
    if (raw.isNullOrEmpty()) return null
    return try {
        Instant.parse(raw)
    } catch (_: Exception) {
        null
    }
}
