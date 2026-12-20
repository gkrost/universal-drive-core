package org.krost.unidrive.cli

import ch.qos.logback.core.PropertyDefinerBase
import org.slf4j.Logger

/**
 * gkrost/unidrive-cli#37: the level of the `org.krost.unidrive` loggers is a policy of the process, set by
 * `UNIDRIVE_LOG_LEVEL=warn|info|debug` (case-insensitive). Unset or blank is INFO; any other value is INFO too,
 * and [warnIfUnknown] says so once. logback.xml reads the result through [Definer].
 */
internal object LogLevelPolicy {
    const val ENV = "UNIDRIVE_LOG_LEVEL"
    const val DEFAULT = "INFO"
    private val known = setOf("WARN", "INFO", "DEBUG")

    /** The logback level name for a raw setting; null (unset) and blank give the default. */
    fun resolve(raw: String?): String = raw?.trim()?.uppercase()?.takeIf { it in known } ?: DEFAULT

    /** The raw setting when it is set, not blank and not one of the three values; else null. */
    fun unknown(raw: String?): String? = raw?.trim()?.takeIf { it.isNotEmpty() && it.uppercase() !in known }

    fun warnIfUnknown(
        log: Logger,
        raw: String? = System.getenv(ENV),
    ) {
        unknown(raw)?.let { log.warn("{}='{}' is not warn, info or debug; using {}", ENV, it, DEFAULT.lowercase()) }
    }

    const val ENGINE_GROUP = "engine"

    val GROUPS: Map<String, List<String>> =
        linkedMapOf(
            ENGINE_GROUP to listOf("org.krost.unidrive"),
            "daemon" to listOf("org.krost.unidrive.cli"),
            "sync" to listOf("org.krost.unidrive.sync", "org.krost.unidrive.engine", "org.krost.unidrive.tracking"),
            "hydration" to listOf("org.krost.unidrive.hydration"),
            "providers" to listOf("org.krost.unidrive.onedrive", "org.krost.unidrive.internxt", "org.krost.unidrive.s3", "org.krost.unidrive.dropbox", "org.krost.unidrive.localfs", "org.krost.unidrive.xtra"),
            "http" to listOf("org.krost.unidrive.http"),
        )

    private val wireLevels = listOf("error", "warn", "info", "debug", "trace")

    fun wireLevel(raw: String): String? = raw.trim().lowercase().takeIf { it in wireLevels }

    fun isFinerThanInfo(level: String): Boolean = wireLevels.indexOf(level) > wireLevels.indexOf("info")

    const val DEFAULT_TTL_MS = 600_000L
    const val MIN_TTL_MS = 1_000L
    const val MAX_TTL_MS = 3_600_000L

    /** `<define name="UNIDRIVE_LEVEL" class="...LogLevelPolicy$Definer"/>` in logback.xml. */
    class Definer : PropertyDefinerBase() {
        override fun getPropertyValue(): String = resolve(System.getenv(ENV))
    }
}
