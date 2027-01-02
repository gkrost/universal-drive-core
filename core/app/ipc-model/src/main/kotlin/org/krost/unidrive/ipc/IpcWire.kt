package org.krost.unidrive.ipc

import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.io.ndjsonLine

/**
 * Wire encoder for typed IPC lines. Writes fields in declaration order; properties without defaults are always written
 * (as `null` if null), properties with defaults are omitted when equal to the default unless `@EncodeDefault` is set,
 * readers ignore unknown keys, and [org.krost.unidrive.io.ndjsonString] escapes NEL/LS/PS so values cannot split lines.
 */
object IpcWire {
    val json: Json =
        Json {
            encodeDefaults = false
            explicitNulls = true
            ignoreUnknownKeys = true
            prettyPrint = false
        }

    // Enforced only when JVM assertions are on (test runs, not the shipped daemon).
    private val checkErrorTokens: Boolean = IpcWire::class.java.desiredAssertionStatus()

    fun <T> encode(
        serializer: KSerializer<T>,
        value: T,
    ): String = checked(ndjsonLine(json.encodeToString(serializer, value)))

    /** For [CompletedEvent] only, whose failure `error` still carries free text rather than a registry token. */
    fun <T> encodeWithFreeTextError(
        serializer: KSerializer<T>,
        value: T,
    ): String = ndjsonLine(json.encodeToString(serializer, value))

    /** Registry check for a line rendered outside [encode]. */
    fun checked(line: String): String {
        if (checkErrorTokens) {
            unregisteredError(line)?.let { throw AssertionError("wire error \"$it\" is not a token of IpcErrorTokens: $line") }
        }
        return line
    }

    /** Top-level string `error` not accepted by [registered], or null (ignores boolean `error` flags). */
    fun unregisteredError(
        line: String,
        registered: (String) -> Boolean = { IpcErrorTokens.ofWireError(it) != null },
    ): String? {
        if ("\"error\"" !in line) return null
        val error = (runCatching { json.parseToJsonElement(line) }.getOrNull() as? JsonObject)?.get("error") as? JsonPrimitive ?: return null
        return error.content.takeIf { error.isString && !registered(it) }
    }
}

interface IpcLine {
    fun encode(): String
}
