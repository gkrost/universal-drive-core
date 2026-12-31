package org.krost.unidrive.hydration

import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/**
 * One request line, parsed once. Fields are read from the TOP level only; an absent or wrongly typed member reads as
 * null. A line that is not one JSON object, or nests deeper than [MAX_DEPTH] (the parser recurses), is null and
 * answered `missing_verb`. A repeated member keeps the last, as `IpcServer.parseVerb` reads it.
 */
internal class HydrationRequest private constructor(private val members: JsonObject) {
    /** Null for missing or any other type. */
    fun string(key: String): String? = (members[key] as? JsonPrimitive)?.takeIf { it.isString }?.content

    /**
     * Null for missing, another type or a non-string element.
     */
    fun strings(key: String): List<String>? =
        (members[key] as? JsonArray)
            ?.takeIf { array -> array.all { it is JsonPrimitive && it.isString } }
            ?.map { (it as JsonPrimitive).content }

    /**
     * JSON `true`/`false` or the quoted words; anything else is null.
     */
    fun bool(key: String): Boolean? {
        val value = members[key] as? JsonPrimitive ?: return null
        val word = if (value.isString) value.content.lowercase() else value.content
        return when (word) {
            "true" -> true
            "false" -> false
            else -> null
        }
    }

    /**
     * [default] when absent, null when not a plain whole number in [range].
     */
    fun count(key: String, default: Int, range: IntRange): Int? {
        val member = members[key] ?: return default
        val digits = (member as? JsonPrimitive)?.takeIf { !it.isString }?.content ?: return null
        if (digits.isEmpty() || digits.length > MAX_COUNT_DIGITS || !digits.all { it in '0'..'9' }) return null
        return digits.toLong().takeIf { it in range.first..range.last }?.toInt()
    }

    /** Present, null included. */
    fun has(key: String): Boolean = key in members

    /** Present and not null (a serializer may write null for unset). */
    fun given(key: String): Boolean = members[key].let { it != null && it !is JsonNull }

    /**
     * Non-negative Long (a stream sequence number), else null.
     */
    fun wholeNumber(key: String): Long? {
        val digits = (members[key] as? JsonPrimitive)?.takeIf { !it.isString }?.content ?: return null
        if (digits.isEmpty() || digits.length > MAX_LONG_DIGITS || !digits.all { it in '0'..'9' }) return null
        return digits.toLongOrNull()
    }

    /**
     * Signed Long (a modification time may predate the epoch), else null.
     */
    fun signedWholeNumber(key: String): Long? {
        val text = (members[key] as? JsonPrimitive)?.takeIf { !it.isString }?.content ?: return null
        if (text.isEmpty() || text.length > MAX_LONG_DIGITS + 1) return null
        return text.toLongOrNull()
    }

    companion object {
        // Longer cannot be an Int.
        private const val MAX_COUNT_DIGITS = 10

        // Longer cannot be a Long.
        private const val MAX_LONG_DIGITS = 19

        // The depth IpcServer.parseVerb allows.
        private const val MAX_DEPTH = 64

        fun parse(line: String): HydrationRequest? {
            if (nestsDeeperThan(line, MAX_DEPTH)) return null
            return try {
                (Json.parseToJsonElement(line) as? JsonObject)?.let(::HydrationRequest)
            } catch (_: SerializationException) {
                null
            } catch (_: IllegalArgumentException) {
                null
            }
        }

        // Brackets inside strings do not nest.
        private fun nestsDeeperThan(line: String, limit: Int): Boolean {
            var depth = 0
            var inString = false
            var i = 0
            while (i < line.length) {
                val c = line[i]
                if (inString) {
                    if (c == '\\') i++ else if (c == '"') inString = false
                } else if (c == '"') {
                    inString = true
                } else if (c == '{' || c == '[') {
                    if (++depth > limit) return true
                } else if (c == '}' || c == ']') {
                    depth--
                }
                i++
            }
            return false
        }
    }
}
