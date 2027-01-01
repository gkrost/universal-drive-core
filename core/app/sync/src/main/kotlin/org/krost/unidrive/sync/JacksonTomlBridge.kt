package org.krost.unidrive.sync

import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import tools.jackson.databind.JsonNode
import tools.jackson.dataformat.toml.TomlMapper

// Spike (#1857): decode TOML with jackson-dataformat-toml, hand the tree to the existing kotlinx serializers.
private val tomlMapper = TomlMapper()
private val bridgeJson = Json { ignoreUnknownKeys = true }

private fun JsonNode.toElement(): JsonElement =
    when {
        isObject -> JsonObject(properties().associate { (k, v) -> k to v.toElement() })
        isArray -> JsonArray(values().map { it.toElement() })
        isNull -> JsonNull
        isBoolean -> JsonPrimitive(booleanValue())
        isIntegralNumber -> JsonPrimitive(bigIntegerValue())
        isNumber -> JsonPrimitive(decimalValue())
        else -> JsonPrimitive(asString())
    }

internal fun <T> jacksonTomlDecode(deserializer: DeserializationStrategy<T>, content: String): T =
    bridgeJson.decodeFromJsonElement(deserializer, tomlMapper.readTree(content).toElement())
