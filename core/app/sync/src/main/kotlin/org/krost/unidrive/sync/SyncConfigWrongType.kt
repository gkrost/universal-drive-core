package org.krost.unidrive.sync

import com.akuleshov7.ktoml.exceptions.TomlDecodingException
import kotlinx.serialization.descriptors.elementNames

// The whole text of the IllegalTypeException ktoml 0.8.0 raises for a value of the wrong type for its key. The class is
// internal and carries no fields: line, key, value and type exist in the text only. matchEntire keeps every other
// decode failure out. The value is greedy under a fixed tail, so the type read is always the last one named, the
// decoder's own, whatever the value says. A value can hold a line break, so `.` crosses one.
private val wrongTypeText =
    Regex(
        """Line (\d+): Cannot decode the key \[(.*?)] with the value \[(.*)] and with the provided type \[(.*)]\. """ +
            "Please check the type in your Serializable class or it's nullability",
        RegexOption.DOT_MATCHES_ALL,
    )

// By the Kotlin type a key is declared with: the Java class ktoml names when that key's own decoder fails, and the
// house words for the type with a value that has it.
private val scalarTypes =
    mapOf(
        "kotlin.Int" to ("Integer" to ("a whole number" to "1")),
        "kotlin.Long" to ("Long" to ("a whole number" to "1")),
        "kotlin.Boolean" to ("Boolean" to ("true or false" to "true")),
        "kotlin.Double" to ("Double" to ("a number" to "1.0")),
        "kotlin.Float" to ("Float" to ("a number" to "1.0")),
        "kotlin.String" to ("String" to ("text" to "\"text\"")),
    )

/** Every key of the config with the Kotlin type the raw model declares for it. ktoml names a key without its section. */
internal val configKeyTypes: Map<String, String> =
    listOf(RawGeneral.serializer().descriptor, RawProvider.serializer().descriptor)
        .flatMap { d -> d.elementNames.map { key -> key to d.getElementDescriptor(d.getElementIndex(key)).serialName.removeSuffix("?") }.toList() }
        .toMap()

/**
 * The house wording (gkrost/unidrive-cli#1456) for a key's own value of the wrong type, or null for any other failure,
 * which keeps ktoml's own message: that text is written for the developer of the class and names no file.
 * [keyTypes] gives each key's declared type. The words come from that type and not from the decoder ktoml names,
 * because that one is the key's own only when it is the class of the declared type: the element of a list and the
 * second attempt of a serializer that reads more than one spelling are not, and keep ktoml's message instead of
 * words that do not fit. A list is called one and not quoted, because ktoml renders a list by its element objects.
 */
internal fun wrongTypeMessage(
    source: String,
    content: String,
    keyTypes: Map<String, String>,
    e: Exception,
): String? {
    if (e !is TomlDecodingException) return null
    val matched = wrongTypeText.matchEntire(e.message.orEmpty()) ?: return null
    val (line, key, value) = matched.destructured
    val (ownClass, words) = scalarTypes[keyTypes[key]] ?: return null
    if (matched.groupValues[4].substringAfterLast('.').substringBefore(' ') != ownClass) return null
    val (wanted, example) = words
    val written = content.lines().getOrNull(line.toInt() - 1)?.substringAfter('=')?.trimStart()
    val given = if (written?.startsWith("[") == true) "a list" else "'$value'"
    return "$source line $line: the key '$key' must be $wanted (e.g. $key = $example); " +
        "the file gives $given, which does not fit. docs/config-schema/config.schema.json lists every key with the type it takes."
}

private val failedLine = Regex("""^Line (\d+): """)
private val leadingZeroLine = Regex("""\s*([\w-]+)\s*=\s*([+-]?0([0-9_]+))\s*(?:#.*)?""")

internal fun leadingZeroMessage(
    source: String,
    content: String,
    e: Exception,
): String? {
    if (e !is TomlDecodingException) return null
    val line = failedLine.find(e.message.orEmpty())?.groupValues?.get(1)?.toInt() ?: return null
    val written = content.lines().getOrNull(line - 1) ?: return null
    val (key, given, rest) = leadingZeroLine.matchEntire(written)?.destructured ?: return null
    if (configKeyTypes[key] != "kotlin.Int" && configKeyTypes[key] != "kotlin.Long") return null
    val digits = rest.trimStart('0', '_')
    val fixed = if (digits.isEmpty()) "0" else given.substringBefore('0') + digits
    return "$source line $line: the key '$key' has a number with a leading zero, $given, which TOML does not allow. Write $key = $fixed"
}
