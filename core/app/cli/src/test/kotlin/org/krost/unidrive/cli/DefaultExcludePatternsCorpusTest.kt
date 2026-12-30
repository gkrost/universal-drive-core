package org.krost.unidrive.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.sync.DefaultExcludePatterns
import kotlin.test.Test
import kotlin.test.assertEquals

// gkrost/universal-drive-core#1723 S1: a front-end reads the default excludes from the corpus instead of keeping its own copy.
class DefaultExcludePatternsCorpusTest {
    @Test
    fun `the published default exclude list equals the engine's list`() {
        val text = checkNotNull(javaClass.getResource("/ipc-contract/default-exclude-patterns.json")).readText()
        val published = Json.parseToJsonElement(text).jsonObject.getValue("patterns").jsonArray.map { it.jsonPrimitive.content }
        val code = DefaultExcludePatterns.PATTERNS
        assertEquals(
            code,
            published,
            "default-exclude-patterns.json differs from DefaultExcludePatterns.PATTERNS; " +
                "missing in the file: ${code - published.toSet()}, only in the file: ${published - code.toSet()}; " +
                "then regenerate MANIFEST.sha256",
        )
    }
}
