package org.krost.unidrive.onedrive

import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals

/** The nightly's token script asks for the sign-in's scopes: a wider one can be missing from the token's grant (#189). */
class NightlyTokenScopeTest {
    private val script = "scripts/ci/mint-onedrive-access-token.sh"

    private fun scriptText(): String =
        generateSequence(Path.of("").toAbsolutePath()) { it.parent }
            .map { it.resolve(script) }
            .first { Files.exists(it) }
            .let { Files.readString(it) }

    @Test
    fun `the nightly token script asks for exactly the scopes of a default sign-in`() {
        val asked = Regex("""--data-urlencode "scope=([^"]*)"""").findAll(scriptText()).map { it.groupValues[1] }.toList()
        assertEquals(listOf(OAuthService(OneDriveConfig()).use { it.scopes }), asked)
    }
}
