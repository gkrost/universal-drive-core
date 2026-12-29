package org.krost.unidrive.cli

import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * The guard of gkrost/unidrive-cli#266 slice I7: no hand-built JSON in the daemon's main sources. Every reply and event the
 * daemon writes is a typed line of :app:ipc-model; a `"""{...}` template, an escaped `"{\"..."` string or an escaped
 * `\"ok\":` member is how a reply drifted from the corpus before the model existed. A new one fails here.
 *
 * Scope: the main sources of every module under `core/app` (the daemon and its clients). The providers' HTTP request bodies are not IPC.
 * [allowlist] holds what stays hand-built, each with its reason: the CLI's client request lines (a request is one fixed
 * verb; the client has no model for it), the keyring helper's own pipe protocol, the `quota` command's stdout shape and
 * one reply matcher. The count per file is exact: a second hand-built line in an allowlisted file fails, and so does an
 * entry whose line was removed. The scan recognizes templates on one line. JSON assembled across lines
 * or assembled by string manipulation may require code review.
 */
class IpcHandBuiltJsonGuardTest {
    private class Allowed(val lines: Int, val reason: String)

    private val allowlist: Map<String, Allowed> =
        mapOf(
            "daemon/src/main/kotlin/org/krost/unidrive/sync/IpcAuthClient.kt" to Allowed(
                2,
                "client request lines hello and hello.proof of the handshake",
            ),
            "cli/src/main/kotlin/org/krost/unidrive/cli/DaemonAutospawn.kt" to Allowed(
                1,
                "client request line daemon.status",
            ),
            "cli/src/main/kotlin/org/krost/unidrive/cli/DaemonCommand.kt" to Allowed(
                3,
                "client request lines daemon.status, daemon.shutdown and quota.refresh",
            ),
            "cli/src/main/kotlin/org/krost/unidrive/cli/RefreshCommand.kt" to Allowed(
                2,
                "client request lines sync.subscribe and refresh.run",
            ),
            "cli/src/main/kotlin/org/krost/unidrive/cli/LogoutCommand.kt" to Allowed(
                1,
                "client request line auth.logout",
            ),
            "cli/src/main/kotlin/org/krost/unidrive/cli/UnlockHelper.kt" to Allowed(
                2,
                "request lines of the keyring unlock helper's own stdin pipe, not the daemon wire",
            ),
            "cli/src/main/kotlin/org/krost/unidrive/cli/QuotaCommand.kt" to Allowed(
                2,
                "stdout of `unidrive quota` (a CLI output shape, not a wire reply)",
            ),
            "hydration/src/main/kotlin/org/krost/unidrive/hydration/NfcSpellingWins.kt" to Allowed(
                1,
                "a matcher on a reply the typed model rendered, not a reply builder",
            ),
        )

    private val templates =
        listOf(
            Regex("\"\"\"\\s*\\{"), // a raw string that opens a JSON object
            Regex("\"\\{\\\\\""), // "{\"…": an escaped object literal
            Regex("\\\\\"(ok|error|verb|event)\\\\\"\\s*:"), // an escaped \"ok\": member
        )

    private val core = File("../..").canonicalFile
    private val app = File(core, "app")
    private fun sourcePath(file: File): String = file.relativeTo(app).invariantSeparatorsPath

    private fun isComment(trimmed: String) = trimmed.startsWith("*") || trimmed.startsWith("//") || trimmed.startsWith("/*")

    private fun hits(text: String): Int = text.lines().count { line -> !isComment(line.trim()) && templates.any { it.containsMatchIn(line) } }

    private fun mainSources(): List<File> =
        app.listFiles().orEmpty()
            .map { File(it, "src/main") }
            .filter { it.isDirectory }
            .flatMap { root -> root.walkTopDown().filter { it.isFile && it.extension == "kt" }.toList() }

    @Test
    fun no_hand_built_json_outside_the_allowlist() {
        val sources = mainSources()
        val names = sources.map { it.name }.toSet()
        assertTrue("DaemonRuntime.kt" in names && "IpcAuthClient.kt" in names && "HydrationIpcHandler.kt" in names, "walked $core")
        val found = sources.associate { sourcePath(it) to hits(it.readText()) }.filterValues { it > 0 }
        val offenders = found.filter { (name, n) -> n != (allowlist[name]?.lines ?: 0) }
        assertEquals(
            emptyMap(),
            offenders,
            "hand-built JSON lines per file (a reply or event is a typed line of :app:ipc-model; a client request line goes on the allowlist with its reason)",
        )
    }

    @Test
    fun every_allowlist_entry_still_matches_a_hand_built_line() {
        val found = mainSources().associate { sourcePath(it) to hits(it.readText()) }
        val stale = allowlist.filter { (name, allowed) -> found[name] != allowed.lines }.keys
        assertEquals(emptySet(), stale, "allowlist entries whose count no longer holds: remove or fix them")
    }

    @Test
    fun the_detector_sees_each_template_shape_and_skips_comments() {
        assertEquals(1, hits("val a = \"\"\"{\"ok\":true}\"\"\""))
        assertEquals(1, hits("val a = \"\"\" { \"ok\":true}\"\"\""))
        assertEquals(1, hits("println(\"{\\\"quota\\\":null}\")"))
        assertEquals(1, hits("val e = \"\\\"error\\\":\\\"busy\\\"\""))
        assertEquals(0, hits("     * `{\"ok\":true}` and \"\"\"{\"ok\":true}\"\"\""))
        assertEquals(0, hits("// \"\"\"{\"ok\":true}\"\"\""))
        assertEquals(0, hits("val a = ErrorReply(error = \"busy\").encode()"))
    }

    @Test
    fun the_two_replies_converted_in_this_slice_keep_their_bytes() {
        assertEquals("""{"ok":false,"error":"wrong_mode"}""", ErrorReply(error = IpcErrorTokens.WrongMode.token).encode())
        assertEquals("""{"ok":false,"error":"paused"}""", ErrorReply(error = IpcErrorTokens.Paused.token).encode())
        assertFalse(ErrorReply(error = "paused").encode().contains("message"))
    }
}
