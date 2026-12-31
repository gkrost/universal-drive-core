package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.TrashItem
import org.krost.unidrive.sync.PresenceProofs
import org.krost.unidrive.testing.TestScratch
import picocli.CommandLine
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** `trash purge --remote --all` behind `[general] require_presence`: the proof binds the count the command listed. */
class TrashPurgeGuardTest {
    private lateinit var dir: Path
    private lateinit var presence: PresenceFixture
    private val out = ByteArrayOutputStream()
    private val err = ByteArrayOutputStream()
    private val originalOut = System.out
    private val originalErr = System.err
    private val items = List(3) { TrashItem(id = "id-$it", isFolder = false, name = "f$it", sizeBytes = 1, deletedAtMs = null) }

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("trash-purge-guard")
        presence = PresenceFixture(dir)
        writeConfig("destructive")
        presence.enroll("work")
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        System.setErr(PrintStream(err, true, Charsets.UTF_8))
    }

    @AfterTest
    fun tearDown() {
        System.setOut(originalOut)
        System.setErr(originalErr)
        presence.close()
        dir.toFile().deleteRecursively()
    }

    private fun writeConfig(
        policy: String?,
        helper: Boolean = true,
    ) {
        Files.writeString(
            dir.resolve("config.toml"),
            presence.general(policy, helper) +
                """
                [providers.work]
                type = "localfs"
                mode = "mount"
                sync_root = "${dir.resolve("local").toString().replace('\\', '/')}"
                root_path = "${dir.resolve("remote").toString().replace('\\', '/')}"
                """.trimIndent() + "\n",
        )
    }

    private fun run(
        provider: CloudProvider,
        target: Array<String> = arrayOf("--all"),
    ): Int {
        out.reset()
        err.reset()
        val main =
            object : Main() {
                override fun createProvider(): CloudProvider = provider
            }
        return CommandLine(main)
            .also { it.executionExceptionHandler = cliExecutionExceptionHandler }
            .execute("-c", dir.toString(), "-p", "work", "trash", "purge", "--remote", *target, "--yes", "--json")
    }

    @Test
    fun a_selective_purge_refuses_without_a_proof() {
        writeConfig("destructive", helper = false)
        val provider = TrashRemoteJsonTest.TrashProvider(items)
        assertEquals(1, run(provider, arrayOf("--id", "id-0")))
        assertTrue("presence_unavailable" in out.toString(Charsets.UTF_8), out.toString())
        assertTrue(provider.purgeCalls.isEmpty(), "nothing was purged")
    }

    @Test
    fun a_selective_purge_sends_the_ids_it_purges() {
        presence.approves()
        val provider = TrashRemoteJsonTest.TrashProvider(items)
        assertEquals(0, run(provider, arrayOf("--id", "id-2", "--id", "id-0")), err.toString())
        assertEquals(listOf(listOf("id-2", "id-0")), provider.purgeCalls.map { call -> call.map { it.id } })
        val message = String(presence.messages.single())
        val ids = buildJsonObject { putJsonArray("ids") { add(JsonPrimitive("id-2")); add(JsonPrimitive("id-0")) } }
        assertEquals(
            String(PresenceProofs.message("work", "trash.purge", PresenceProofs.paramsHash(ids), message.substringAfterLast('|'))),
            message,
        )
    }

    @Test
    fun policy_off_keeps_every_command_as_it_was() {
        writeConfig("off", helper = false)
        presence.mustNotBeCalled()
        val provider = TrashRemoteJsonTest.TrashProvider(items)
        assertEquals(0, run(provider), err.toString())
        assertEquals(1, provider.emptied)
    }

    @Test
    fun trash_purge_refuses_without_a_proof() {
        writeConfig("destructive", helper = false)
        val provider = TrashRemoteJsonTest.TrashProvider(items)
        assertEquals(1, run(provider))
        assertTrue("presence_unavailable" in out.toString(Charsets.UTF_8), out.toString())
        assertEquals(0, provider.emptied, "nothing was emptied")
    }

    @Test
    fun trash_purge_sends_the_count_it_showed() {
        presence.approves()
        val provider = TrashRemoteJsonTest.TrashProvider(items)
        assertEquals(0, run(provider), err.toString())
        assertEquals(1, provider.emptied)
        val message = String(presence.messages.single())
        assertEquals(
            String(
                PresenceProofs.message("work", "trash.empty", PresenceProofs.paramsHash(buildJsonObject { put("expected_count", 3) }), message.substringAfterLast('|')),
            ),
            message,
        )
    }

    @Test
    fun trash_purge_lists_again_after_the_proof_and_leaves_a_changed_trash_alone() {
        presence.approves()
        val provider = TrashRemoteJsonTest.TrashProvider(items)
        // The fourth item is there only once the person approved: a listing before the proof does not show it.
        provider.onList = { if (presence.messages.isNotEmpty()) provider.items = items + TrashItem(id = "late", isFolder = false, name = "late", sizeBytes = 1) }
        assertEquals(1, run(provider))
        assertTrue("trash_changed" in out.toString(Charsets.UTF_8), out.toString())
        assertEquals(1, presence.messages.size)
        assertEquals(0, provider.emptied)
    }

    @Test
    fun trash_purge_proof_covers_the_expected_bytes_when_given() {
        presence.approves()
        val provider = TrashRemoteJsonTest.TrashProvider(items)
        assertEquals(0, run(provider, arrayOf("--all", "--expected-count", "3", "--expected-bytes", "3")), err.toString())
        assertEquals(1, provider.emptied)
        val message = String(presence.messages.single())
        val hash = PresenceProofs.paramsHash(buildJsonObject { put("expected_count", 3); put("expected_bytes", 3) })
        assertEquals(String(PresenceProofs.message("work", "trash.empty", hash, message.substringAfterLast('|'))), message)
    }

    @Test
    fun a_proof_of_other_bytes_or_of_the_count_alone_does_not_count_when_bytes_are_expected() {
        val forged = listOf(buildJsonObject { put("expected_count", 3); put("expected_bytes", 4) }, buildJsonObject { put("expected_count", 3) })
        for (params in forged) {
            presence.signsInstead { it.withParamsHash(params) }
            val provider = TrashRemoteJsonTest.TrashProvider(items)
            assertEquals(1, run(provider, arrayOf("--all", "--expected-bytes", "3")), params.toString())
            assertTrue("presence_invalid" in out.toString(Charsets.UTF_8), out.toString())
            assertEquals(0, provider.emptied)
        }
    }

    @Test
    fun a_proof_for_another_count_does_not_count() {
        presence.signsInstead { it.withParamsHash(buildJsonObject { put("expected_count", 2) }) }
        val provider = TrashRemoteJsonTest.TrashProvider(items)
        assertEquals(1, run(provider))
        assertTrue("presence_invalid" in out.toString(Charsets.UTF_8), out.toString())
        assertEquals(0, provider.emptied)
    }
}
