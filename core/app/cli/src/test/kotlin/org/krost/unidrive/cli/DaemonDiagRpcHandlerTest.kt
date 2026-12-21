package org.krost.unidrive.cli

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.LoggerContext
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.ipc.IpcWire
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** #1324: the wire of `daemon.log_level` and `daemon.diag`: the replies, the refusal tokens and what each action asks of the runtime. */
class DaemonDiagRpcHandlerTest {
    private val context = LoggerContext().apply { getLogger("org.krost.unidrive").level = Level.INFO }

    private class FakeDiagnostics : DaemonDiagnostics {
        val asked = mutableListOf<String>()
        var outcome: DaemonDiagnostics.Outcome = DaemonDiagnostics.Outcome.Report("summary text")

        override fun nativeMemory() = outcome.also { asked += "nmt" }

        override fun trimNativeHeap() = outcome.also { asked += "trim" }

        override fun startRecording(durationMs: Long) = outcome.also { asked += "jfr:$durationMs" }

        override fun close() {
            asked += "close"
        }
    }

    private val diagnostics = FakeDiagnostics()

    private fun TestScope.handler() = DaemonDiagRpcHandler(LogLevelControl(backgroundScope, { 5_000L }, context), diagnostics)

    private fun obj(line: String): JsonObject = IpcWire.json.parseToJsonElement(line).jsonObject

    private fun error(line: String): String = obj(line).getValue("error").jsonPrimitive.content

    @Test
    fun `log_level without an action reads every group`() =
        runTest {
            val r = obj(handler().logLevel("""{"verb":"daemon.log_level"}"""))
            assertEquals("true", r.getValue("ok").toString())
            assertEquals(LogLevelPolicy.GROUPS.keys.toList(), r.getValue("groups").jsonArray.map { it.jsonObject.getValue("group").jsonPrimitive.content })
            assertEquals(
                """{"group":"engine","level":"info","configured":"info","revert_at_ms":null}""",
                r.getValue("groups").jsonArray.first().toString(),
            )
        }

    @Test
    fun `log_level set answers the new level and its revert time, reset answers the configured one`() =
        runTest {
            val h = handler()
            val set = obj(h.logLevel("""{"verb":"daemon.log_level","action":"set","group":"sync","level":"DEBUG","ttl_ms":60000}"""))
            val sync = set.getValue("groups").jsonArray.map { it.jsonObject }.single { it.getValue("group").jsonPrimitive.content == "sync" }
            assertEquals("debug", sync.getValue("level").jsonPrimitive.content)
            assertEquals("65000", sync.getValue("revert_at_ms").jsonPrimitive.content)
            assertEquals(Level.DEBUG, context.getLogger("org.krost.unidrive.sync.IpcServer").effectiveLevel)

            h.logLevel("""{"verb":"daemon.log_level","action":"reset","group":"sync"}""")
            assertEquals(Level.INFO, context.getLogger("org.krost.unidrive.sync.IpcServer").effectiveLevel)
        }

    private fun groupsOf(line: String): String = obj(line).getValue("groups").toString()

    @Test
    fun `a reset whose group is not a string is refused and every level and deadline stays`() =
        runTest {
            val h = handler()
            h.logLevel("""{"action":"set","group":"sync","level":"DEBUG","ttl_ms":60000}""")
            h.logLevel("""{"action":"set","group":"http","level":"DEBUG","ttl_ms":90000}""")
            val before = groupsOf(h.logLevel("""{}"""))
            for (bad in listOf("""["http"]""", "5", "null", "true", """{"a":1}""")) {
                assertEquals("unknown_group", error(h.logLevel("""{"action":"reset","group":$bad}""")), bad)
                assertEquals(before, groupsOf(h.logLevel("""{}""")), bad)
            }
        }

    @Test
    fun `a reset with the group key omitted still resets every group`() =
        runTest {
            val h = handler()
            h.logLevel("""{"action":"set","group":"sync","level":"DEBUG","ttl_ms":60000}""")
            h.logLevel("""{"action":"set","group":"http","level":"DEBUG","ttl_ms":90000}""")
            val after = groupsOf(h.logLevel("""{"action":"reset"}"""))
            assertTrue("debug" !in after, after)
            assertEquals(LogLevelPolicy.GROUPS.size, Regex("\"revert_at_ms\":null").findAll(after).count(), after)
            assertEquals(Level.INFO, context.getLogger("org.krost.unidrive.sync.IpcServer").effectiveLevel)
        }

    @Test
    fun `a set whose group is not a string and an action that is not a string are refused and change nothing`() =
        runTest {
            val h = handler()
            h.logLevel("""{"action":"set","group":"sync","level":"DEBUG","ttl_ms":60000}""")
            val before = groupsOf(h.logLevel("""{}"""))
            assertEquals("unknown_group", error(h.logLevel("""{"action":"set","group":["http"],"level":"DEBUG"}""")))
            for (bad in listOf("""["reset"]""", "5", "null", "true")) {
                assertEquals("invalid_action", error(h.logLevel("""{"action":$bad}""")), bad)
                assertEquals("invalid_action", error(h.logLevel("""{"action":$bad,"group":"sync"}""")), bad)
            }
            assertEquals(before, groupsOf(h.logLevel("""{}""")))
        }

    @Test
    fun `log_level refusals are registry tokens and change nothing`() =
        runTest {
            val h = handler()
            val cases =
                mapOf(
                    """{"verb":"daemon.log_level","action":"mute"}""" to "invalid_action",
                    """{"verb":"daemon.log_level","action":"set","level":"debug"}""" to "missing_group",
                    """{"verb":"daemon.log_level","action":"set","group":"tray","level":"debug"}""" to "unknown_group",
                    """{"verb":"daemon.log_level","action":"reset","group":"tray"}""" to "unknown_group",
                    """{"verb":"daemon.log_level","action":"set","group":"sync"}""" to "missing_level",
                    """{"verb":"daemon.log_level","action":"set","group":"sync","level":"verbose"}""" to "invalid_level",
                    """{"verb":"daemon.log_level","action":"set","group":"sync","level":"debug","ttl_ms":999}""" to "invalid_ttl_ms",
                    """{"verb":"daemon.log_level","action":"set","group":"sync","level":"debug","ttl_ms":3600001}""" to "invalid_ttl_ms",
                    """{"verb":"daemon.log_level","action":"set","group":"sync","level":"debug","ttl_ms":"60000"}""" to "invalid_ttl_ms",
                )
            for ((request, token) in cases) assertEquals(token, error(h.logLevel(request)), request)
            assertEquals(Level.INFO, context.getLogger("org.krost.unidrive.sync.X").effectiveLevel)
        }

    @Test
    fun `diag answers each action's outcome`() =
        runTest {
            val h = handler()
            assertEquals("""{"ok":true,"action":"nmt","report":"summary text"}""", h.diag("""{"verb":"daemon.diag","action":"nmt"}"""))
            assertEquals("""{"ok":true,"action":"trim","report":"summary text"}""", h.diag("""{"verb":"daemon.diag","action":"trim"}"""))

            diagnostics.outcome = DaemonDiagnostics.Outcome.Recording(Path.of("diag", "daemon-1.jfr"), 70_000L)
            val jfr = obj(h.diag("""{"verb":"daemon.diag","action":"jfr","duration_ms":5000}"""))
            assertEquals(Path.of("diag", "daemon-1.jfr").toString(), jfr.getValue("jfr_path").jsonPrimitive.content)
            assertEquals("70000", jfr.getValue("stops_at_ms").jsonPrimitive.content)
            h.diag("""{"verb":"daemon.diag","action":"jfr"}""")
            assertEquals(listOf("nmt", "trim", "jfr:5000", "jfr:60000"), diagnostics.asked, "the default recording is a minute")

            diagnostics.outcome = DaemonDiagnostics.Outcome.Busy
            assertEquals("busy", error(h.diag("""{"verb":"daemon.diag","action":"jfr"}""")))
            diagnostics.outcome = DaemonDiagnostics.Outcome.Unsupported("no glibc")
            assertEquals("""{"ok":false,"error":"unsupported","message":"no glibc"}""", h.diag("""{"verb":"daemon.diag","action":"trim"}"""))
        }

    @Test
    fun `diag refusals are registry tokens and ask nothing of the runtime`() =
        runTest {
            val h = handler()
            val cases =
                mapOf(
                    """{"verb":"daemon.diag"}""" to "missing_action",
                    """{"verb":"daemon.diag","action":"heapdump"}""" to "invalid_action",
                    """{"verb":"daemon.diag","action":"jfr","duration_ms":999}""" to "invalid_duration_ms",
                    """{"verb":"daemon.diag","action":"jfr","duration_ms":600001}""" to "invalid_duration_ms",
                    """{"verb":"daemon.diag","action":"jfr","duration_ms":1.5}""" to "invalid_duration_ms",
                )
            for ((request, token) in cases) assertEquals(token, error(h.diag(request)), request)
            assertEquals(emptyList(), diagnostics.asked)
        }

    @Test
    fun `the jvm diagnostics of the test runtime answer nmt off, trim per platform, and a recording that is written`() {
        val dir = TestScratch.directory("daemon-diag")
        val jvm = JvmDaemonDiagnostics(dir.resolve("diag"))
        try {
            val nmt = jvm.nativeMemory()
            assertTrue(nmt is DaemonDiagnostics.Outcome.Unsupported && "NativeMemoryTracking" in nmt.reason, "the test JVM runs without NMT: $nmt")
            val trim = jvm.trimNativeHeap()
            assertTrue(trim is DaemonDiagnostics.Outcome.Report || (trim is DaemonDiagnostics.Outcome.Unsupported && "glibc" in trim.reason), "$trim")

            // Ten minutes, so the second start meets it running on a loaded machine too; close() stops it and writes the file.
            val started = jvm.startRecording(600_000L)
            assertTrue(started is DaemonDiagnostics.Outcome.Recording, "$started")
            assertEquals(DaemonDiagnostics.Outcome.Busy, jvm.startRecording(1_000L), "one recording at a time")
            jvm.close()
            assertTrue(Files.size(started.path) > 0, "the stopped recording is written to ${started.path}")
            assertEquals(dir.resolve("diag"), started.path.parent)
        } finally {
            jvm.close()
            dir.toFile().deleteRecursively()
        }
    }
}
