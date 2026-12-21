package org.krost.unidrive.cli

import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.IpcAuthClient
import org.krost.unidrive.sync.IpcEndpoint
import org.krost.unidrive.sync.ProcessLock
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.ByteBuffer
import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * gkrost/universal-drive-core#1450 B2: `pin` and `unpin` on a mount profile. `pin` asks the daemon (`hydration.pin`,
 * owner token), starting it when none runs; `unpin` asks the running daemon, or with none removes the rule under the
 * profile lock (owner decision 2026-12-14, D4). The CLI runs as a subprocess against a stand-in daemon ([withStandIn])
 * or a real `daemon run`.
 */
class MountPinUnpinTest {
    private fun MountFixture.withDb(block: (StateDatabase) -> Unit) {
        val db = StateDatabase(profileDir.resolve("state.db"))
        db.initialize()
        try {
            block(db)
        } finally {
            db.close()
        }
    }

    private fun row(
        path: String,
        pinned: Boolean,
    ) = SyncEntry(
        path = path, remoteId = "id$path", remoteHash = null, remoteSize = 5, remoteModified = Instant.parse("2026-12-01T00:00:00Z"),
        localMtime = null, localSize = null, isFolder = false, isPinned = pinned, isHydrated = false, lastSynced = Instant.parse("2026-12-01T00:00:00Z"),
    )

    // What the command printed itself: without the startup log lines, which lead with a timestamp (the dirty-build WARN).
    private fun printedLines(run: MountRun): List<String> =
        run.output.lines().filter { it.isNotBlank() && !Regex("^\\d{2}:\\d{2}:\\d{2}\\.\\d{3} ").containsMatchIn(it) }

    // ── through a daemon ─────────────────────────────────────────────────────────

    @Test
    fun `pin on a mount profile asks the daemon under the full scope and prints what it pinned`() =
        withMountFixture { f ->
            f.withStandIn(mapOf(MountPins.PIN to { _ -> """{"ok":true,"pinned":2,"pinned_bytes":1600}""" })) { asked ->
                val run = f.run("pin", "x/*")
                assertEquals(0, run.exit, run.output)
                val pin = asked.single { it.verb == MountPins.PIN }
                assertEquals("full", pin.scope, "the pin verbs need the owner token")
                assertEquals("x/*", pin.path)
                assertTrue("Pinned: x/* (2 file(s)" in run.output, run.output)
                assertFalse("over the cache budget" in run.output, run.output)
            }
        }

    @Test
    fun `a pin past the cache budget pins and warns with the budget and the overshoot`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf(MountPins.PIN to { _ -> """{"ok":true,"pinned":2,"pinned_bytes":3145728,"budget_bytes":2097152,"over_by_bytes":1048576}""" }),
            ) { _ ->
                val run = f.run("pin", "x/*")
                assertEquals(0, run.exit, run.output)
                assertTrue("Pinned: x/*" in run.output, run.output)
                assertTrue("1 MiB over the cache budget of 2 MiB; they are kept anyway" in run.output, run.output)
            }
        }

    @Test
    fun `a pin on a profile without a content cache pins and says the pinned files are kept anyway`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf(MountPins.PIN to { _ -> """{"ok":true,"pinned":1,"pinned_bytes":5,"budget_bytes":0,"over_by_bytes":5}""" }),
            ) { _ ->
                val run = f.run("pin", "x/*")
                assertEquals(0, run.exit, run.output)
                assertTrue("Note: this profile keeps no content cache; the pinned files (" in run.output && ") are kept anyway." in run.output, run.output)
                assertFalse("over the cache budget" in run.output || "pin: " in run.output, "a note, not a warning: ${run.output}")
            }
        }

    @Test
    fun `unpin with a running daemon asks it to unpin`() =
        withMountFixture { f ->
            f.withStandIn(mapOf(MountPins.UNPIN to { _ -> """{"ok":true,"unpinned":2}""" })) { asked ->
                val run = f.run("unpin", "x/*")
                assertEquals(0, run.exit, run.output)
                assertEquals("x/*", asked.single { it.verb == MountPins.UNPIN }.path)
                assertTrue("Unpinned: x/* (2 file(s) no longer pinned)" in run.output, run.output)
            }
        }

    @Test
    fun `free of a pinned file is refused with its rule and keeps the copy`() =
        withMountFixture { f ->
            f.withDb { it.addPinRule("x/*", pinned = true) }
            f.withStandIn(mapOf("hydration.stat" to statReplies(mapOf("/x/a.bin" to fileEntry("/x/a.bin"))), "hydration.dehydrate" to okReply)) { asked ->
                val run = f.run("free", "/x/a.bin")
                assertEquals(1, run.exit, run.output)
                assertTrue("free: '/x/a.bin' is pinned by rule 'x/*'; unpin it first. Nothing was freed." in run.output, run.output)
                assertTrue(asked.none { it.verb == "hydration.dehydrate" }, "the copy is kept")
            }
        }

    @Test
    fun `a bare folder name that pins no file gets a hint`() =
        withMountFixture { f ->
            f.withStandIn(mapOf(MountPins.PIN to { _ -> """{"ok":true,"pinned":0,"pinned_bytes":0}""" })) { _ ->
                val run = f.run("pin", "docs")
                assertEquals(0, run.exit, run.output)
                assertTrue("To pin the files of a folder, use 'docs/**'." in run.output, run.output)
            }
        }

    // ── unpin with no daemon (D4) ─────────────────────────────────────────────────────

    @Test
    fun `unpin with no daemon removes the rule under the profile lock and starts nothing`() =
        withMountFixture { f ->
            f.withDb {
                it.addPinRule("x/*", pinned = true)
                it.addPinRule("y/*", pinned = true)
            }
            val run = f.run("unpin", "x/*")
            assertEquals(0, run.exit, run.output)
            f.withDb { assertEquals(listOf("y/*" to true), it.getPinRules()) }
            assertFalse(Files.exists(f.socket), "no daemon was started")
        }

    @Test
    fun `unpin of the last rule with no daemon clears every pinned row`() =
        withMountFixture { f ->
            f.withDb {
                it.addPinRule("x/*", pinned = true)
                it.upsertEntry(row("/x/a.bin", pinned = true))
            }
            assertEquals(0, f.run("unpin", "x/*").exit)
            f.withDb { assertFalse(it.getEntry("/x/a.bin")!!.isPinned) }
        }

    // ── pin without a pattern lists the rules (#1548) ────────────────────────────────

    @Test
    fun `pin without a pattern lists every stored rule in stored order, a negated rule as !pattern`() =
        withMountFixture { f ->
            f.withDb {
                it.addPinRule("x/*", pinned = true)
                it.addPinRule("y/*", pinned = false)
                it.addPinRule("z/**", pinned = true)
            }
            val run = f.run("pin")
            assertEquals(0, run.exit, run.output)
            assertEquals(listOf("x/*", "!y/*", "z/**"), printedLines(run), run.output)
        }

    @Test
    fun `pin without a pattern reads only the database, listing beside a daemon that holds the profile and asking it nothing`() =
        withMountFixture { f ->
            f.withDb {
                it.addPinRule("x/*", pinned = true)
                it.addPinRule("y/*", pinned = false)
            }
            f.withStandIn(mapOf()) { asked ->
                val run = f.run("pin")
                assertEquals(0, run.exit, run.output)
                assertEquals(listOf("x/*", "!y/*"), printedLines(run), run.output)
                assertTrue(asked.none { it.verb == MountPins.PIN || it.verb == MountPins.UNPIN }, run.output)
            }
        }

    @Test
    fun `pin without a pattern on a profile with no stored rule says so once and exits 0`() =
        withMountFixture { f ->
            val run = f.run("pin")
            assertEquals(0, run.exit, run.output)
            assertEquals(listOf("No pin rules stored for this profile."), printedLines(run), run.output)
        }

    @Test
    fun `pin without a pattern on an unreadable state db fails nonzero and never claims there are no rules`() =
        withMountFixture { f ->
            Files.write(f.profileDir.resolve("state.db"), ByteArray(4096) { (it * 31 + 7).toByte() })
            val run = f.run("pin")
            assertEquals(1, run.exit, run.output)
            assertTrue("cannot read the stored pin rules" in run.output, run.output)
            assertFalse("No pin rules stored" in run.output, run.output)
        }

    @Test
    fun `pin without a pattern on a truncated state db fails nonzero`() =
        withMountFixture { f ->
            f.withDb { it.addPinRule("x/*", pinned = true) }
            val db = f.profileDir.resolve("state.db")
            Files.write(db, Files.readAllBytes(db).copyOf(100))
            val run = f.run("pin")
            assertEquals(1, run.exit, run.output)
            assertFalse("No pin rules stored" in run.output, run.output)
        }

    @Test
    fun `status stays silent about the stored pin rules`() =
        withMountFixture { f ->
            f.withDb { it.addPinRule("x/*", pinned = true) }
            val text = f.run("status")
            assertEquals(0, text.exit, text.output)
            assertFalse("x/*" in text.output, text.output)
            assertFalse("pin rule" in text.output, text.output)
            val json = f.run("status", "--json")
            assertEquals(0, json.exit, json.output)
            assertFalse("x/*" in json.output, json.output)
        }

    // ── error paths ───────────────────────────────────────────────────────────────────

    @Test
    fun `unpin of a rule that is not stored says so and changes nothing`() =
        withMountFixture { f ->
            f.withDb { it.addPinRule("y/*", pinned = true) }
            val stopped = f.run("unpin", "x/*")
            assertEquals(1, stopped.exit, stopped.output)
            assertTrue("No pin rule: x/*" in stopped.output, stopped.output)
            f.withDb { assertEquals(listOf("y/*" to true), it.getPinRules()) }
            f.withStandIn(mapOf(MountPins.UNPIN to { _ -> """{"ok":false,"error":"no_such_rule"}""" })) { _ ->
                val running = f.run("unpin", "x/*")
                assertEquals(1, running.exit, running.output)
                assertTrue("No pin rule: x/*" in running.output, running.output)
            }
        }

    @Test
    fun `a pattern the daemon cannot read is refused`() =
        withMountFixture { f ->
            f.withStandIn(mapOf(MountPins.PIN to { _ -> """{"ok":false,"error":"invalid_pattern"}""" })) { _ ->
                val run = f.run("pin", "[")
                assertEquals(1, run.exit, run.output)
                assertTrue("pin: '[' is not a pattern the daemon can read; nothing was changed." in run.output, run.output)
            }
        }

    @Test
    fun `a daemon that refuses the owner token pins nothing`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf(MountPins.PIN to { _ -> """{"ok":true,"pinned":0,"pinned_bytes":0}""" }),
                afterIssue = { Files.writeString(IpcAuth.tokenFile(f.profileDir, IpcAuth.Scope.FULL), "0".repeat(64)) },
            ) { asked ->
                val run = f.run("pin", "x/*")
                assertEquals(1, run.exit, run.output)
                assertTrue("refused the connection" in run.output && "nothing was pinned" in run.output, run.output)
                assertTrue(asked.none { it.verb == MountPins.PIN })
            }
        }

    @Test
    fun `unpin and pin while another unidrive process holds the profile are refused`() =
        withMountFixture { f ->
            f.withDb { it.addPinRule("x/*", pinned = true) }
            val lock = ProcessLock(f.profileDir.resolve(".lock"))
            assertTrue(lock.tryLock(ProcessLock.Mode.SYNC))
            try {
                val unpin = f.run("unpin", "x/*")
                assertEquals(1, unpin.exit, unpin.output)
                assertTrue("in use by another process" in unpin.output, unpin.output)
                val pin = f.run("pin", "y/*")
                assertEquals(1, pin.exit, pin.output)
                assertTrue("cannot be started" in pin.output, pin.output)
            } finally {
                lock.unlock()
            }
            f.withDb { assertEquals(listOf("x/*" to true), it.getPinRules()) }
        }

    // ── a real daemon ────────────────────────────────────────────────────────────────

    @Test
    fun `pin on a mount profile downloads the matching files through the running daemon`() =
        withMountFixture { f ->
            Files.createDirectories(f.remote.resolve("x"))
            Files.write(f.remote.resolve("x/a.bin"), ByteArray(3000) { 1 })
            Files.write(f.remote.resolve("x/b.bin"), ByteArray(3000) { 2 })
            val daemon = f.startRealDaemon()
            try {
                // A fresh daemon knows a folder once it is listed, as the mount lists it.
                assertEquals(0, f.run("ls", "/").exit)
                assertEquals(0, f.run("ls", "/x").exit)
                IpcAuthClient.connect(IpcEndpoint(f.socket, f.profileDir, f.name), IpcAuth.Scope.READ).use { events ->
                    events.write(ByteBuffer.wrap("{\"verb\":\"hydration.subscribe\"}\n".toByteArray()))
                    val pin = f.run("pin", "x/*")
                    assertEquals(0, pin.exit, pin.output)
                    assertTrue("Pinned: x/* (2 file(s)" in pin.output, pin.output)
                    // The eager downloads announce themselves on the event stream: read until both are hydrated. A stream
                    // that stays silent is closed after a minute, which ends the blocking read.
                    val watchdog = Thread { runCatching { Thread.sleep(60_000); events.close() } }.apply { isDaemon = true; start() }
                    val seen = HashSet<String>()
                    val pending = StringBuilder()
                    val buf = ByteBuffer.allocate(8192)
                    while (seen.size < 2) {
                        buf.clear()
                        val read = runCatching { events.read(buf) }.getOrDefault(-1)
                        if (read <= 0) fail("the event stream ended or stayed silent before both files were hydrated: $seen")
                        pending.append(String(buf.array(), 0, buf.position()))
                        while ('\n' in pending) {
                            val line = pending.substring(0, pending.indexOf("\n")).also { pending.delete(0, it.length + 1) }
                            val json = line.asJsonObjectOrNull() ?: continue
                            if (json["event"]?.toString() == "\"hydrated\"") seen += json["path"].toString().trim('"')
                        }
                    }
                    watchdog.interrupt()
                }
            } finally {
                f.stopDaemon()
                daemon.destroyForcibly()
                daemon.waitFor(10, TimeUnit.SECONDS)
            }
        }
}
