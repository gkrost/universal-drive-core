package org.krost.unidrive.cli

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.krost.unidrive.sync.IpcAuth
import org.krost.unidrive.sync.ProcessLock
import java.nio.file.Files
import java.util.concurrent.TimeUnit

/**
 * gkrost/universal-drive-core#1450 B1: `get` and `free` on a mount profile go through the profile's daemon
 * (`hydration.hydrate` / `hydration.dehydrate` with the owner token); with no daemon running they start it first, as
 * `mount` and `refresh` do. The CLI runs as a subprocess (its refusals end in `System.exit`), pointed by
 * `UNIDRIVE_IPC_DIR` at a socket folder inside the scratch folder. Most tests answer from a stand-in daemon in this JVM
 * (a real [IpcServer] with the profile's tokens, holding the profile lock as a daemon); two run a real `daemon run`.
 */
class MountGetFreeTest {
    // ── the daemon route, against a stand-in ───────────────────────────────────────

    @Test
    fun `free on a mount profile asks the daemon to dehydrate under the full scope and exits 0`() =
        withMountFixture { f ->
            f.withStandIn(mapOf("hydration.stat" to statReplies(mapOf("/d/f.bin" to fileEntry("/d/f.bin"))), "hydration.dehydrate" to okReply)) { asked ->
                val run = f.run("free", "d/f.bin")
                assertEquals(0, run.exit, run.output)
                val dehydrate = asked.single { it.verb == "hydration.dehydrate" }
                assertEquals("full", dehydrate.scope, "a write verb needs the owner token")
                assertEquals("/d/f.bin", dehydrate.path)
                assertTrue("Freed /d/f.bin" in run.output, run.output)
            }
        }

    // #1600: the CLI hashes a socket name whose default path is too long, as a deep temp dir made it on the Windows runner.
    @Test
    fun `free finds the daemon of a profile whose socket name is hashed`() =
        withMountFixture(name = "mgf" + "x".repeat(87)) { f ->
            f.withStandIn(mapOf("hydration.stat" to statReplies(mapOf("/d/f.bin" to fileEntry("/d/f.bin"))), "hydration.dehydrate" to okReply)) { asked ->
                val run = f.run("free", "/d/f.bin")
                assertEquals(0, run.exit, run.output)
                assertEquals("/d/f.bin", asked.single { it.verb == "hydration.dehydrate" }.path)
            }
        }

    @Test
    fun `free on a mount profile reports busy while the file is open and exits 75`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf(
                    "hydration.stat" to statReplies(mapOf("/d/f.bin" to fileEntry("/d/f.bin"))),
                    "hydration.dehydrate" to { _ -> """{"ok":false,"error":"busy"}""" },
                ),
            ) { _ ->
                val run = f.run("free", "/d/f.bin")
                assertEquals(75, run.exit, run.output)
                assertTrue("free: '/d/f.bin' is open, transferring or has changes not yet uploaded; nothing was freed." in run.output, run.output)
            }
        }

    @Test
    fun `get on a mount profile asks the daemon to hydrate and writes nothing into the sync root`() =
        withMountFixture { f ->
            f.withStandIn(mapOf("hydration.stat" to statReplies(mapOf("/d/f.bin" to fileEntry("/d/f.bin"))), "hydration.hydrate" to okReply)) { asked ->
                val run = f.run("get", "/d/f.bin")
                assertEquals(0, run.exit, run.output)
                val hydrate = asked.single { it.verb == "hydration.hydrate" }
                assertEquals("full", hydrate.scope)
                assertEquals("/d/f.bin", hydrate.path)
                assertFalse("Already hydrated" in run.output, run.output)
                assertTrue(Files.list(f.syncRoot).use { it.findFirst().isEmpty }, "a mount profile's sync root stays unused")
            }
        }

    @Test
    fun `get on a mount folder hydrates each file below it once and skips folders and excluded files`() =
        withMountFixture { f ->
            val listings =
                mapOf(
                    "/d" to listOf(fileEntry("/d/a.bin"), folderEntry("/d/s"), fileEntry("/d/x.tmp", excluded = true)),
                    "/d/s" to listOf(fileEntry("/d/s/b.bin")),
                )
            f.withStandIn(
                mapOf(
                    "hydration.stat" to statReplies(mapOf("/d" to folderEntry("/d"))),
                    "hydration.list" to { prefix -> """{"ok":true,"entries":[${listings[prefix].orEmpty().joinToString(",")}]}""" },
                    "hydration.hydrate" to okReply,
                ),
            ) { asked ->
                val run = f.run("get", "/d")
                assertEquals(0, run.exit, run.output)
                assertEquals(listOf("/d/a.bin", "/d/s/b.bin"), asked.filter { it.verb == "hydration.hydrate" }.map { it.path }.sortedBy { it })
            }
        }

    // ── error paths ────────────────────────────────────────────────────────────────

    @Test
    fun `free and get of a path the daemon does not know say Not tracked and ask nothing else`() =
        withMountFixture { f ->
            f.withStandIn(mapOf("hydration.stat" to statReplies(emptyMap()), "hydration.hydrate" to okReply, "hydration.dehydrate" to okReply)) { asked ->
                for (verb in listOf("free", "get")) {
                    val run = f.run(verb, "/nope.bin")
                    assertEquals(1, run.exit, run.output)
                    assertTrue("Not tracked: /nope.bin" in run.output, run.output)
                }
                assertTrue(asked.none { it.verb == "hydration.hydrate" || it.verb == "hydration.dehydrate" }, "nothing is hydrated or freed")
            }
        }

    @Test
    fun `free of a mount folder is refused and nothing is freed`() =
        withMountFixture { f ->
            f.withStandIn(mapOf("hydration.stat" to statReplies(mapOf("/d" to folderEntry("/d"))), "hydration.dehydrate" to okReply)) { asked ->
                val run = f.run("free", "/d")
                assertEquals(1, run.exit, run.output)
                assertTrue("free: '/d' is a folder" in run.output, run.output)
                assertTrue(asked.none { it.verb == "hydration.dehydrate" })
            }
        }

    @Test
    fun `a daemon that refuses the owner token is reported and nothing is freed`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf("hydration.stat" to statReplies(mapOf("/d/f.bin" to fileEntry("/d/f.bin"))), "hydration.dehydrate" to okReply),
                // The read token stays good (the start probe passes); the owner token on disk is no longer the daemon's.
                afterIssue = { Files.writeString(IpcAuth.tokenFile(f.profileDir, IpcAuth.Scope.FULL), "0".repeat(64)) },
            ) { asked ->
                val run = f.run("free", "/d/f.bin")
                assertEquals(1, run.exit, run.output)
                assertTrue("refused the connection" in run.output, run.output)
                assertTrue("nothing was freed" in run.output, run.output)
                assertTrue(asked.none { it.verb == "hydration.dehydrate" })
            }
        }

    @Test
    fun `get of a folder reports the files the daemon could not hydrate and exits 1`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf(
                    "hydration.stat" to statReplies(mapOf("/d" to folderEntry("/d"))),
                    "hydration.list" to { _ -> """{"ok":true,"entries":[${fileEntry("/d/a.bin")},${fileEntry("/d/b.bin")}]}""" },
                    "hydration.hydrate" to { path -> if (path == "/d/a.bin") """{"ok":false,"error":"provider_error"}""" else """{"ok":true}""" },
                ),
            ) { asked ->
                val run = f.run("get", "/d")
                assertEquals(1, run.exit, run.output)
                assertTrue("/d/a.bin" in run.output && "provider_error" in run.output, run.output)
                assertEquals(2, asked.count { it.verb == "hydration.hydrate" }, "a failed file does not stop the others")
            }
        }

    @Test
    fun `a file the listing calls local that the hydrate then refuses is counted once, never a negative fetched`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf(
                    "hydration.stat" to statReplies(mapOf("/d" to folderEntry("/d"))),
                    "hydration.list" to { _ -> """{"ok":true,"entries":[{"path":"/d/a.bin","size":5,"mtime_ms":1,"folder":false,"hydrated":true}],"complete":true}""" },
                    "hydration.hydrate" to { _ -> """{"ok":false,"error":"busy"}""" },
                ),
            ) { _ ->
                val run = f.run("get", "/d")
                assertTrue("Fetched 0 of the 1 file(s) under /d" in run.output, run.output)
                assertTrue("(1 already local, 0 skipped" in run.output, run.output)
                assertEquals(0, run.exit, run.output)
            }
        }

    @Test
    fun `get of an excluded folder on a mount profile is skipped like an excluded file and exits 1`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf(
                    "hydration.stat" to statReplies(mapOf("/d" to """{"path":"/d","size":0,"mtime_ms":1,"folder":true,"hydrated":false,"excluded":true}""")),
                ),
            ) { asked ->
                val run = f.run("get", "/d")
                assertEquals(1, run.exit, run.output)
                assertTrue("skipped excluded item: /d" in run.output, run.output)
                assertTrue(asked.none { it.verb == "hydration.list" }, "an excluded folder is not walked")
            }
        }

    @Test
    fun `with another unidrive process holding the profile no daemon is started and nothing is asked`() =
        withMountFixture { f ->
            val lock = ProcessLock(f.profileDir.resolve(".lock"))
            assertTrue(lock.tryLock(ProcessLock.Mode.SYNC))
            try {
                for (verb in listOf("free", "get")) {
                    val run = f.run(verb, "/d/f.bin")
                    assertEquals(1, run.exit, run.output)
                    assertTrue("cannot be started" in run.output, run.output)
                }
                assertFalse(Files.exists(f.socket), "no daemon was spawned")
            } finally {
                lock.unlock()
            }
        }

    @Test
    fun `get of the root walks the drive's folders and not the view, trash or backups roots`() =
        withMountFixture { f ->
            val listings =
                mapOf(
                    "" to listOf(
                        fileEntry("/a.bin"), folderEntry("/d"),
                        """{"path":"/Recents","size":0,"mtime_ms":1,"folder":true,"hydrated":false,"read_only":true,"view":"recents"}""",
                        """{"path":"/.Trash","size":0,"mtime_ms":1,"folder":true,"hydrated":false,"trash_root":true}""",
                        """{"path":"/.Backups","size":0,"mtime_ms":1,"folder":true,"hydrated":false,"backups_root":true}""",
                    ),
                    // An entry that does not lie below the folder that listed it is not this walk's.
                    "/d" to listOf(fileEntry("/d/b.bin"), fileEntry("/elsewhere/x.bin")),
                )
            f.withStandIn(
                mapOf(
                    "hydration.list" to { prefix -> """{"ok":true,"entries":[${listings[prefix].orEmpty().joinToString(",")}],"complete":true}""" },
                    "hydration.hydrate" to okReply,
                ),
            ) { asked ->
                val run = f.run("get", "/")
                assertEquals(0, run.exit, run.output)
                assertEquals(listOf("", "/d"), asked.filter { it.verb == "hydration.list" }.map { it.path })
                assertEquals(listOf("/a.bin", "/d/b.bin"), asked.filter { it.verb == "hydration.hydrate" }.map { it.path }.sortedBy { it })
                assertTrue("the cache keeps them until it needs the room" in run.output, run.output)
            }
        }

    @Test
    fun `a folder the listings name twice is listed and hydrated once`() =
        withMountFixture { f ->
            val listings = mapOf("/d" to listOf(folderEntry("/d/s"), folderEntry("/d/s")), "/d/s" to listOf(fileEntry("/d/s/b.bin")))
            f.withStandIn(
                mapOf(
                    "hydration.stat" to statReplies(mapOf("/d" to folderEntry("/d"))),
                    "hydration.list" to { prefix -> """{"ok":true,"entries":[${listings[prefix].orEmpty().joinToString(",")}],"complete":true}""" },
                    "hydration.hydrate" to okReply,
                ),
            ) { asked ->
                assertEquals(0, f.run("get", "/d").exit)
                assertEquals(1, asked.count { it.verb == "hydration.list" && it.path == "/d/s" })
                assertEquals(1, asked.count { it.verb == "hydration.hydrate" })
            }
        }

    @Test
    fun `a folder whose listing is not complete yet says so and exits 1`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf(
                    "hydration.stat" to statReplies(mapOf("/d" to folderEntry("/d"))),
                    "hydration.list" to { _ -> """{"ok":true,"entries":[${fileEntry("/d/a.bin")}],"complete":false}""" },
                    "hydration.hydrate" to okReply,
                ),
            ) { _ ->
                val run = f.run("get", "/d")
                assertEquals(1, run.exit, run.output)
                assertTrue("is not complete yet" in run.output, run.output)
                assertTrue("Fetched 1 of the 1 file(s) listed so far under /d" in run.output, run.output)
            }
        }

    @Test
    fun `get of a folder on a mount profile hydrates --concurrency files at a time`() =
        withMountFixture { f ->
            val inFlight = java.util.concurrent.atomic.AtomicInteger()
            val most = java.util.concurrent.atomic.AtomicInteger()
            val bothIn = java.util.concurrent.CountDownLatch(2)
            f.withStandIn(
                mapOf(
                    "hydration.stat" to statReplies(mapOf("/d" to folderEntry("/d"))),
                    "hydration.list" to { _ -> """{"ok":true,"entries":[${fileEntry("/d/a.bin")},${fileEntry("/d/b.bin")}],"complete":true}""" },
                    "hydration.hydrate" to { _ ->
                        most.accumulateAndGet(inFlight.incrementAndGet(), ::maxOf)
                        bothIn.countDown()
                        // Both requests are in flight at once only when the CLI sends them side by side.
                        bothIn.await(5, java.util.concurrent.TimeUnit.SECONDS)
                        inFlight.decrementAndGet()
                        """{"ok":true}"""
                    },
                ),
            ) { _ ->
                val run = f.run("get", "/d", "--concurrency", "2")
                assertEquals(0, run.exit, run.output)
                assertEquals(2, most.get(), "--concurrency 2 sends two hydrations side by side")
            }
        }

    @Test
    fun `get of a file the cache holds already says it is local`() =
        withMountFixture { f ->
            val local = """{"path":"/d/f.bin","size":5,"mtime_ms":1,"folder":false,"hydrated":true}"""
            f.withStandIn(mapOf("hydration.stat" to statReplies(mapOf("/d/f.bin" to local)), "hydration.hydrate" to okReply)) { _ ->
                val run = f.run("get", "/d/f.bin")
                assertEquals(0, run.exit, run.output)
                assertTrue("Already local: /d/f.bin" in run.output, run.output)
                assertFalse("Downloaded" in run.output, run.output)
            }
        }

    @Test
    fun `an unknown path is asked again after the folders above it are listed root down`() =
        withMountFixture { f ->
            val listed = java.util.concurrent.atomic.AtomicBoolean(false)
            f.withStandIn(
                mapOf(
                    "hydration.stat" to { path -> if (listed.get() && path == "/d/s/f.bin") """{"ok":true,"entry":${fileEntry("/d/s/f.bin")}}""" else """{"ok":false,"error":"unknown_path"}""" },
                    "hydration.list" to { prefix -> """{"ok":true,"entries":[],"complete":true}""".also { if (prefix == "/d/s") listed.set(true) } },
                    "hydration.hydrate" to okReply,
                ),
            ) { asked ->
                val run = f.run("get", "/d/s/f.bin")
                assertEquals(0, run.exit, run.output)
                assertEquals(listOf("", "/d", "/d/s"), asked.filter { it.verb == "hydration.list" }.map { it.path })
                assertEquals(2, asked.count { it.verb == "hydration.stat" }, "one retry, not a loop")
            }
        }

    @Test
    fun `a locked daemon, a paused daemon, an excluded file and a busy hydrate are each said and touch nothing`() =
        withMountFixture { f ->
            val entries = mapOf("/d/f.bin" to fileEntry("/d/f.bin"), "/d/x.tmp" to fileEntry("/d/x.tmp", excluded = true))
            val hydrate = java.util.concurrent.atomic.AtomicReference("""{"ok":false,"error":"paused"}""")
            f.withStandIn(
                mapOf(
                    "hydration.stat" to { path -> if (path == "/locked.bin") """{"ok":false,"error":"vault_locked"}""" else statReplies(entries)(path) },
                    "hydration.hydrate" to { _ -> hydrate.get() },
                ),
            ) { asked ->
                val locked = f.run("get", "/locked.bin")
                assertEquals(1, locked.exit, locked.output)
                assertTrue("is locked" in locked.output, locked.output)
                val paused = f.run("get", "/d/f.bin")
                assertEquals(75, paused.exit, paused.output)
                assertTrue("is paused" in paused.output, paused.output)
                hydrate.set("""{"ok":false,"error":"busy"}""")
                val busy = f.run("get", "/d/f.bin")
                assertEquals(75, busy.exit, busy.output)
                assertTrue("is being moved or written" in busy.output, busy.output)
                val excluded = f.run("get", "/d/x.tmp")
                assertEquals(1, excluded.exit, excluded.output)
                assertTrue("get: skipped excluded item: /d/x.tmp" in excluded.output, excluded.output)
                assertTrue(asked.none { it.verb == "hydration.hydrate" && it.path == "/d/x.tmp" })
            }
        }

    @Test
    fun `get through a daemon that refuses the owner token downloads nothing`() =
        withMountFixture { f ->
            f.withStandIn(
                mapOf("hydration.stat" to statReplies(mapOf("/d/f.bin" to fileEntry("/d/f.bin"))), "hydration.hydrate" to okReply),
                afterIssue = { Files.writeString(IpcAuth.tokenFile(f.profileDir, IpcAuth.Scope.FULL), "0".repeat(64)) },
            ) { asked ->
                val run = f.run("get", "/d/f.bin")
                assertEquals(1, run.exit, run.output)
                assertTrue("refused the connection" in run.output && "nothing was downloaded" in run.output, run.output)
                assertTrue(asked.none { it.verb == "hydration.hydrate" })
            }
        }

    // ── a real daemon ────────────────────────────────────────────────────────────────
    @Test
    fun `get and free on a mount profile go through the running daemon`() =
        withMountFixture { f ->
            Files.write(f.remote.resolve("a.bin"), BYTES)
            val daemon = f.startRealDaemon()
            try {
                val get = f.run("get", "/a.bin")
                assertEquals(0, get.exit, get.output)
                assertTrue("\"hydrated\":true" in f.statOf("/a.bin"), f.statOf("/a.bin"))
                val free = f.run("free", "/a.bin")
                assertEquals(0, free.exit, free.output)
                assertTrue("\"hydrated\":false" in f.statOf("/a.bin"), f.statOf("/a.bin"))
            } finally {
                f.stopDaemon()
                daemon.destroyForcibly()
                daemon.waitFor(10, TimeUnit.SECONDS)
            }
        }

    @Test
    fun `get on a mount profile with no daemon starts it and hydrates through it`() =
        withMountFixture { f ->
            Files.write(f.remote.resolve("a.bin"), BYTES)
            try {
                val get = f.run("get", "/a.bin")
                assertEquals(0, get.exit, get.output)
                assertTrue("starting it" in get.output, get.output)
                assertTrue("\"hydrated\":true" in f.statOf("/a.bin"), f.statOf("/a.bin"))
            } finally {
                f.stopDaemon()
            }
        }

    private companion object {
        val BYTES = ByteArray(4096) { (it % 251).toByte() }
    }
}
