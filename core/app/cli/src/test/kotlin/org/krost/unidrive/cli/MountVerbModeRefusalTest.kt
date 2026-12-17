package org.krost.unidrive.cli

import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * `pin`, `unpin`, `get` and `free` serve both modes: on a mount profile through its daemon (#1450, [MountGetFreeTest],
 * [MountPinUnpinTest]). A profile without a mode is refused by all four with the mode gate (exit 78, nothing touched),
 * after the checks on the options.
 *
 * The CLI runs as a subprocess, as in [SweepCommandTest]: the gate ends in `System.exit`.
 */
class MountVerbModeRefusalTest {
    private class Run(val exit: Int, val output: String)

    /** A localfs profile named [NAME] with an empty sync root, as a mount profile leaves it. */
    private class Profile(
        val configDir: Path,
        val profileDir: Path,
        val syncRoot: Path,
        val remote: Path,
    ) {
        val file: Path get() = syncRoot.resolve(FILE)

        /** What `unidrive -p <profile> <args>` printed (stdout and stderr together) and exited with. */
        fun run(vararg args: String): Run {
            val process =
                ProcessBuilder(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    // The CLI's shared log file goes under the scratch dir, not into the developer's.
                    "-Duser.home=${Files.createDirectories(configDir.resolve("home"))}",
                    "-jar", System.getProperty("unidrive.runtime.test.jar"),
                    "-c", configDir.toString(), "-p", NAME, *args,
                ).redirectErrorStream(true).start()
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "`unidrive ${args.joinToString(" ")}` must terminate")
            return Run(process.exitValue(), process.inputStream.bufferedReader().readText())
        }

        fun <T> withDb(block: (StateDatabase) -> T): T {
            val db = StateDatabase(profileDir.resolve("state.db"))
            db.initialize()
            return try {
                block(db)
            } finally {
                db.close()
            }
        }
    }

    private fun withProfile(
        mode: String? = "mount",
        rootPath: Boolean = true,
        body: (Profile) -> Unit,
    ) {
        val configDir = TestScratch.directory("mount-verbs")
        try {
            val profileDir = Files.createDirectories(configDir.resolve(NAME))
            val remote = Files.createDirectories(configDir.resolve("remote"))
            val syncRoot = Files.createDirectories(profileDir.resolve("sync-root"))
            val modeLine = if (mode == null) "" else "mode = \"$mode\"\n"
            val rootLine = if (rootPath) "root_path = '${remote.toString().replace('\\', '/')}'\n" else ""
            Files.writeString(
                configDir.resolve("config.toml"),
                """
                [providers.$NAME]
                type = "localfs"
                ${modeLine}sync_root = '${syncRoot.toString().replace('\\', '/')}'
                $rootLine""".trimIndent() + "\n",
            )
            body(Profile(configDir, profileDir, syncRoot, remote))
        } finally {
            configDir.toFile().deleteRecursively()
        }
    }

    private fun row(
        hydrated: Boolean,
        localSize: Long? = null,
        localMtime: Long? = null,
    ) = SyncEntry(
        path = "/$FILE",
        remoteId = "/$FILE",
        remoteHash = null,
        remoteSize = BYTES.size.toLong(),
        remoteModified = Instant.parse("2026-04-18T12:00:00Z"),
        localMtime = localMtime,
        localSize = localSize,
        isFolder = false,
        isPinned = false,
        isHydrated = hydrated,
        lastSynced = Instant.parse("2026-04-18T12:00:00Z"),
    )

    @Test
    fun `a bad option is refused with the usage error before the mode gate on a mount profile`() =
        withProfile { p ->
            val concurrency = p.run("get", "/$FILE", "--concurrency", "0")
            assertEquals(2, concurrency.exit, concurrency.output)
            assertTrue("--concurrency must be > 0" in concurrency.output, concurrency.output)
            val delay = p.run("get", "/$FILE", "--delay-ms", "-1")
            assertEquals(2, delay.exit, delay.output)
            assertTrue("--delay-ms must be >= 0" in delay.output, delay.output)
            for (verb in listOf("pin", "unpin")) {
                val empty = p.run(verb, "")
                assertEquals(2, empty.exit, empty.output)
                assertTrue("glob pattern must not be empty" in empty.output, empty.output)
            }
        }

    @Test
    fun `get, free, pin and unpin refuse a profile without a mode with the modeless message`() =
        withProfile(mode = null) { p ->
            p.withDb { it.upsertEntry(row(hydrated = true)) }
            val runs = listOf("free" to "/$FILE", "get" to "/$FILE", "pin" to RULE, "unpin" to RULE)
            for ((verb, arg) in runs) {
                val run = p.run(verb, arg)
                assertEquals(MODE_REFUSAL_EXIT, run.exit, run.output)
                assertTrue("Error: profile '$NAME' has no mode." in run.output, run.output)
                assertTrue("Refusing '$verb' before anything was touched" in run.output, run.output)
            }
            val bare = p.run("pin") // #1548: the listing without a pattern is refused like the verb with one
            assertEquals(MODE_REFUSAL_EXIT, bare.exit, bare.output)
            assertTrue("Error: profile '$NAME' has no mode." in bare.output, bare.output)
        }

    @Test
    fun `pin and unpin on a mirror profile still add and remove the rule`() =
        withProfile(mode = "mirror") { p ->
            val pin = p.run("pin", RULE)
            assertEquals(0, pin.exit, pin.output)
            assertEquals(listOf(RULE to true), p.withDb { it.getPinRules() })
            val unpin = p.run("unpin", RULE)
            assertEquals(0, unpin.exit, unpin.output)
            assertTrue(p.withDb { it.getPinRules() }.isEmpty(), unpin.output)
        }

    @Test
    fun `pin without a pattern is refused on a mirror profile with the mode gate`() =
        withProfile(mode = "mirror") { p ->
            p.withDb { it.addPinRule(RULE, pinned = true) }
            val run = p.run("pin")
            assertEquals(MODE_REFUSAL_EXIT, run.exit, run.output)
            assertTrue("Error: profile '$NAME' is a mirror profile; 'pin' needs a mount profile." in run.output, run.output)
            assertTrue("Nothing was touched." in run.output, run.output)
            assertEquals(listOf(RULE to true), p.withDb { it.getPinRules() }, run.output)
        }

    private companion object {
        const val NAME = "mounted"
        const val FILE = "d/f.bin"
        const val RULE = "x/*"
        val BYTES = ByteArray(1000) { (it % 251).toByte() }
        val MODE_REFUSAL_EXIT = Main().MODE_REFUSAL_EXIT
    }
}
