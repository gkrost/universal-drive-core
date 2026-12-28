package org.krost.unidrive.cli

import org.junit.Assume.assumeTrue
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * The shipped systemd user units under dist/. Install and uninstall run against a throwaway HOME with a
 * fake `systemctl` first on PATH, so the real user manager is never touched.
 */
class SystemdUnitsTest {
    private lateinit var dir: Path
    private lateinit var home: Path

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("systemd-units")
        home = Files.createDirectories(dir.resolve("home"))
    }

    @AfterTest
    fun tearDown() {
        if (::dir.isInitialized) dir.toFile().deleteRecursively()
    }

    private fun distDir(): Path {
        var d: Path? = Path.of(System.getProperty("user.dir")).toAbsolutePath()
        while (d != null) {
            if (Files.exists(d.resolve("dist/install.sh"))) return d.resolve("dist")
            d = d.parent
        }
        error("dist/install.sh not found above ${System.getProperty("user.dir")}")
    }

    private fun unit(name: String): String = Files.readString(distDir().resolve(name))

    private fun directives(text: String): List<String> =
        text.lines().map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") }

    @Test
    fun profile_template_runs_autostart_for_the_instance_and_treats_sigterm_as_a_clean_stop() {
        val d = directives(unit("universal-drive@.service"))
        assertTrue("ExecStart=%h/.local/bin/unidrive -p %i autostart" in d)
        assertTrue(d.any { it.startsWith("SuccessExitStatus=") && "143" in it })
        assertTrue("NoNewPrivileges=yes" in d)
    }

    @Test
    fun single_unit_keeps_running_autostart_for_the_default_profile() {
        val d = directives(unit("universal-drive.service"))
        assertTrue("ExecStart=%h/.local/bin/unidrive autostart" in d)
        assertTrue(d.any { it.startsWith("SuccessExitStatus=") && "143" in it })
    }

    @Test
    fun mount_template_clears_a_dead_mount_around_the_run_and_keeps_privileges_for_fusermount() {
        val d = directives(unit("universal-drive-mount@.service"))
        // Only a DEAD endpoint is cleared before the start: test -e fails for ENOTCONN, and a live mount
        // started by hand at the same directory is left alone. After a stop the endpoint is ours, so the
        // ExecStopPost unmount stays broad. systemd expands ${UNIDRIVE_MOUNTPOINT} before sh parses the
        // script (brace form: one word, safe for paths with spaces).
        assertTrue(
            "ExecStartPre=-/bin/sh -c 'test -e \"\${UNIDRIVE_MOUNTPOINT}\" || /usr/bin/fusermount3 -uz \"\${UNIDRIVE_MOUNTPOINT}\"'" in d,
            "the start guard clears only a dead endpoint: $d",
        )
        assertTrue("ExecStopPost=-/usr/bin/fusermount3 -uz \${UNIDRIVE_MOUNTPOINT}" in d, "after a stop the endpoint is ours: $d")
        assertTrue("ExecStart=%h/.local/bin/unidrive -p %i mount \${UNIDRIVE_MOUNTPOINT}" in d)
        assertTrue("SuccessExitStatus=78 143" in d, "a permanent refusal (78) must not restart-loop: $d")
        // The setuid fusermount3 is blocked by NoNewPrivileges, and a private mount namespace hides the mount.
        val sandboxing = listOf("NoNewPrivileges", "RestrictSUIDSGID", "ProtectSystem", "ProtectHome", "PrivateTmp", "PrivateMounts")
        assertFalse(d.any { line -> sandboxing.any { line.startsWith("$it=") } }, "mount unit must not sandbox: $d")
    }

    @Test
    fun every_unit_bounds_its_restart_loop_and_keeps_a_refusal_a_clean_stop() {
        for (name in listOf("universal-drive.service", "universal-drive@.service", "universal-drive-mount@.service")) {
            val d = directives(unit(name))
            // Without a start limit the default is 5 starts in 10 s, which a 30 s RestartSec can never
            // reach: a failing start restarted at a fixed interval for ever. Five per hour, the delay
            // growing from RestartSec up to the cap (systemd 254+), keeps a crash loop bounded.
            assertTrue("StartLimitIntervalSec=1h" in d, "$name start-limit interval: $d")
            assertTrue("StartLimitBurst=5" in d, "$name start-limit burst: $d")
            assertTrue(d.any { it.startsWith("RestartSteps=") }, "$name restart backoff steps: $d")
            assertTrue(d.any { it.startsWith("RestartMaxDelaySec=") }, "$name restart backoff cap: $d")
            // 78: a permanent refusal (mode, missing vault passphrase, provider-refused credentials)
            // must leave the unit cleanly inactive, not restart-loop.
            assertTrue("SuccessExitStatus=78 143" in d, "$name treats 78 as a clean stop: $d")
        }
    }

    @Test
    fun mount_startpre_guard_is_valid_shell() {
        assumeTrue("embedded sh script: sh -n only exists on Linux", System.getProperty("os.name").lowercase().contains("linux"))
        val line = directives(unit("universal-drive-mount@.service")).first { it.startsWith("ExecStartPre=") }
        val script = line.substringAfter("sh -c '").substringBeforeLast("'")
        val guard = dir.resolve("startpre-guard.sh")
        Files.writeString(guard, script)
        val p = ProcessBuilder("sh", "-n", guard.toString()).redirectErrorStream(true).start()
        val out = p.inputStream.readAllBytes().decodeToString()
        assertTrue(p.waitFor(30, TimeUnit.SECONDS), "sh -n did not finish")
        assertEquals(0, p.exitValue(), "the embedded script parses: $out")
    }

    @Test
    fun the_mount_template_pulls_in_and_follows_the_profile_unit_by_its_current_name() {
        val d = directives(unit("universal-drive-mount@.service"))
        assertTrue("After=universal-drive@%i.service network-online.target" in d, "$d")
        assertTrue("Wants=universal-drive@%i.service network-online.target" in d, "$d")
    }

    @Test
    fun the_units_name_no_old_unit_and_declare_no_alias() {
        // The old names are gone: a unit file must not bring one back.
        for (name in currentNames) {
            val d = directives(unit(name))
            assertFalse(d.any { it.startsWith("Alias=") }, "$name: $d")
            assertFalse(d.any { Regex("""unidrive(-mount)?@?[^ ]*\.service""").containsMatchIn(it) }, "$name names an old unit: $d")
        }
    }

    @Test
    fun install_creates_the_units_and_no_old_name_and_uninstall_removes_them() {
        assumeTrue("install.sh: Linux only", isLinux())
        installFakeSystemctl()
        run("install.sh", fakeJar().toString())
        currentNames.forEach {
            assertTrue(Files.isRegularFile(unitDir().resolve(it), LinkOption.NOFOLLOW_LINKS), "$it installed")
        }
        oldToCurrent.keys.forEach {
            assertFalse(Files.exists(aliasDir().resolve(it), LinkOption.NOFOLLOW_LINKS), "no $it alias")
            assertFalse(Files.exists(unitDir().resolve(it), LinkOption.NOFOLLOW_LINKS), "no $it in the config dir")
        }

        run("uninstall.sh")
        currentNames.forEach {
            assertFalse(Files.exists(unitDir().resolve(it), LinkOption.NOFOLLOW_LINKS), "$it removed")
        }
    }

    @Test
    fun an_upgrade_removes_the_aliases_an_older_install_left_and_keeps_a_link_of_the_users_own() {
        assumeTrue("install.sh: Linux only", isLinux())
        installFakeSystemctl()
        olderAliases()
        // Not an alias of an install: the user's own link under an old name, pointing somewhere else.
        val own = Files.writeString(dir.resolve("own.service"), "[Service]\n")
        val ownLink = aliasDir().resolve("unidrive.service")
        Files.delete(ownLink)
        Files.createSymbolicLink(ownLink, own)

        val out = run("install.sh", fakeJar().toString())

        for (old in oldToCurrent.keys - "unidrive.service") {
            assertFalse(Files.exists(aliasDir().resolve(old), LinkOption.NOFOLLOW_LINKS), "$old removed")
            assertTrue("removed the old name ${aliasDir().resolve(old)}" in out, out)
        }
        assertEquals(own, Files.readSymbolicLink(ownLink), "the user's own link stays")
    }

    @Test
    fun uninstall_removes_the_aliases_and_unit_files_an_older_install_left() {
        assumeTrue("uninstall.sh: Linux only", isLinux())
        installFakeSystemctl()
        olderAliases()
        for (old in oldToCurrent.keys) Files.writeString(unitDir().resolve(old), "[Service]\n")

        run("uninstall.sh")

        oldToCurrent.keys.forEach {
            assertFalse(Files.exists(unitDir().resolve(it), LinkOption.NOFOLLOW_LINKS), "$it removed from the config dir")
            assertFalse(Files.exists(aliasDir().resolve(it), LinkOption.NOFOLLOW_LINKS), "$it removed from the alias dir")
        }
    }

    @Test
    fun an_upgrade_moves_the_enablement_links_to_the_current_names_and_leaves_other_units_alone() {
        assumeTrue("install.sh: Linux only", isLinux())
        installFakeSystemctl()
        // The layout of an install before the rename, enabled with `systemctl --user enable`, plus a unit of the
        // user's own whose name starts the same way.
        val wants = Files.createDirectories(unitDir().resolve("default.target.wants"))
        for (old in oldToCurrent.keys + "unidrive-mount.service") Files.writeString(unitDir().resolve(old), "[Service]\n")
        val oldLinks =
            mapOf(
                "unidrive.service" to "unidrive.service",
                "unidrive@work.service" to "unidrive@.service",
                "unidrive-mount@work.service" to "unidrive-mount@.service",
                "unidrive-mount.service" to "unidrive-mount.service",
            )
        oldLinks.forEach { (link, target) -> Files.createSymbolicLink(wants.resolve(link), unitDir().resolve(target)) }

        run("install.sh", fakeJar().toString())
        val moved =
            mapOf(
                "universal-drive.service" to "universal-drive.service",
                "universal-drive@work.service" to "universal-drive@.service",
                "universal-drive-mount@work.service" to "universal-drive-mount@.service",
            )
        moved.forEach { (link, target) ->
            assertEquals(unitDir().resolve(target), Files.readSymbolicLink(wants.resolve(link)), "$link moved")
        }
        for (link in oldLinks.keys - "unidrive-mount.service") {
            assertFalse(Files.exists(wants.resolve(link), LinkOption.NOFOLLOW_LINKS), "$link gone")
        }
        assertEquals(unitDir().resolve("unidrive-mount.service"), Files.readSymbolicLink(wants.resolve("unidrive-mount.service")))
        assertTrue(Files.isRegularFile(unitDir().resolve("unidrive-mount.service")), "the user's own unit stays")

        run("uninstall.sh")
        (moved.keys + oldLinks.keys - "unidrive-mount.service").forEach {
            assertFalse(Files.exists(wants.resolve(it), LinkOption.NOFOLLOW_LINKS), "$it removed")
        }
    }

    @Test
    fun an_upgrade_moves_the_dropins_of_the_old_names_unless_the_current_name_has_some_and_leaves_other_units_alone() {
        assumeTrue("install.sh: Linux only", isLinux())
        installFakeSystemctl()
        fun dropin(unit: String, file: String) {
            Files.writeString(Files.createDirectories(unitDir().resolve("$unit.d")).resolve(file), "[Service]\n")
        }
        dropin("unidrive@.service", "10-a.conf")
        dropin("unidrive@work.service", "20-b.conf")
        dropin("unidrive.service", "30-c.conf")
        dropin("unidrive-mount@.service", "40-old.conf")
        dropin("universal-drive-mount@.service", "40-new.conf")
        dropin("unidrive-backup.service", "50-own.conf")

        val out = run("install.sh", fakeJar().toString())

        for ((unit, file) in listOf("universal-drive@.service" to "10-a.conf", "universal-drive@work.service" to "20-b.conf", "universal-drive.service" to "30-c.conf")) {
            assertTrue(Files.isRegularFile(unitDir().resolve("$unit.d/$file")), "$unit.d/$file moved")
        }
        for (old in listOf("unidrive@.service.d", "unidrive@work.service.d", "unidrive.service.d")) {
            assertFalse(Files.exists(unitDir().resolve(old)), "$old gone")
        }
        assertTrue("moved drop-in unidrive@.service.d to universal-drive@.service.d" in out, out)
        // The current name had a directory already: both stay and the install says so.
        assertTrue(Files.isRegularFile(unitDir().resolve("unidrive-mount@.service.d/40-old.conf")), "the old directory stays")
        assertTrue(Files.isRegularFile(unitDir().resolve("universal-drive-mount@.service.d/40-new.conf")), "the new one is as it was")
        assertFalse(Files.exists(unitDir().resolve("universal-drive-mount@.service.d/40-old.conf")), "nothing merged")
        assertTrue("universal-drive-mount@.service.d exists; left unidrive-mount@.service.d where it is" in out, out)
        // A unit of the user's own is not a shipped one.
        assertTrue(Files.isRegularFile(unitDir().resolve("unidrive-backup.service.d/50-own.conf")), "the user's own drop-in stays")
        assertFalse(Files.exists(unitDir().resolve("universal-drive-backup.service.d")))
    }

    private val currentNames = listOf("universal-drive.service", "universal-drive@.service", "universal-drive-mount@.service")
    private val oldToCurrent =
        mapOf(
            "unidrive.service" to "universal-drive.service",
            "unidrive@.service" to "universal-drive@.service",
            "unidrive-mount@.service" to "universal-drive-mount@.service",
        )

    private fun isLinux() = System.getProperty("os.name").lowercase().contains("linux")

    private fun unitDir(): Path = home.resolve(".config/systemd/user")

    private fun aliasDir(): Path = home.resolve(".local/share/systemd/user")

    /** The alias symlinks an install made between the rename and their removal. */
    private fun olderAliases() {
        Files.createDirectories(unitDir())
        Files.createDirectories(aliasDir())
        oldToCurrent.forEach { (old, current) ->
            Files.createSymbolicLink(aliasDir().resolve(old), unitDir().resolve(current))
        }
    }

    private fun installFakeSystemctl() {
        val fake = Files.createDirectories(dir.resolve("bin")).resolve("systemctl")
        Files.writeString(fake, "#!/bin/sh\nexit 0\n")
        fake.toFile().setExecutable(true)
    }

    private fun fakeJar(): Path = dir.resolve("unidrive-1.jar").also { Files.writeString(it, "jar") }

    private fun run(script: String, vararg args: String): String {
        val pb = ProcessBuilder(listOf("bash", distDir().resolve(script).toString()) + args).redirectErrorStream(true)
        pb.environment()["HOME"] = home.toString()
        pb.environment()["PATH"] = "${dir.resolve("bin")}:/usr/bin:/bin"
        val p = pb.start()
        val out = p.inputStream.readAllBytes().decodeToString()
        assertTrue(p.waitFor(60, TimeUnit.SECONDS), "$script timed out")
        assertEquals(0, p.exitValue(), out)
        return out
    }
}
