package org.krost.unidrive.hydration

import org.krost.unidrive.engine.EngineCoreHost
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.name
import kotlin.io.path.readText
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * #265 E3: [testHost] and [testSyncEngine] in TestHosts.kt are the only places this suite builds a SyncEngine. E4 runs
 * the suite on the core host by changing the factory alone, which proves nothing for a test that builds its own engine.
 * A bare EngineCoreHost stays allowed (MountCoreHostOperationsTest builds one on purpose, #265 E2).
 * Gradle runs tests from the module folder, so the sources are at `src/test/kotlin`.
 */
class TestHostsGuardTest {
    @Test
    fun `no test builds a SyncEngine outside TestHosts`() {
        val sources = Path.of("src", "test", "kotlin")
        assertTrue(Files.isDirectory(sources), "the test sources are not under ${sources.toAbsolutePath()}")
        val construction = Regex("""\bSyncEngine\(""")
        val offenders =
            Files.walk(sources).use { paths ->
                paths
                    .filter { it.name.endsWith(".kt") && it.name != "TestHosts.kt" }
                    .filter { construction.containsMatchIn(it.readText()) }
                    .map { sources.relativize(it).toString() }
                    .sorted()
                    .toList()
            }
        assertEquals(emptyList(), offenders, "build the host through testHost or testSyncEngine (TestHosts.kt)")
    }

    /** Without this the second run of the suite (testOnCoreHost) could build a SyncEngine and prove nothing. */
    @Test
    fun `testHost builds the host this run names`() {
        val base = TestScratch.directory("test-hosts")
        val db = StateDatabase(base.resolve("state.db")).also { it.initialize() }
        try {
            val host = testHost(FakeCloudProvider(), db, syncRoot = base, cacheRoot = base.resolve("cache"))
            when (val named = System.getProperty("unidrive.test.host")) {
                "core" -> assertIs<EngineCoreHost>(host)
                "engine", null -> assertIs<SyncEngine>(host)
                else -> fail("unidrive.test.host=$named names no host")
            }
        } finally {
            db.close()
        }
    }
}
