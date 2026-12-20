package org.krost.unidrive.internxt

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.VersionRestoreOutcome
import org.krost.unidrive.testing.served
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * #850 on the Internxt fake ([FakeMoveDrive]): the `keep_overwritten` archives `<stem>.unidrive-prev-<stamp>[-N].<type>` of a
 * file are its versions. Only the exact stamp shape counts; a user's file with another suffix after `.unidrive-prev-` is
 * never listed, restored or pruned.
 */
class InternxtVersionsTest {
    private fun file(
        uuid: String,
        name: String,
        type: String? = "docx",
    ) = FakeMoveItem(uuid = uuid, name = name, parent = "root", isFolder = false, type = type)

    private fun drive() =
        FakeMoveDrive(
            listOf(
                file("cur", "report"),
                file("v1", "report.unidrive-prev-2026-12-01T10-00-00"),
                file("v2", "report.unidrive-prev-2026-12-02T10-00-00"),
                file("v2b", "report.unidrive-prev-2026-12-02T10-00-00-2"),
                // Not versions: a user's suffix, a stamp that is no time, a counter of 1, another stem, another type.
                file("u1", "report.unidrive-prev-old-copy"),
                file("u2", "report.unidrive-prev-2026-13-01T10-00-00"),
                file("u3", "report.unidrive-prev-2026-12-01T10-00-00-1"),
                file("u4", "summary.unidrive-prev-2026-12-01T10-00-00"),
                file("u5", "report.unidrive-prev-2026-12-01T10-00-00", type = "pdf"),
                file("u6", "report.unidrive-prev-2026-12-01T10-00-00-backup"),
                file("u7", "report.unidrive-prev-2026-12-01T10-00-00-02"),
                file("u8", "report.unidrive-prev-2026-12-01T10-00-00", type = null),
            ),
        )

    private fun provider(drive: FakeMoveDrive) = internxtProviderOn(drive.engine).also { it.versionsClock = { Instant.parse("2026-12-20T08:30:00Z") } }

    @Test
    fun `the exact stamp archives are the versions, newest first, after the current file`() =
        runBlocking<Unit> {
            val provider = provider(drive())
            assertTrue(Capability.RemoteVersions in provider.capabilities())
            assertTrue(Capability.RemoteVersionsPrune in provider.capabilities())
            val versions = provider.listVersions("/report.docx").served()
            assertEquals(listOf("cur", "v2b", "v2", "v1"), versions.map { it.id })
            assertEquals(listOf(true, false, false, false), versions.map { it.current })
            assertNull(versions[0].archived)
            assertEquals(Instant.parse("2026-12-02T10:00:00Z"), versions[2].archived)
        }

    @Test
    fun `a restore sets the current file aside under a fresh stamp and renames the version to the file's name`() =
        runBlocking<Unit> {
            val drive = drive()
            val provider = provider(drive)
            assertEquals(VersionRestoreOutcome.Restored("/report.docx"), provider.restoreVersion("/report.docx", "v1").served())
            assertEquals("/report.docx", drive.pathOf("v1"))
            assertEquals("/report.unidrive-prev-2026-12-20T08-30-00.docx", drive.pathOf("cur"))
            assertEquals(listOf("rename cur -> report.unidrive-prev-2026-12-20T08-30-00.docx", "rename v1 -> report.docx"), drive.legs.toList())
            val after = provider.listVersions("/report.docx").served()
            assertEquals("v1", after.first { it.current }.id)
            assertTrue(after.any { it.id == "cur" && !it.current }, "the content it held is a version now")
        }

    @Test
    fun `restoring the current file or a user file changes nothing`() =
        runBlocking<Unit> {
            val drive = drive()
            val provider = provider(drive)
            assertEquals(VersionRestoreOutcome.AlreadyCurrent, provider.restoreVersion("/report.docx", "cur").served())
            for (id in listOf("u1", "u2", "u3", "u4", "u5", "u6", "u7", "u8", "nope")) {
                assertEquals(VersionRestoreOutcome.NotAVersion, provider.restoreVersion("/report.docx", id).served(), id)
            }
            assertEquals(emptyList(), drive.legs.toList(), "no rename was sent")
        }

    @Test
    fun `a failed rename of the version puts the current file back under its name`() =
        runBlocking<Unit> {
            val drive = drive()
            drive.failNext["rename v1"] = 409
            val provider = provider(drive)
            runCatching { provider.restoreVersion("/report.docx", "v1") }
            assertEquals("/report.docx", drive.pathOf("cur"), "the file keeps its name")
            assertEquals("/report.unidrive-prev-2026-12-01T10-00-00.docx", drive.pathOf("v1"))
        }

    @Test
    fun `prune moves only listed archives to the trash and skips what is no longer one`() =
        runBlocking<Unit> {
            val drive = drive()
            val provider = provider(drive)
            val versions = provider.listVersions("/report.docx").served()
            val chosen = versions.filter { it.id in setOf("v1", "v2") } + versions.first().copy(id = "u1")
            val outcome = provider.pruneVersions("/report.docx", chosen).served()
            assertEquals(listOf("v2", "v1"), outcome.trashed.map { it.id }, "newest first, as listed")
            assertEquals(listOf("u1"), outcome.skipped.map { it.id })
            assertEquals(setOf("v1", "v2"), drive.trashed.toSet())
            assertTrue(drive.items.containsKey("u1"), "the user's file stays")
        }
}
