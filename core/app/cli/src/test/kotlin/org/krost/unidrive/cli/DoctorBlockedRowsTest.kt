package org.krost.unidrive.cli

import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Path
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

// gkrost/universal-drive-core#1852: the doctor check for name-blocked rows that carry a cloud id, through runChecks.
class DoctorBlockedRowsTest {
    private lateinit var profileDir: Path
    private lateinit var syncRoot: Path

    // As DoctorCommandTest's setUp.
    @kotlin.test.BeforeTest
    fun setUp() {
        profileDir = TestScratch.directory("unidrive-doctor-blocked-profile")
        syncRoot = TestScratch.directory("unidrive-doctor-blocked-syncroot")
    }

    private fun seedDb(block: (StateDatabase) -> Unit) {
        val db = StateDatabase(profileDir.resolve("state.db"))
        try {
            db.initialize()
            block(db)
        } finally {
            db.close()
        }
    }

    private fun cloudRow(
        db: StateDatabase,
        path: String,
        remoteId: String,
    ) = db.upsertEntry(
        SyncEntry(
            path = path,
            remoteId = remoteId,
            remoteHash = null,
            remoteSize = 5L,
            remoteModified = Instant.parse("2026-05-18T04:15:00Z"),
            localMtime = null,
            localSize = null,
            isFolder = false,
            isPinned = false,
            isHydrated = false,
            lastSynced = Instant.parse("2026-05-17T08:00:00Z"),
        ),
    )

    private fun pendingRow(
        db: StateDatabase,
        path: String,
    ) = db.upsertEntry(
        SyncEntry(
            path = path,
            remoteId = null,
            remoteHash = null,
            remoteSize = 10,
            remoteModified = null,
            localMtime = 1L,
            localSize = 10,
            isFolder = false,
            isPinned = false,
            isHydrated = true,
            lastSynced = Instant.parse("2026-05-17T08:00:00Z"),
        ),
    )

    private fun blockedRowsCheck(full: Boolean = true): DoctorCommand.CheckResult {
        val checks = DoctorCommand().runChecks(profileDir, syncRoot, full, nowOverride = Instant.parse("2026-05-17T12:00:00Z"), mode = ProfileMode.MOUNT)
        return checks.firstOrNull { it.check == "blocked-rows-with-remote-id" } ?: error("expected check in $checks")
    }

    @Test
    fun `blocked-rows-with-remote-id WARNs on a name-blocked row with a cloud id and leaves strict-name and pending rows out`() {
        seedDb { db ->
            cloudRow(db, "/bad.txt", "cloud-bad")
            db.markNameBlocked("/bad.txt", "similar_name", "BAD.txt")
            cloudRow(db, "/strict.txt", "cloud-strict")
            db.markNameBlocked("/strict.txt", "name_incompatible: trailing_dot", null)
            cloudRow(db, "/lookalike.txt", "cloud-look")
            db.markNameBlocked("/lookalike.txt", "nameXincompatible: x", null)
            pendingRow(db, "/pending.txt")
            db.markNameBlocked("/pending.txt", "similar_name", "PENDING.txt")
        }

        val check = blockedRowsCheck()

        assertEquals(DoctorCommand.Severity.WARN, check.severity)
        assertTrue(check.summary.startsWith("2 row(s)"), check.summary)
        assertTrue(check.detail.any { "/bad.txt" in it && "similar_name" in it }, "${check.detail}")
        assertTrue(check.detail.any { "/lookalike.txt" in it }, "a reason that merely looks like a strict one is listed: ${check.detail}")
        assertFalse(check.detail.any { "/strict.txt" in it }, "strict-name row is excluded: ${check.detail}")
        assertFalse(check.detail.any { "/pending.txt" in it }, "local pending row is excluded: ${check.detail}")
    }

    @Test
    fun `blocked-rows-with-remote-id is OK when no row is blocked with a cloud id`() {
        seedDb { db -> cloudRow(db, "/ok.txt", "cloud-ok") }

        assertEquals(DoctorCommand.Severity.OK, blockedRowsCheck(full = false).severity)
    }
}
