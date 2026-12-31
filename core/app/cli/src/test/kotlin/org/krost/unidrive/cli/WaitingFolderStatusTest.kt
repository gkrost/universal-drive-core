package org.krost.unidrive.cli

import org.krost.unidrive.sync.ProfileInfo
import org.krost.unidrive.sync.ProfileMode
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1835: a folder that waits is not synced until the user acts, so `status --pending` names it and says why. */
class WaitingFolderStatusTest {
    private fun textOf(
        mode: ProfileMode,
        stored: String,
    ): List<String> {
        val dir = TestScratch.directory("waiting-folder-status")
        val db = StateDatabase(dir.resolve("state.db")).also { it.initialize() }
        try {
            db.setSyncState("waiting_folders", stored)
            return waitingText(ProfileInfo("lo", "localfs", dir, null, mode), db, 0)
        } finally {
            db.close()
        }
    }

    @Test
    fun `status names the folder, the one that stands for it, and what to do`() {
        assertEquals(
            listOf("Folders that wait and are not synced: 1", "  Pictures (Bilder is the cloud's Pictures on this computer; move its files there, or give it another name)"),
            textOf(ProfileMode.MIRROR, "Pictures\tBilder"),
        )
    }

    @Test
    fun `nothing is said when no folder waits, or for a mount`() {
        assertEquals(emptyList(), textOf(ProfileMode.MIRROR, ""))
        assertEquals(emptyList(), textOf(ProfileMode.MOUNT, "Pictures\tBilder"))
    }
}
