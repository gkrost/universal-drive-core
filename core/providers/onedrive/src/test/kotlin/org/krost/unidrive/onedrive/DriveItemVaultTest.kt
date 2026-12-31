package org.krost.unidrive.onedrive

import org.krost.unidrive.onedrive.model.Deleted
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileDetails
import org.krost.unidrive.onedrive.model.FolderDetails
import org.krost.unidrive.onedrive.model.Removed
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * UD-315: unit tests for the `DriveItem.isPersonalVault` discriminator.
 *
 * The rule catches OneDrive's facet-less Personal Vault stub by its signature (no facets, size 0, a non-blank name),
 * whatever language the name is in.
 *
 * It must NOT false-positive on ordinary empty folders (which carry `folder != null`).
 */
class DriveItemVaultTest {
    @Test
    fun `no-facets zero-size stub matches the fallback rule`() {
        val vault =
            DriveItem(
                id = "vault-id",
                name = "SomeUnknownLocaleVault",
                reportedSize = 0,
                folder = null,
                file = null,
            )
        assertTrue(vault.isPersonalVault, "Zero-facet + size=0 stub must be detected as vault")
    }

    @Test
    fun `german locale name matches`() {
        val vault =
            DriveItem(
                id = "vault-de",
                name = "Persönlicher Tresor",
                reportedSize = 0,
                folder = null,
                file = null,
            )
        assertTrue(vault.isPersonalVault, "German 'Persönlicher Tresor' must match")
    }

    @Test
    fun `english locale name matches`() {
        val vault =
            DriveItem(
                id = "vault-en",
                name = "Personal Vault",
                reportedSize = 0,
                folder = null,
                file = null,
            )
        assertTrue(vault.isPersonalVault, "English 'Personal Vault' must match")
    }

    @Test
    fun `name match is case insensitive`() {
        val vault =
            DriveItem(
                id = "vault-mixed",
                name = "personal VAULT",
                reportedSize = 0,
                folder = null,
                file = null,
            )
        assertTrue(vault.isPersonalVault, "Case-insensitive name match expected")
    }

    @Test
    fun `romance and asian locales match`() {
        listOf(
            "Coffre-fort personnel",
            "Almacén personal",
            "Cassaforte personale",
            "Cofre Pessoal",
            "個人用 Vault",
            "个人保管库",
        ).forEach { localizedName ->
            val vault =
                DriveItem(
                    id = "vault-$localizedName",
                    name = localizedName,
                    reportedSize = 0,
                    folder = null,
                    file = null,
                )
            assertTrue(vault.isPersonalVault, "Locale name '$localizedName' must match")
        }
    }

    @Test
    fun `ordinary empty folder is NOT flagged as vault`() {
        val emptyFolder =
            DriveItem(
                id = "folder-id",
                name = "My Documents",
                reportedSize = 0,
                folder = FolderDetails(childCount = 0),
                file = null,
            )
        assertFalse(emptyFolder.isPersonalVault, "Empty folder with folder facet is not a vault")
    }

    @Test
    fun `zero-byte file is NOT flagged as vault`() {
        val emptyFile =
            DriveItem(
                id = "file-id",
                name = "empty.txt",
                reportedSize = 0,
                folder = null,
                file = FileDetails(mimeType = "text/plain"),
            )
        assertFalse(emptyFile.isPersonalVault, "Zero-byte file with file facet is not a vault")
    }

    @Test
    fun `nameless facet-less stub is NOT flagged`() {
        // Defensive: don't misclassify a genuinely broken Graph response with null name.
        val weird =
            DriveItem(
                id = "weird",
                name = null,
                reportedSize = 0,
                folder = null,
                file = null,
            )
        assertFalse(weird.isPersonalVault, "Null-name stub must not match — too broad")
    }

    @Test
    fun `blank-named facet-less stub is NOT flagged`() {
        val blank = DriveItem(id = "blank", name = "  ", reportedSize = 0)
        assertFalse(blank.isPersonalVault, "Blank-name stub must not match")
    }

    @Test
    fun `deletion tombstone with the vault fallback shape is NOT flagged`() {
        // A hard-deleted file's tombstone arrives facet-less with size 0 — the
        // exact fallback signature — and may still carry a name. The deletion
        // facet must short-circuit, or the remote delete never propagates.
        val removedTombstone =
            DriveItem(
                id = "tomb-removed",
                name = "gone.txt",
                reportedSize = 0,
                folder = null,
                file = null,
                removed = Removed(state = "deleted"),
            )
        assertFalse(removedTombstone.isPersonalVault, "removed-facet tombstone must not be classified as vault")

        val deletedTombstone =
            DriveItem(
                id = "tomb-deleted",
                name = "gone.txt",
                reportedSize = 0,
                folder = null,
                file = null,
                deleted = Deleted(state = "deleted"),
            )
        assertFalse(deletedTombstone.isPersonalVault, "deleted-facet tombstone must not be classified as vault")
    }

    @Test
    fun `ordinary item sharing a vault display name but carrying a facet is NOT flagged`() {
        // The genuine vault stub always lacks facets — a name match alone must
        // not silently drop a real user item that merely shares the name.
        val userFolder =
            DriveItem(
                id = "user-folder",
                name = "Personal Vault",
                reportedSize = 0,
                folder = FolderDetails(childCount = 4),
                file = null,
            )
        assertFalse(userFolder.isPersonalVault, "real folder sharing the vault name must not be filtered")

        val userFile =
            DriveItem(
                id = "user-file",
                name = "Persönlicher Tresor",
                reportedSize = 2048,
                folder = null,
                file = FileDetails(mimeType = "application/pdf"),
            )
        assertFalse(userFile.isPersonalVault, "real file sharing the vault name must not be filtered")
    }

    @Test
    fun `regular non-empty folder is NOT flagged`() {
        val folder =
            DriveItem(
                id = "folder-id",
                name = "Photos",
                reportedSize = 1024,
                folder = FolderDetails(childCount = 5),
                file = null,
            )
        assertFalse(folder.isPersonalVault, "Normal folder with children is not a vault")
    }
}
