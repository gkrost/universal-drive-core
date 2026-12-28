package org.krost.unidrive

import kotlinx.coroutines.test.runTest
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#664: the engine's half of a restore from the provider's trash. The SPI default answers Unsupported;
 * [restoreTrashItem] asks the provider only for an item its trash holds now and whose folder is not known as gone, so a
 * restore never lands in a trashed folder and a live item is never "restored".
 */
class TrashRestoreItemTest {
    private class Provider(
        private val items: List<TrashItem>,
        private val restorable: Boolean = true,
    ) : CloudProvider {
        override val id = "fake"
        override val displayName = "Fake"
        override var isAuthenticated = true
        val asked = mutableListOf<String>()

        override fun capabilities(): Set<Capability> = if (restorable) setOf(Capability.RemoteTrash, Capability.RemoteTrashRestore) else setOf(Capability.RemoteTrash)

        override suspend fun listTrash(): CapabilityResult<List<TrashItem>> = CapabilityResult.Success(items)

        override suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome {
            asked += item.id
            return if (restorable) TrashRestoreOutcome.Restored("/${item.name}") else super.restoreTrash(item)
        }

        override suspend fun authenticate() {}
        override suspend fun quota(): org.krost.unidrive.QuotaInfo = error("not used")
        override suspend fun listChildren(path: String): List<CloudItem> = error("not used")
        override suspend fun getMetadata(path: String): CloudItem = error("not used")
        override suspend fun download(remotePath: String, destination: Path): Long = error("not used")
        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")
        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("not used")
        override suspend fun createFolder(path: String): CloudItem = error("not used")
        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")
        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: ScanContext?): DeltaPage = error("not used")
    }

    private val item = TrashItem("i1", false, "a.txt", originalParentId = "p", originalParentLive = true)

    @Test
    fun `the SPI default restores nothing and answers unsupported`() =
        runTest {
            assertEquals(TrashRestoreOutcome.Unsupported, Provider(listOf(item), restorable = false).restoreTrash(item))
        }

    @Test
    fun `a provider without the restore capability is unsupported and is not asked`() =
        runTest {
            val provider = Provider(listOf(item), restorable = false)
            assertEquals(TrashRestoreOutcome.Unsupported, restoreTrashItem(provider, "i1"))
            assertTrue(provider.asked.isEmpty())
        }

    @Test
    fun `an item in the trash whose folder is live is handed to the provider`() =
        runTest {
            val provider = Provider(listOf(item))
            assertEquals(TrashRestoreOutcome.Restored("/a.txt"), restoreTrashItem(provider, "i1"))
            assertEquals(listOf("i1"), provider.asked)
        }

    @Test
    fun `an item whose folder is known as gone is parent_gone and the provider is not asked`() =
        runTest {
            val provider = Provider(listOf(item.copy(originalParentLive = false)))
            assertEquals(TrashRestoreOutcome.ParentGone, restoreTrashItem(provider, "i1"))
            assertTrue(provider.asked.isEmpty())
        }

    @Test
    fun `an item whose listing does not say about its folder is left to the provider`() =
        runTest {
            val provider = Provider(listOf(item.copy(originalParentLive = null)))
            restoreTrashItem(provider, "i1")
            assertEquals(listOf("i1"), provider.asked)
        }

    @Test
    fun `an id the trash does not hold is not_in_trash and the provider is not asked`() =
        runTest {
            val provider = Provider(listOf(item))
            assertEquals(TrashRestoreOutcome.NotInTrash, restoreTrashItem(provider, "live-item"))
            assertTrue(provider.asked.isEmpty())
        }

    @Test
    fun `an id the trash reports twice is not handed to the provider`() =
        runTest {
            val provider = Provider(listOf(item, item))
            assertEquals(TrashRestoreOutcome.NotInTrash, restoreTrashItem(provider, "i1"))
            assertTrue(provider.asked.isEmpty())
        }

    // A provider with no listing of its trash restores by the id alone (OneDrive).
    private class ByIdProvider(
        private val answer: TrashRestoreOutcome,
    ) : CloudProvider by Provider(emptyList()) {
        val asked = mutableListOf<TrashItem>()

        override fun capabilities(): Set<Capability> = setOf(Capability.RemoteTrashRestore)

        override suspend fun listTrash(): CapabilityResult<List<TrashItem>> = error("a provider without the listing is never listed")

        override suspend fun restoreTrash(item: TrashItem): TrashRestoreOutcome = answer.also { asked += item }
    }

    @Test
    fun `a provider with the restore but no listing is handed the id unchecked and its answer stands`() =
        runTest {
            for (answer in listOf(TrashRestoreOutcome.Restored("/a.txt"), TrashRestoreOutcome.NotInTrash, TrashRestoreOutcome.NameTaken, TrashRestoreOutcome.ParentGone)) {
                val provider = ByIdProvider(answer)

                assertEquals(answer, restoreTrashItem(provider, "i9"))
                assertEquals(listOf("i9"), provider.asked.map { it.id })
            }
        }
}
