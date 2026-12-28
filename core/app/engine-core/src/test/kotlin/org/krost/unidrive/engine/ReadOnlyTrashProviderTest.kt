package org.krost.unidrive.engine

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.TypedDeleteProvider
import org.krost.unidrive.DeleteRequest
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * The last line of the read-only rule: whichever part of the engine starts a write, an upload, a delete, a move, a
 * rename or a folder, it does not reach the provider when it names a path in the trash namespace or an item that was
 * placed there. Reading is not a write and passes.
 */
class ReadOnlyTrashProviderTest {
    private fun item(
        id: String,
        path: String,
        trashed: Boolean = false,
    ) = CloudItem(id, path.substringAfterLast('/'), path, 1, false, null, null, null, null, trashed = trashed)

    private val inner = RecordingProvider()
    private val trash = TrashNamespace(ignoreCase = false)
    private val provider = ReadOnlyTrashProvider(inner, trash)

    private val local: Path = TestScratch.file("trash-readonly", ".bin")

    private fun enterTrash() {
        trash.place(listOf(item("f-in-trash", "/Old/a.txt", trashed = true), item("live", "/Live.txt"))) { emptyList() }
    }

    @Test
    fun `every write to a path in the namespace is refused before it reaches the provider`() =
        runTest {
            enterTrash()

            assertFailsWith<TrashReadOnlyException> { provider.upload(local, "/Papierkorb/Old/a.txt") }
            assertFailsWith<TrashReadOnlyException> { provider.upload(local, "/Papierkorb/Old/new.txt", existingRemoteId = null) }
            assertFailsWith<TrashReadOnlyException> { provider.delete("/Papierkorb/Old/a.txt") }
            assertFailsWith<TrashReadOnlyException> { provider.delete("/Papierkorb") }
            assertFailsWith<TrashReadOnlyException> { provider.deleteById("f-in-trash", "/Papierkorb/Old/a.txt") }
            assertFailsWith<TrashReadOnlyException> { provider.createFolder("/Papierkorb/Old/sub") }
            assertFailsWith<TrashReadOnlyException> { provider.createFolders(listOf("/Fine", "/Papierkorb/x")) }
            assertFailsWith<TrashReadOnlyException> { provider.move("/Papierkorb/Old/a.txt", "/Elsewhere/a.txt") }
            assertFailsWith<TrashReadOnlyException> { provider.move("/Live.txt", "/Papierkorb/Live.txt") }
            assertFailsWith<TrashReadOnlyException> { provider.moveById("f-in-trash", "/Papierkorb/Old/a.txt", "/Papierkorb/Old/b.txt") }
            // #968: a time change is a write too, by path and by the id of an item placed there.
            assertFailsWith<TrashReadOnlyException> { provider.setModifiedTime("x", "/Papierkorb/Old/a.txt", java.time.Instant.EPOCH, null) }
            assertFailsWith<TrashReadOnlyException> { provider.setModifiedTime("f-in-trash", "/Old/a.txt", java.time.Instant.EPOCH, null) }

            assertEquals(emptyList(), inner.calls, "nothing reached the provider")
        }

    @Test
    fun `an item that was placed in the namespace is refused by id whatever path the call carries`() =
        runTest {
            enterTrash()

            // A row that has not been moved yet still addresses the item by its old place: the path is no help, the id is.
            assertFailsWith<TrashReadOnlyException> { provider.upload(local, "/Old/a.txt", existingRemoteId = "f-in-trash") }
            assertFailsWith<TrashReadOnlyException> { provider.deleteById("f-in-trash", "/Old/a.txt") }
            assertFailsWith<TrashReadOnlyException> { provider.deleteById("f-in-trash", "/Old/a.txt", isFolder = false) }
            assertFailsWith<TrashReadOnlyException> { provider.moveById("f-in-trash", "/Old/a.txt", "/New/a.txt") }
            assertFailsWith<TrashReadOnlyException> { provider.deleteById(TrashNamespace.ROOT_ID, "/anything") }

            assertEquals(emptyList(), inner.calls)
        }

    @Test
    fun `typed deletes keep the guard and forward the hint or fall back`() =
        runTest {
            val calls = mutableListOf<String>()
            val typed =
                object : CloudProvider by inner, TypedDeleteProvider {
                    override suspend fun deleteById(remoteId: String, remotePath: String, isFolder: Boolean) {
                        calls += "$remoteId $remotePath $isFolder"
                    }
                }
            val guarded = ReadOnlyTrashProvider(typed, trash)
            enterTrash()
            assertFailsWith<TrashReadOnlyException> { guarded.deleteById("f-in-trash", "/Old/a.txt", true) }
            guarded.deleteById("live", "/Live.txt", true)
            assertEquals(listOf("live /Live.txt true"), calls)
            provider.deleteById("live", "/Live.txt", true)
            assertEquals(listOf("deleteById live /Live.txt"), inner.calls)
        }

    @Test
    fun `a batched delete refuses each guarded item on its own and forwards the others as one batch`() =
        runTest {
            val batches = mutableListOf<List<String>>()
            val batching =
                object : CloudProvider by inner {
                    override suspend fun deleteMany(items: List<DeleteRequest>): List<Throwable?> {
                        batches += items.map { it.remoteId }
                        return items.map { null }
                    }
                }
            val guarded = ReadOnlyTrashProvider(batching, trash)
            enterTrash()

            val answers =
                guarded.deleteMany(
                    listOf(
                        DeleteRequest("live", "/Live.txt", isFolder = false),
                        DeleteRequest("f-in-trash", "/Old/a.txt", isFolder = false),
                        DeleteRequest("other", "/Papierkorb/x.txt", isFolder = false),
                        DeleteRequest("b", "/B.txt", isFolder = false),
                    ),
                )

            assertEquals(listOf(listOf("live", "b")), batches, "only the unguarded items reach the provider, in one batch")
            assertEquals(null, answers[0])
            assertTrue(answers[1] is TrashReadOnlyException)
            assertTrue(answers[2] is TrashReadOnlyException)
            assertEquals(null, answers[3])
        }

    @Test
    fun `a batched delete over a provider without batches is the per-item loop behind the guard`() =
        runTest {
            enterTrash()
            val answers =
                provider.deleteMany(
                    listOf(DeleteRequest("live", "/Live.txt", isFolder = false), DeleteRequest("f-in-trash", "/Old/a.txt", isFolder = false)),
                )
            assertEquals(listOf("deleteById live /Live.txt"), inner.calls)
            assertEquals(null, answers[0])
            assertTrue(answers[1] is TrashReadOnlyException)
        }

    // #1623: a guard dropped here would let a rename carry another device's bytes without a word.
    @Test
    fun `a move hands its precondition on`() =
        runTest {
            enterTrash()

            provider.move("/Live.txt", "/Moved.txt", "etag-1")
            provider.moveById("live", "/Live.txt", "/Moved.txt", "etag-2")

            assertEquals(listOf("move /Live.txt /Moved.txt if etag-1", "moveById live /Live.txt /Moved.txt if etag-2"), inner.calls)
        }

    @Test
    fun `writes outside the namespace pass through untouched`() =
        runTest {
            enterTrash()

            provider.upload(local, "/Live.txt", existingRemoteId = "live")
            provider.delete("/Live.txt")
            provider.deleteById("live", "/Live.txt")
            provider.createFolder("/Fine")
            provider.createFolders(listOf("/A", "/B"))
            provider.move("/Live.txt", "/Moved.txt")
            provider.moveById("live", "/Live.txt", "/Moved.txt")

            assertEquals(
                listOf(
                    "upload /Live.txt live",
                    "delete /Live.txt",
                    "deleteById live /Live.txt",
                    "createFolder /Fine",
                    "createFolder /A",
                    "createFolder /B",
                    "move /Live.txt /Moved.txt",
                    "moveById live /Live.txt /Moved.txt",
                ),
                inner.calls,
            )
        }


    @Test
    fun `a delete for good is refused in the namespace too, by path and by id`() =
        runTest {
            enterTrash()

            assertFailsWith<TrashReadOnlyException> { provider.deletePermanently("/Papierkorb/Old/a.txt") }
            assertFailsWith<TrashReadOnlyException> { provider.deletePermanentlyById("f-in-trash", "/Old/a.txt") }
            assertEquals(emptyList(), inner.calls, "the decorator does not let it pass by delegation")

            provider.deletePermanently("/Live.txt")
            provider.deletePermanentlyById("live", "/Live.txt")
            assertEquals(listOf("deletePermanently /Live.txt", "deletePermanentlyById live /Live.txt"), inner.calls)
        }

    // gkrost/universal-drive-core#1385: the abandon of an upload can delete the empty item it reserved, so it is a write.
    @Test
    fun `the abandon of an upload is refused in the namespace and forwarded elsewhere`() =
        runTest {
            enterTrash()

            assertFailsWith<TrashReadOnlyException> { provider.abandonNewUpload("/Papierkorb/Old/new.bin") }
            assertEquals(emptyList(), inner.calls, "the decorator does not let it pass by delegation")

            provider.abandonNewUpload("/Live.bin")
            assertEquals(listOf("abandonNewUpload /Live.bin"), inner.calls)
        }
    @Test
    fun `reading from the namespace is not a write`() =
        runTest {
            enterTrash()
            val target = TestScratch.file("trash-readonly-read", ".bin")

            provider.listChildren("/Papierkorb/Old")
            provider.getMetadata("/Papierkorb/Old/a.txt")
            provider.download("/Papierkorb/Old/a.txt", target)
            provider.downloadById("f-in-trash", "/Papierkorb/Old/a.txt", target)

            assertEquals(
                listOf(
                    "listChildren /Papierkorb/Old",
                    "getMetadata /Papierkorb/Old/a.txt",
                    "download /Papierkorb/Old/a.txt",
                    "downloadById f-in-trash /Papierkorb/Old/a.txt",
                ),
                inner.calls,
            )
        }

    // The backups namespace (a second root, the account's backup devices) is refused alike, by path and by id: the device
    // folder, an item below it, and the root's own key.
    @Test
    fun `every write to the backups namespace is refused by path and by id, and reading passes`() =
        runTest {
            val backups = BackupsNamespace(enabled = true, ignoreCase = false)
            val withBackups = ReadOnlyTrashProvider(inner, trash, backups = backups)
            backups.place(
                listOf(
                    CloudItem("dev", "Laptop", "/Laptop", 0, true, null, null, null, null, backup = true),
                    CloudItem("b1", "a.txt", "/Laptop/a.txt", 1, false, null, null, null, null, parentId = "dev", backup = true),
                    item("live", "/Live.txt"),
                ),
            ) { emptyList() }

            assertFailsWith<BackupsReadOnlyException> { withBackups.upload(local, "/Backups/Laptop/a.txt", existingRemoteId = "b1") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.upload(local, "/Backups/Laptop/new.txt", existingRemoteId = null) }
            assertFailsWith<BackupsReadOnlyException> { withBackups.delete("/Backups/Laptop") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.deletePermanently("/Backups/Laptop/a.txt") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.createFolder("/Backups/Laptop/sub") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.createFolders(listOf("/Fine", "/Backups/x")) }
            assertFailsWith<BackupsReadOnlyException> { withBackups.move("/Live.txt", "/Backups/Live.txt") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.move("/Backups/Laptop/a.txt", "/a.txt") }
            // By id, whatever path the call carries: a row not moved yet still names the item by its old place.
            assertFailsWith<BackupsReadOnlyException> { withBackups.upload(local, "/Laptop/a.txt", existingRemoteId = "b1") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.deleteById("dev", "/Laptop") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.deletePermanentlyById("b1", "/Laptop/a.txt") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.moveById("b1", "/Laptop/a.txt", "/a.txt") }
            assertFailsWith<BackupsReadOnlyException> { withBackups.deleteById(BackupsNamespace.ROOT_ID, "/anything") }
            assertEquals(emptyList(), inner.calls, "nothing reached the provider")

            val target = TestScratch.file("backups-readonly-read", ".bin")
            withBackups.downloadById("b1", "/Backups/Laptop/a.txt", target)
            withBackups.upload(local, "/Live.txt", existingRemoteId = "live")
            assertEquals(listOf("downloadById b1 /Backups/Laptop/a.txt", "upload /Live.txt live"), inner.calls)
        }

    @Test
    fun `while nothing is in the trash the name is free and nothing is refused`() =
        runTest {
            provider.createFolder("/Papierkorb")
            provider.upload(local, "/Papierkorb/x.txt")

            assertEquals(listOf("createFolder /Papierkorb", "upload /Papierkorb/x.txt null"), inner.calls)
        }

    private class RecordingProvider : CloudProvider {
        val calls = mutableListOf<String>()

        override val id = "recording"
        override val displayName = "recording"
        override var isAuthenticated = true

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun authenticate() {}

        private fun folder(path: String) = CloudItem("id-$path", path.substringAfterLast('/'), path, 0, true, null, null, null, null)

        override suspend fun listChildren(path: String): List<CloudItem> = emptyList<CloudItem>().also { calls += "listChildren $path" }

        override suspend fun getMetadata(path: String): CloudItem = folder(path).also { calls += "getMetadata $path" }

        override suspend fun download(
            remotePath: String,
            destination: Path,
        ): Long = 0L.also { calls += "download $remotePath" }

        override suspend fun downloadById(
            remoteId: String,
            remotePath: String,
            destination: Path,
        ): Long = 0L.also { calls += "downloadById $remoteId $remotePath" }

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = folder(remotePath).also { calls += "upload $remotePath $existingRemoteId" }

        override suspend fun delete(
            remotePath: String,
            ifMatchETag: String?,
        ) {
            calls += "delete $remotePath"
        }

        override suspend fun deletePermanently(remotePath: String): org.krost.unidrive.CapabilityResult<Unit> {
            calls += "deletePermanently $remotePath"
            return org.krost.unidrive.CapabilityResult.Success(Unit)
        }

        override suspend fun abandonNewUpload(remotePath: String) {
            calls += "abandonNewUpload $remotePath"
        }

        override suspend fun deletePermanentlyById(
            remoteId: String,
            remotePath: String,
        ): org.krost.unidrive.CapabilityResult<Unit> {
            calls += "deletePermanentlyById $remoteId $remotePath"
            return org.krost.unidrive.CapabilityResult.Success(Unit)
        }

        override suspend fun deleteById(
            remoteId: String,
            remotePath: String,
        ) {
            calls += "deleteById $remoteId $remotePath"
        }

        override suspend fun createFolder(path: String): CloudItem = folder(path).also { calls += "createFolder $path" }

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = folder(toPath).also { calls += "move $fromPath $toPath${ifMatchETag?.let { " if $it" }.orEmpty()}" }

        override suspend fun moveById(
            remoteId: String,
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = folder(toPath).also { calls += "moveById $remoteId $fromPath $toPath${ifMatchETag?.let { " if $it" }.orEmpty()}" }

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage = DeltaPage(emptyList(), "c", false)

        override suspend fun quota(): QuotaInfo = error("not used")
    }
}
