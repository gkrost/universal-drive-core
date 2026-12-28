package org.krost.unidrive

import kotlinx.coroutines.runBlocking
import java.nio.file.Path
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * #268: the id-addressed defaults ([CloudProvider.deleteById], [CloudProvider.deletePermanentlyById],
 * [CloudProvider.moveById]) fall back to the path. Where names are unique per folder the path is the item; on a provider
 * that allows same-named siblings it may be the twin, so an adapter that forgot the override fails before any request.
 */
class IdAddressedDefaultsTest {
    // [declared] null leaves allowsDuplicateNames at the interface default.
    private class PathOnlyProvider(
        private val declared: Boolean?,
        private val failing: Set<String> = emptySet(),
        private val capabilities: Set<Capability> = setOf(Capability.PermanentDelete),
    ) : CloudProvider {
        override val allowsDuplicateNames: Boolean get() = declared ?: super.allowsDuplicateNames
        val calls = mutableListOf<String>()
        override val id = "path-only"
        override val displayName = "Path only"
        override var isAuthenticated = true

        override fun capabilities(): Set<Capability> = capabilities

        override suspend fun authenticate() {}

        override suspend fun listChildren(path: String) = emptyList<CloudItem>()

        override suspend fun getMetadata(path: String) =
            CloudItem(
                id = path,
                name = path.substringAfterLast('/'),
                path = path,
                size = 1,
                isFolder = false,
                modified = Instant.EPOCH,
                created = Instant.EPOCH,
                hash = null,
                mimeType = null,
            )

        override suspend fun download(
            remotePath: String,
            destination: Path,
        ): Long = 0L

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = getMetadata(remotePath)

        override suspend fun delete(
            remotePath: String,
            ifMatchETag: String?,
        ) {
            calls += "delete $remotePath"
            if (remotePath in failing) throw ProviderException("refused $remotePath")
        }

        override suspend fun deletePermanently(remotePath: String): CapabilityResult<Unit> {
            calls += "deletePermanently $remotePath"
            return CapabilityResult.Success(Unit)
        }

        override suspend fun createFolder(path: String): CloudItem = getMetadata(path)

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem {
            calls += "move $fromPath $toPath${ifMatchETag?.let { " if $it" }.orEmpty()}"
            return getMetadata(toPath)
        }

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ) = DeltaPage(emptyList(), "", false)

        override suspend fun quota() = QuotaInfo(1, 0, 1)
    }

    @Test
    fun `where names are unique the id-addressed defaults act on the path`() =
        runBlocking {
            val p = PathOnlyProvider(declared = false)

            p.deleteById("id-1", "/a.txt")
            p.deletePermanentlyById("id-2", "/b.txt")
            p.moveById("id-3", "/c.txt", "/d.txt")

            assertEquals(listOf("delete /a.txt", "deletePermanently /b.txt", "move /c.txt /d.txt"), p.calls)
        }

    // #1623: S3 has no move by id of its own, so the engine's precondition reaches it only through this default.
    @Test
    fun `the default moveById hands its precondition to move`() =
        runBlocking {
            val p = PathOnlyProvider(declared = false)

            p.moveById("id-1", "/a.txt", "/b.txt", "etag-1")

            assertEquals(listOf("move /a.txt /b.txt if etag-1"), p.calls)
        }

    @Test
    fun `where twins may exist the id-addressed defaults refuse before any call`() =
        runBlocking {
            val p = PathOnlyProvider(declared = true)

            val e = assertFailsWith<UnsupportedOperationException> { p.deleteById("id-1", "/a.txt") }
            assertFailsWith<UnsupportedOperationException> { p.deletePermanentlyById("id-2", "/b.txt") }
            assertFailsWith<UnsupportedOperationException> { p.moveById("id-3", "/c.txt", "/d.txt") }

            assertEquals(emptyList(), p.calls)
            assertEquals(true, e.message?.contains("deleteById"), e.message)
            assertEquals(true, e.message?.contains("/a.txt"), e.message)
        }

    @Test
    fun `an adapter that declares nothing is taken to allow twins, so the id-addressed defaults refuse`() =
        runBlocking {
            val p = PathOnlyProvider(declared = null)

            assertEquals(true, p.allowsDuplicateNames, "the default is the fail-closed side (#268)")
            assertFailsWith<UnsupportedOperationException> { p.deleteById("id-1", "/a.txt") }
            assertFailsWith<UnsupportedOperationException> { p.deletePermanentlyById("id-2", "/b.txt") }
            assertFailsWith<UnsupportedOperationException> { p.moveById("id-3", "/c.txt", "/d.txt") }
            assertEquals(emptyList(), p.calls)
        }

    @Test
    fun `an undeclared permanent delete answers Unsupported by id even on a provider that allows twins`() =
        runBlocking {
            val twins = PathOnlyProvider(declared = null, capabilities = emptySet())
            val unique = PathOnlyProvider(declared = false, capabilities = emptySet())

            assertEquals(true, twins.deletePermanentlyById("id-1", "/a.txt") is CapabilityResult.Unsupported)
            assertEquals(true, unique.deletePermanentlyById("id-2", "/b.txt") is CapabilityResult.Unsupported)
            assertEquals(emptyList(), twins.calls + unique.calls)
        }

    // gkrost/unidrive-cli#831: a provider without batched deletes is asked item by item, and each item gets its own answer.
    @Test
    fun `the batched delete of a provider without batches is the per-item loop, one answer per item`() =
        runBlocking {
            val unique = PathOnlyProvider(declared = false)
            val items = listOf(DeleteRequest("id-1", "/a.txt", isFolder = false), DeleteRequest("id-2", "/b", isFolder = true))

            assertEquals(listOf(null, null), unique.deleteMany(items))
            assertEquals(listOf("delete /a.txt", "delete /b"), unique.calls)

            val twins = PathOnlyProvider(declared = true)
            val answers = twins.deleteMany(items)
            assertEquals(2, answers.size, "a refusal of the first item does not stop the second")
            assertEquals(true, answers.all { it is UnsupportedOperationException }, answers.toString())
            assertEquals(emptyList(), twins.calls)
            assertEquals(emptyList(), unique.deleteMany(emptyList()))
        }

    // gkrost/unidrive-cli#972: the default deleteMany reports each failed item by its own error and still deletes the others.
    @Test
    fun `the default deleteMany names the failed item and deletes the rest`() =
        runBlocking {
            val p = PathOnlyProvider(declared = false, failing = setOf("/b.txt"))
            val answers =
                p.deleteMany(
                    listOf(
                        DeleteRequest("id-1", "/a.txt", isFolder = false),
                        DeleteRequest("id-2", "/b.txt", isFolder = false),
                        DeleteRequest("id-3", "/c.txt", isFolder = false),
                    ),
                )
            assertEquals(listOf("delete /a.txt", "delete /b.txt", "delete /c.txt"), p.calls)
            assertEquals(null, answers[0])
            assertEquals("refused /b.txt", answers[1]?.message)
            assertEquals(null, answers[2])
        }

    @Test
    fun `a provider without a batch of its own does not declare BatchDelete`() {
        assertEquals(false, Capability.BatchDelete in PathOnlyProvider(declared = false).capabilities())
    }
}
