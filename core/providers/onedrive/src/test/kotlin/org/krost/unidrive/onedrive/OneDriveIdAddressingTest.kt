package org.krost.unidrive.onedrive

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1852 (Phase 2):
 * Once a folder is known by id, every call into it (listing, folder create, file upload, move destination)
 * addresses the folder by its item id (`/items/{id}/...`) rather than by path (`/root:/...`), so a folder
 * whose path OneDrive refuses (`404 ... incompatible with a similar name`) stays usable.
 * When a parent's listing answers that 404 on a 409 nameAlreadyExists during upload, the file lands under
 * `OneDriveServerNames.disambiguate(name)`.
 */
class OneDriveIdAddressingTest {
    private lateinit var tmp: Path

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("ud-onedrive-id-addr")
    }

    @AfterTest
    fun tearDown() {
        tmp.toFile().deleteRecursively()
    }

    private fun providerWith(graph: SimilarNameGraph): OneDriveProvider {
        val config = OneDriveConfig(tokenPath = tmp.resolve("token"))
        val api = GraphApiService(config = config, httpClient = graph.client(), tokenProvider = { _, _ -> "test-token" })
        return OneDriveProvider(config, graphApi = api)
    }

    private fun local(text: String): Path = TestScratch.file(tmp, "src", ".txt").also { Files.write(it, text.toByteArray()) }

    @Test
    fun `listing_by_parent_id_when_path_resolution_is_refused`() =
        runTest {
            val graph = SimilarNameGraph()
            val folder = graph.seed("/fold", isFolder = true)
            graph.seed("/fold/one.txt", bytes = "1".toByteArray())
            graph.seed("/fold/two.txt", bytes = "2".toByteArray())
            val provider = providerWith(graph)

            // Root listing teaches the provider /fold's item id.
            assertEquals(listOf("fold"), provider.listChildren("/").map { it.name })
            graph.requests.clear()

            // Simulate OneDrive refusing by-path access into /fold.
            graph.pathUnresolvableFolderIds += folder.id

            val children = provider.listChildren("/fold")

            assertEquals(listOf("one.txt", "two.txt"), children.map { it.name })
            assertTrue(graph.requests.any { it.startsWith("GET /v1.0/me/drive/items/${folder.id}/children") }, "listed by id: ${graph.requests}")
            assertTrue(graph.requests.none { it.contains("/root:/fold") }, "never listed by path: ${graph.requests}")
            provider.close()
        }

    @Test
    fun `upload_409_under_a_path_unresolvable_folder_lands_under_a_server_name`() =
        runTest {
            // Ethiopic names whose script OneDrive's key ignores (cli#1852).
            val graph = SimilarNameGraph(foldsAsDuplicate = true)
            val folder = graph.seed("/fold", isFolder = true)
            val existingName = "ፍድም.txt"
            val newName = "ተዋቃርእ.txt"
            graph.seed("/fold/$existingName", bytes = "first".toByteArray())
            val provider = providerWith(graph)

            // Root listing teaches the provider /fold's item id.
            provider.listChildren("/")
            graph.requests.clear()

            // Path resolution into /fold is refused, AND the listing answers 404 "incompatible with a similar name".
            graph.pathUnresolvableFolderIds += folder.id
            graph.listingSimilarName404FolderIds += folder.id

            val landed = provider.upload(local("second"), "/fold/$newName", existingRemoteId = null)

            val expectedServerName = OneDriveServerNames.disambiguate(newName)
            assertTrue(landed.nameOverridden, "landed under a server name")
            assertEquals(expectedServerName, landed.name)
            assertEquals("/fold/$expectedServerName", landed.path)
            assertNotNull(graph.find("/fold/$expectedServerName"))
            assertTrue(graph.requests.none { it.contains("/root:/fold") }, "never addressed /fold by path: ${graph.requests}")
            assertTrue(
                graph.requests.any { it.startsWith("PUT /v1.0/me/drive/items/${folder.id}:/") },
                "create addressed by parent id: ${graph.requests}",
            )
            assertTrue(
                graph.requests.any { it.startsWith("GET /v1.0/me/drive/items/${folder.id}/children") },
                "listing addressed by parent id: ${graph.requests}",
            )
            provider.close()
        }

    @Test
    fun `folder_create_under_known_parent_uses_parent_id`() =
        runTest {
            val graph = SimilarNameGraph()
            val provider = providerWith(graph)

            val parent = provider.createFolder("/fold")
            graph.requests.clear()
            graph.pathUnresolvableFolderIds += parent.id

            val child = provider.createFolder("/fold/sub")

            assertEquals("sub", child.name)
            assertEquals("/fold/sub", child.path)
            assertTrue(graph.requests.any { it.startsWith("POST /v1.0/me/drive/items/${parent.id}/children") }, "created by parent id: ${graph.requests}")
            assertTrue(graph.requests.none { it.contains("/root:/fold") }, "never used parent path: ${graph.requests}")
            provider.close()
        }

    @Test
    fun `upload_under_known_parent_uses_parent_id`() =
        runTest {
            val graph = SimilarNameGraph()
            val provider = providerWith(graph)

            val parent = provider.createFolder("/fold")
            graph.requests.clear()
            graph.pathUnresolvableFolderIds += parent.id

            val item = provider.upload(local("hello"), "/fold/hello.txt", existingRemoteId = null)

            assertEquals("hello.txt", item.name)
            assertEquals("/fold/hello.txt", item.path)
            assertTrue(graph.requests.any { it.startsWith("PUT /v1.0/me/drive/items/${parent.id}:/hello.txt:/content") }, "uploaded by parent id: ${graph.requests}")
            assertTrue(graph.requests.none { it.contains("/root:/fold") }, "never used parent path: ${graph.requests}")
            provider.close()
        }

    @Test
    fun `move_into_known_destination_folder_uses_parent_id`() =
        runTest {
            val graph = SimilarNameGraph()
            val src = graph.seed("/src", isFolder = true)
            val file = graph.seed("/src/a.txt", bytes = "data".toByteArray())
            val dest = graph.seed("/dest", isFolder = true)
            val provider = providerWith(graph)

            // Learn /dest's id via root listing.
            provider.listChildren("/")
            graph.requests.clear()
            graph.pathUnresolvableFolderIds += dest.id

            val moved = provider.moveById(file.id, "/src/a.txt", "/dest/a.txt")

            assertEquals("/dest/a.txt", moved.path)
            assertTrue(graph.requests.none { it.contains("/root:/dest") }, "did not look up /dest by path: ${graph.requests}")
            assertEquals(dest.id, graph.find("/dest/a.txt")?.parent?.id)
            provider.close()
        }
}
