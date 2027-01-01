package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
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

    @Test
    fun `deleteById_forgets_cached_folder_and_descendants`() =
        runTest {
            val graph = SimilarNameGraph()
            val folder = graph.seed("/gone", isFolder = true)
            val child = graph.seed("/gone/sub", isFolder = true)
            val provider = providerWith(graph)

            // Cache both /gone and /gone/sub.
            provider.listChildren("/")
            provider.listChildren("/gone")
            graph.requests.clear()

            provider.deleteById(folder.id, "/gone")
            // A different folder takes the same path later.
            val replacement = graph.seed("/gone", isFolder = true)
            graph.requests.clear()

            provider.listChildren("/gone")

            assertTrue(
                graph.requests.none { it.contains("/items/${folder.id}/children") },
                "did not list deleted folder id: ${graph.requests}",
            )
            assertTrue(
                graph.requests.any { it.contains("/root:/gone:/children") || it.contains("/items/${replacement.id}/children") },
                "fell back to path lookup after deleteById: ${graph.requests}",
            )
            // Descendant /gone/sub was also invalidated.
            val replacementSub = graph.seed("/gone/sub", isFolder = true)
            graph.requests.clear()
            provider.listChildren("/gone/sub")
            assertTrue(
                graph.requests.none { it.contains("/items/${child.id}/children") },
                "did not list deleted descendant id: ${graph.requests}",
            )
            assertTrue(
                graph.requests.any { it.contains("/root:/gone/sub:/children") || it.contains("/items/${replacementSub.id}/children") },
                "fell back to path lookup for descendant after deleteById: ${graph.requests}",
            )
            provider.close()
        }

    @Test
    fun `deletePermanently_and_deletePermanentlyById_forget_cached_folder`() =
        runTest {
            val graph = SimilarNameGraph()
            val first = graph.seed("/perm1", isFolder = true)
            val second = graph.seed("/perm2", isFolder = true)
            val provider = providerWith(graph)

            provider.listChildren("/")
            provider.deletePermanently("/perm1")
            provider.deletePermanentlyById(second.id, "/perm2")

            graph.seed("/perm1", isFolder = true)
            graph.seed("/perm2", isFolder = true)
            graph.requests.clear()

            provider.listChildren("/perm1")
            provider.listChildren("/perm2")

            assertTrue(
                graph.requests.none { it.contains("/items/${first.id}/children") },
                "did not list permanently deleted /perm1 id: ${graph.requests}",
            )
            assertTrue(
                graph.requests.none { it.contains("/items/${second.id}/children") },
                "did not list permanently deleted /perm2 id: ${graph.requests}",
            )
            provider.close()
        }

    @Test
    fun `moveById_forgets_actual_current_path_not_only_stale_fromPath`() =
        runTest {
            val graph = SimilarNameGraph()
            val folder = graph.seed("/actual", isFolder = true)
            graph.seed("/actual/sub", isFolder = true)
            val provider = providerWith(graph)

            // Cache /actual and /actual/sub.
            provider.listChildren("/")
            provider.listChildren("/actual")
            graph.requests.clear()

            // Caller passes a stale fromPath ("/stale"); current item actually lives at /actual.
            provider.moveById(folder.id, "/stale", "/moved")

            // A brand-new folder is created at /actual.
            graph.seed("/actual", isFolder = true)
            graph.seed("/actual/sub", isFolder = true)
            graph.requests.clear()

            provider.listChildren("/actual")
            provider.listChildren("/actual/sub")

            assertTrue(
                graph.requests.none { it.contains("/items/${folder.id}/children") },
                "did not reuse moved folder id for new /actual: ${graph.requests}",
            )
            assertTrue(
                graph.requests.none { it.contains("/items/id-2/children") },
                "did not reuse moved descendant id for new /actual/sub: ${graph.requests}",
            )
            provider.close()
        }

    @Test
    fun `delta_tombstone_and_remote_rename_forget_stale_folder_ids`() =
        runTest {
            val requests = mutableListOf<String>()
            var deltaCalls = 0
            val engine =
                MockEngine { request ->
                    requests += "${request.method.value} ${request.url.encodedPath}"
                    val path = request.url.encodedPath
                    val body =
                        when {
                            path.endsWith("/root/delta") -> {
                                deltaCalls++
                                if (deltaCalls == 1) {
                                    // Initial page: /del and /old exist.
                                    """
                                    {
                                      "value": [
                                        {"id":"f-del","name":"del","folder":{"childCount":0},"parentReference":{"path":"/drive/root:"}},
                                        {"id":"f-old","name":"old","folder":{"childCount":0},"parentReference":{"path":"/drive/root:"}}
                                      ],
                                      "@odata.deltaLink": "https://graph.microsoft.com/v1.0/me/drive/root/delta?token=t1"
                                    }
                                    """.trimIndent()
                                } else {
                                    // Second page: /del is a tombstone, and f-old was remotely renamed to /new.
                                    """
                                    {
                                      "value": [
                                        {"id":"f-del","name":"del","deleted":{"state":"deleted"},"parentReference":{"path":"/drive/root:"}},
                                        {"id":"f-old","name":"new","folder":{"childCount":0},"parentReference":{"path":"/drive/root:"}}
                                      ],
                                      "@odata.deltaLink": "https://graph.microsoft.com/v1.0/me/drive/root/delta?token=t2"
                                    }
                                    """.trimIndent()
                                }
                            }
                            path.endsWith("/children") -> """{"value":[]}"""
                            else -> """{"id":"other","name":"other","folder":{"childCount":0},"parentReference":{"path":"/drive/root:"}}"""
                        }
                    respond(body, HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "application/json"))
                }
            val config = OneDriveConfig(tokenPath = tmp.resolve("token"))
            val api = GraphApiService(config = config, httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" })
            val provider = OneDriveProvider(config, graphApi = api)

            val first = provider.delta(cursor = null)
            provider.delta(cursor = first.cursor)
            requests.clear()

            provider.listChildren("/del")
            provider.listChildren("/old")
            provider.listChildren("/new")

            assertFalse(
                requests.any { it.contains("/items/f-del/children") },
                "tombstoned folder id must be forgotten: $requests",
            )
            assertTrue(requests.any { it.contains("/root:/del:/children") }, "tombstoned /del fell back to path: $requests")
            assertTrue(requests.any { it.contains("/root:/old:/children") }, "renamed /old fell back to path: $requests")
            assertTrue(
                requests.any { it.contains("/items/f-old/children") },
                "new path of renamed folder should use f-old: $requests",
            )
            provider.close()
        }
}
