package org.krost.unidrive.s3

import io.ktor.http.HttpMethod
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.krost.unidrive.testing.served

/**
 * gkrost/unidrive-cli#575: S3 folders are key prefixes, so a folder that holds an object needs no marker object. The engine
 * side (which folders it creates) is pinned in ImplicitFoldersTest of the sync module; these tests pin what S3 itself owes it.
 * If one of them is removed or loosened, an empty folder can go invisible, or a tree of folders costs a request each again.
 */
class S3ImplicitFoldersTest {
    private val dir = TestScratch.directory("s3-implicit-folders")
    private val fake = FakeS3()

    // A new provider each time reads the bucket afresh: nothing is cached between two of them.
    private fun provider() = S3Provider(S3Config("b", "us-east-1", "http://localhost:9000", "AK", "SK", dir), fake.engine)

    private fun file(text: String) = Files.createTempFile(dir, "f", ".txt").also { Files.writeString(it, text) }

    @Test
    fun `S3 declares implicit folders and reports one without a request`() {
        val s3 = provider()
        assertTrue(Capability.ImplicitFolders in s3.capabilities())

        val item = s3.implicitFolder("/a/b").served()

        assertEquals("a/b/", item.id)
        assertTrue(item.isFolder)
        assertEquals(0, fake.requests.size, "no request for an implied folder")
    }

    @Test
    fun `uploading a b c txt writes no marker for a or a b and both still list as folders`() =
        runTest {
            val s3 = provider()

            s3.upload(file("x"), "/a/b/c.txt")

            val markers = fake.requests.filter { it.method == HttpMethod.Put && it.key!!.endsWith("/") }
            assertTrue(markers.isEmpty(), "marker PUTs: $markers")
            assertEquals(listOf("/a"), provider().listChildren("/").map { it.path })
            assertEquals(listOf("/a/b"), provider().listChildren("/a").map { it.path })
        }

    @Test
    fun `an empty folder created explicitly is one marker and still lists after a fresh listing`() =
        runTest {
            provider().createFolder("/empty")

            assertEquals(listOf("empty/"), fake.objects.keys.toList(), "one marker object")
            val listed = provider().listChildren("/")
            assertEquals(listOf("/empty"), listed.map { it.path })
            assertTrue(listed.single().isFolder)
        }

    @Test
    fun `deleting the last file of an implied folder removes the folder from the listing, and of a marked folder does not`() =
        runTest {
            val s3 = provider()
            s3.upload(file("x"), "/implied/c.txt")
            s3.createFolder("/marked")
            s3.upload(file("y"), "/marked/d.txt")

            s3.delete("/implied/c.txt")
            s3.delete("/marked/d.txt")

            assertEquals(listOf("/marked"), provider().listChildren("/").map { it.path })
            assertFalse(fake.objects.containsKey("implied/"), "no marker was ever written for the implied folder")
        }
}
