package org.krost.unidrive.s3

import io.ktor.http.HttpMethod
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/**
 * gkrost/universal-drive-core#1623: another device writes the new key while a rename runs. S3 has no rename, so the move looks
 * whether the key is free, copies, and reads the item back: a write before the copy must not be replaced, and one after it
 * must not be taken for the moved file, or the next edit would name its version and replace bytes nobody here has seen.
 */
class S3MoveDestinationRaceTest {
    private val dir = TestScratch.directory("s3-move-race")
    private val theirs = "the other device's bytes"

    private fun provider(fake: FakeS3) = S3Provider(S3Config("b", "us-east-1", "http://localhost:9000", "AK", "SK", dir), fake.engine)

    private fun FakeS3.Request.copiesTo(key: String) = method == HttpMethod.Put && this.key == key && "x-amz-copy-source" in headers

    /** Another device writes [key] the first time it is looked up after the move wrote it. */
    private fun FakeS3.overwriteAfterMove(key: String) {
        var pending = true
        onHead = { looked, _ ->
            if (pending && looked == key && objects.containsKey(key)) {
                pending = false
                put(key, theirs)
            }
        }
    }

    @Test
    fun `a key overwritten right after the copy does not become the moved file's version`() =
        runTest {
            val fake = FakeS3()
            fake.put("a.txt", "ours")
            val ours = fake.objects.getValue("a.txt").etag
            fake.overwriteAfterMove("b.txt")

            val moved = provider(fake).move("/a.txt", "/b.txt", ours)

            assertEquals(ours, moved.version, "the version S3 gave the copy, not the one found afterwards")
            assertNull(moved.hash, "the bytes at the key are not the moved file's")
            assertEquals("ours".length.toLong(), moved.size)
            val edit = TestScratch.file("edit", ".txt").also { Files.writeString(it, "our next edit") }
            assertFailsWith<RemoteConflictException> { provider(fake).upload(edit, "/b.txt", existingRemoteId = moved.id, ifMatchETag = moved.version) }
            assertEquals(theirs, fake.text("b.txt"))
        }

    @Test
    fun `a key overwritten right after a copy in parts does not become the moved file's version`() =
        runTest {
            val fake = FakeS3()
            fake.putSized("huge.bin", S3Config.MAX_SINGLE_COPY + 1)
            fake.overwriteAfterMove("moved.bin")

            val moved = provider(fake).move("/huge.bin", "/moved.bin", "big-1")

            assertEquals(true, moved.version?.startsWith("multi-"), "the ETag of the completed upload, not the source's: ${moved.version}")
            assertEquals(theirs, fake.text("moved.bin"))
        }

    @Test
    fun `a key taken between the check and the copy is not overwritten`() =
        runTest {
            val fake = FakeS3()
            fake.put("a.txt", "ours")
            fake.onRequest = { if (it.copiesTo("b.txt")) fake.put("b.txt", theirs) }

            assertFailsWith<RemoteConflictException> { provider(fake).move("/a.txt", "/b.txt", fake.objects.getValue("a.txt").etag) }

            assertEquals(theirs, fake.text("b.txt"))
            assertEquals("ours", fake.text("a.txt"), "the source stays")
        }

    @Test
    fun `a key taken while the parts are copied is not overwritten`() =
        runTest {
            val fake = FakeS3()
            fake.putSized("huge.bin", S3Config.MAX_SINGLE_COPY + 1)
            fake.onRequest = { if (it.query["partNumber"] == "2") fake.put("moved.bin", theirs) }

            assertFailsWith<RemoteConflictException> { provider(fake).move("/huge.bin", "/moved.bin", "big-1") }

            assertEquals(theirs, fake.text("moved.bin"))
            assertEquals(setOf("huge.bin", "moved.bin"), fake.objects.keys.toSet(), "the source stays")
            assertEquals(0, fake.openUploads)
        }

    @Test
    fun `a key taken after the listing of a folder move is not overwritten and the source folder stays`() =
        runTest {
            val fake = FakeS3()
            fake.put("d/a.txt", "a")
            fake.put("d/b.txt", "b")
            fake.onRequest = { if (it.copiesTo("e/b.txt")) fake.put("e/b.txt", theirs) }

            assertFailsWith<RemoteConflictException> { provider(fake).move("/d", "/e") }

            assertEquals(theirs, fake.text("e/b.txt"))
            assertEquals(listOf("a", "b"), listOf(fake.text("d/a.txt"), fake.text("d/b.txt")))
        }

    // A copy S3 made while its answer was lost is sent again and finds itself at the key.
    @Test
    fun `the move's own bytes at the key are no conflict`() =
        runTest {
            val fake = FakeS3()
            fake.put("a.txt", "ours")
            val ours = fake.objects.getValue("a.txt").etag
            fake.onRequest = { if (it.copiesTo("b.txt")) fake.put("b.txt", "ours") }

            assertEquals(ours, provider(fake).move("/a.txt", "/b.txt", ours).version)

            assertEquals(listOf("b.txt"), fake.objects.keys.toList())
        }

    // The source is another device's version and the key holds the same bytes: still the wrong version, so still refused.
    @Test
    fun `equal bytes at the key do not excuse a source of another version`() =
        runTest {
            val fake = FakeS3()
            fake.put("a.txt", theirs)
            fake.onRequest = { if (it.copiesTo("b.txt")) fake.put("b.txt", theirs) }

            assertFailsWith<RemoteConflictException> { provider(fake).move("/a.txt", "/b.txt", "the version we recorded") }

            assertEquals(theirs, fake.text("a.txt"))
        }

    @Test
    fun `a server that refuses the condition on a copy moves without it and keeps the guard of creates`() =
        runTest {
            val fake = FakeS3()
            fake.put("a.txt", "a")
            fake.put("c.txt", "c")
            fake.failures += Triple({ r: FakeS3.Request -> r.copiesTo("b.txt") && "if-none-match" in r.headers }, 501, "NotImplemented")
            val provider = provider(fake)

            provider.move("/a.txt", "/b.txt")
            provider.move("/c.txt", "/d.txt")

            assertEquals(setOf("b.txt", "d.txt"), fake.objects.keys.toSet())
            assertEquals(1, fake.count { "x-amz-copy-source" in it.headers && "if-none-match" in it.headers }, "asked once per process")
            val file = TestScratch.file("new", ".txt").also { Files.writeString(it, "new") }
            provider.upload(file, "/new.txt")
            assertEquals("*", fake.requests.last { it.method == HttpMethod.Put }.headers["if-none-match"], "an upload still asks")
        }
}
