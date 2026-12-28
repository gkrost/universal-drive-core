package org.krost.unidrive.onedrive

import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.nio.file.Files
import java.nio.file.Path
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * #69 finding 1, #1672, LIVE on a OneDrive Personal test account: a whole upload lands in the item the engine made for it. Then an
 * upload is cut off right after its session was opened on that empty item, and its session record is lost (no cancel reached the
 * server). The next create of the same file meets that item as a name conflict:
 * - when the reservation is this profile's, the upload completes into the same item id, at full size;
 * - when it is not, the empty item is kept and the upload lands beside it;
 * - when only the announcement of the item's create is left (#1672: its answer was lost), the upload completes into the item,
 *   which holds only if the drive keeps the file times of that create, to the second.
 *
 * Gated: UNIDRIVE_INTEGRATION_TESTS=true, UNIDRIVE_LIVE_ONEDRIVE_TOKEN_DIR names a signed-in TEST profile's folder. Works in a
 * `/_bench-MMDD-HHMM-stub` folder that is removed afterwards.
 */
class OneDriveUnfinishedStubLiveTest {
    // The test JVM's HOME is the build's test home, so the profile folder is named by its full path (a copy of a test
    // profile's folder will do).
    private val tokenPath: Path? = System.getenv("UNIDRIVE_LIVE_ONEDRIVE_TOKEN_DIR")?.let { Path.of(it) }
    private val size = 6 * 1024 * 1024

    private fun enabled(): Boolean =
        System.getenv("UNIDRIVE_INTEGRATION_TESTS")?.toBoolean() == true && tokenPath != null && Files.exists(tokenPath.resolve("token.json"))

    // Starts an upload of [local] to [path] and cancels it once its item is recorded and its session stored.
    private suspend fun cutOffAfterSessionCreate(
        provider: OneDriveProvider,
        local: Path,
        path: String,
    ) = kotlinx.coroutines.coroutineScope {
        val sessions = UploadSessionStore(tokenPath!!)
        val upload = async { provider.upload(local, path, existingRemoteId = null) }
        withTimeout(60_000) { while (sessions.getSession(path) == null || UploadReservationStore(tokenPath).reserved(path) == null) delay(20) }
        upload.cancelAndJoin()
        // The record of the session is lost; the server still holds it and its empty item.
        sessions.delete(path)
    }

    @Test
    fun `a cut-off upload's reserved empty item is completed into, an unreserved one is kept`() {
        if (!enabled()) return
        val provider = OneDriveProvider(OneDriveConfig(tokenPath = tokenPath!!))
        val folder = "/_bench-" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("MMdd-HHmm")) + "-stub"
        val local = TestScratch.file("ud-stub-live", ".bin").also { Files.write(it, Random.nextBytes(size)) }
        runBlocking {
            provider.authenticate()
            try {
                provider.createFolder(folder)

                // No fault: the engine's own empty item is filled, and carries the local file's times or the commit's.
                val plain = provider.upload(local, "$folder/plain.bin", existingRemoteId = null)
                println("LIVE plain: id=${plain.id} size=${plain.size} modified=${plain.modified} local=${Files.getLastModifiedTime(local)}")
                assertEquals(listOf("plain.bin" to size.toLong()), provider.listChildren(folder).map { it.name to it.size }, "one item, no copy")

                // Own reservation: completed into, same id.
                val own = "$folder/own.bin"
                cutOffAfterSessionCreate(provider, local, own)
                val stub = provider.getMetadata(own)
                println("LIVE own stub after cut-off: id=${stub.id} size=${stub.size}")
                assertEquals(0L, stub.size, "the cut-off upload left the empty item under the real name")
                assertTrue(UploadReservationStore(tokenPath).holds(own, stub.id), "the reservation was recorded by id")
                val completed = provider.upload(local, own, existingRemoteId = null)
                println("LIVE own re-upload: id=${completed.id} size=${completed.size} path=${completed.path}")
                assertEquals(stub.id, completed.id, "the upload completed into its own reserved item")
                assertEquals(size.toLong(), provider.getMetadata(own).size)

                // Foreign empty item (no reservation of this profile): kept, the upload lands beside it.
                val foreign = "$folder/foreign.bin"
                cutOffAfterSessionCreate(provider, local, foreign)
                UploadReservationStore(tokenPath).release(foreign)
                val foreignStub = provider.getMetadata(foreign)
                val beside = provider.upload(local, foreign, existingRemoteId = null)
                println("LIVE foreign: stub id=${foreignStub.id} kept size=${provider.getMetadata(foreign).size}; upload landed at ${beside.path} id=${beside.id}")
                assertNotEquals(foreignStub.id, beside.id)
                assertEquals(0L, provider.getMetadata(foreign).size, "the empty item that is not this profile's is untouched")

                // Only the announcement is left, as after a lost answer (#1672).
                val unanswered = "$folder/unanswered.bin"
                val sent = java.time.Instant.now().minusSeconds(120)
                cutOffAfterSessionCreate(provider, local, unanswered)
                val source = org.krost.unidrive.PathUploadSource(local)
                val times =
                    org.krost.unidrive.onedrive.model.FileSystemInfo(
                        java.time.Instant.ofEpochMilli(source.createdMillis ?: source.modifiedMillis).toString(),
                        java.time.Instant.ofEpochMilli(source.modifiedMillis).toString(),
                    )
                UploadReservationStore(tokenPath).run {
                    release(unanswered)
                    announce(unanswered, sent, times)
                }
                val unansweredStub = provider.getMetadata(unanswered)
                println("LIVE unanswered stub: id=${unansweredStub.id} size=${unansweredStub.size} modified=${unansweredStub.modified} sent=${times.lastModifiedDateTime}")
                assertEquals(unansweredStub.id, provider.upload(local, unanswered, existingRemoteId = null).id)

                println("LIVE listing: " + provider.listChildren(folder).joinToString { "${it.name}=${it.size}" })
            } finally {
                runCatching { provider.deletePermanently(folder) }.onFailure { println("cleanup of $folder failed: $it") }
                provider.close()
                Files.deleteIfExists(local)
            }
        }
    }
}
