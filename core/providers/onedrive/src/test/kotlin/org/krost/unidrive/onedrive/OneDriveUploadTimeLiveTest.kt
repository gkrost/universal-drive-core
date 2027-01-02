package org.krost.unidrive.onedrive

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * #1849, LIVE on a OneDrive test account: a small upload keeps the file's time although its PATCH is conditional, and the drive
 * refuses a time for a version that is gone. Gated and set up as [OneDriveUnfinishedStubLiveTest].
 */
class OneDriveUploadTimeLiveTest {
    private val tokenPath: Path? = System.getenv("UNIDRIVE_LIVE_ONEDRIVE_TOKEN_DIR")?.let { Path.of(it) }

    private fun enabled(): Boolean =
        System.getenv("UNIDRIVE_INTEGRATION_TESTS")?.toBoolean() == true && tokenPath != null && Files.exists(tokenPath.resolve("token.json"))

    @Test
    fun `a small upload keeps its time, and a time for an older version is refused`() {
        if (!enabled()) return
        val provider = OneDriveProvider(OneDriveConfig(tokenPath = tokenPath!!))
        val folder = "/_bench-" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("MMdd-HHmm")) + "-time"
        val local = TestScratch.file("ud-time-live", ".txt")
        val first = Instant.parse("2026-02-02T02:02:02Z")
        val second = Instant.parse("2026-03-03T03:03:03Z")
        runBlocking {
            provider.authenticate()
            try {
                provider.createFolder(folder)
                Files.writeString(local, "first")
                Files.setLastModifiedTime(local, FileTime.from(first))
                val created = provider.upload(local, "$folder/a.txt", existingRemoteId = null)
                assertEquals(first, provider.getMetadata("$folder/a.txt").modified, "the time of a new file")

                Files.writeString(local, "second")
                Files.setLastModifiedTime(local, FileTime.from(second))
                val replaced = provider.upload(local, "$folder/a.txt", existingRemoteId = created.id, ifMatchETag = created.version)
                val listed = provider.getMetadata("$folder/a.txt")
                println("LIVE versions: created=${created.version} replaced=${replaced.version} listed=${listed.version}")
                assertEquals(second, listed.modified, "the time of a replaced file")

                assertFailsWith<RemoteConflictException> { provider.setModifiedTime(created.id, "$folder/a.txt", first, created.version) }
                assertEquals(second, provider.getMetadata("$folder/a.txt").modified, "the refused time changed nothing")
            } finally {
                runCatching { provider.deletePermanently(folder) }.onFailure { println("cleanup of $folder failed: $it") }
                provider.close()
                Files.deleteIfExists(local)
            }
        }
    }
}
