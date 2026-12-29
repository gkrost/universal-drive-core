package org.krost.unidrive.internxt

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import org.krost.unidrive.ScanContext
import org.krost.unidrive.internxt.model.FolderContentResponse
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 slice S7 (internxt group): a WARN that names a cloud path or a file name does it through `LogPath.of(...)`
 * (the per-install hash), never in clear, and carries no provider message text; the clear text and the message sit on
 * the DEBUG twin. The hash and the clear value are asserted on the very line each lands on, so a template that loses
 * its placeholder or swaps the pair fails one of the two tests.
 */
class InternxtLogPathTest {
    // ---- log capture ----------------------------------------------------------------------------------------------

    private inline fun withProviderLog(block: (ListAppender<ILoggingEvent>) -> Unit) {
        val logger = LoggerFactory.getLogger(InternxtProvider::class.java) as ch.qos.logback.classic.Logger
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
        try {
            block(appender)
        } finally {
            logger.detachAppender(appender)
            appender.stop()
        }
    }

    private fun ListAppender<ILoggingEvent>.warns() = list.filter { it.level == Level.WARN }.map { it.formattedMessage }

    private fun ListAppender<ILoggingEvent>.debugs() = list.filter { it.level == Level.DEBUG }.map { it.formattedMessage }

    private fun ListAppender<ILoggingEvent>.warnLines(marker: String) = warns().filter { marker in it }

    private fun ListAppender<ILoggingEvent>.debugLines(marker: String) = debugs().filter { marker in it }

    /** The WARN of one site: the hash is on it, the clear value and the provider message are not. */
    private fun assertWarnHashed(
        warned: List<String>,
        marker: String,
        clear: String,
        never: List<String> = emptyList(),
    ) {
        val lines = warned.filter { marker in it }
        assertTrue(lines.isNotEmpty(), "the WARN of '$marker' fired: $warned")
        for (line in lines) {
            assertFalse(clear in line, "the clear text '$clear' is not in the WARN: $line")
            assertTrue(LogPath.of(clear) in line, "the WARN names the hash of '$clear': $line")
            for (hidden in never) assertFalse(hidden in line, "'$hidden' is not in the WARN: $line")
        }
    }

    /** The DEBUG twin of one site: the clear value (and the provider message) are on it. */
    private fun assertDebugClear(
        debugged: List<String>,
        marker: String,
        clear: String,
        andAlso: List<String> = emptyList(),
    ) {
        val lines = debugged.filter { marker in it }
        assertTrue(lines.isNotEmpty(), "the DEBUG twin of '$marker' fired: $debugged")
        for (line in lines) {
            assertTrue(clear in line, "the clear text '$clear' is on the DEBUG line: $line")
            for (extra in andAlso) assertTrue(extra in line, "'$extra' is on the DEBUG line: $line")
        }
    }

    /** The clear name a DEBUG twin carries between two fixed segments of its template (conflict and archive names are provider-built). */
    private fun clearNameBetween(
        debugged: List<String>,
        marker: String,
        before: String,
        after: String,
    ): String {
        val lines = debugged.filter { marker in it }
        assertTrue(lines.isNotEmpty(), "the DEBUG twin of '$marker' fired: $debugged")
        val line = lines.single()
        val start = line.substringAfter(before)
        return start.substringBefore(after).removePrefix("'").removeSuffix("'").trim()
            .ifEmpty { error("no name between '$before' and '$after' in: $line") }
    }

    // ---- the upload flows ------------------------------------------------------------------------------------------

    private fun withDrive(
        keepOverwritten: Boolean = false,
        tune: (InternxtConfig) -> InternxtConfig = { it },
        block: suspend (UploadDrive, InternxtProvider, Path) -> Unit,
    ) =
        runTest {
            val tmp = TestScratch.directory("ud-logpath-")
            try {
                val drive = UploadDrive()
                val provider = rootedInternxtProvider(tmp, drive.engine, keepOverwritten = keepOverwritten, tune = tune)
                try {
                    block(drive, provider, tmp)
                } finally {
                    provider.close()
                }
            } finally {
                tmp.toFile().deleteRecursively()
            }
        }

    private fun local(tmp: Path, name: String = "f.bin", size: Int = 16): Path =
        tmp.resolve(name).also { Files.write(it, ByteArray(size) { (it % 251).toByte() }) }

    private val json = Json { ignoreUnknownKeys = true }

    private fun folderContentOf(text: String) = json.decodeFromString<FolderContentResponse>(text)

    /** Seeds a failed multipart upload and returns its tombstone store, hash and the tombstone read back. */
    /** A provider whose every upload goes out in parts (cutoff 0), like the multipart harness uses. */
    private val asMultipart: (InternxtConfig) -> InternxtConfig = { it.copy(uploadCutoffMb = 0, uploadChunkMb = 1, uploadConcurrency = 2) }

    /** One encrypted part that is not small and not multipart: the single-part path with its tombstone writes. */
    private val singlePartSize = 20 * 1024 * 1024

    private suspend fun seededMultipartTombstone(
        drive: UploadDrive,
        provider: InternxtProvider,
        tmp: Path,
        plain: Path,
        remotePath: String,
        doctor: (UploadTombstone) -> UploadTombstone,
    ) {
        drive.shardPutFault = { HttpStatusCode.InternalServerError }
        runCatching { provider.upload(plain, remotePath, existingRemoteId = null, onProgress = null) }
        drive.shardPutFault = null
        val store = UploadTombstoneStore(tmp.resolve("upload-tombstones"))
        val hash = UploadTombstoneStore.pathHash(plain.toAbsolutePath().toString())
        val tomb = store.read(hash) ?: error("the failed upload left its tombstone")
        store.write(hash, doctor(tomb))
    }

    // ---- gkrost/unidrive-cli#793: the 5xx create that the server committed ------------------------------------------

    @Test
    fun `a 5xx create warn names the path by hash and not in clear`() =
        withDrive { drive, provider, tmp ->
            drive.createFault = { call, _ -> HttpStatusCode.BadGateway.takeIf { call == 1 } }
            drive.storeBeforeFault = true

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "answered 502", "/report.bin")
            }
        }

    @Test
    fun `the 5xx create clear path is on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.createFault = { call, _ -> HttpStatusCode.BadGateway.takeIf { call == 1 } }
            drive.storeBeforeFault = true

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugLines("answered 502"), "answered 502", "/report.bin")
            }
        }

    // ---- UD-366: the 409 create whose listing explains nothing (InternxtNames.kt rethrows) ---------------------------

    @Test
    fun `a 409 create of an unexplained name warns the path by hash and not in clear`() =
        withDrive { drive, provider, tmp ->
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                assertFailsWith<InternxtApiException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertWarnHashed(appender.warns(), "prior file", "/report.bin")
            }
        }

    @Test
    fun `the 409 create clear path is on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                assertFailsWith<InternxtApiException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertDebugClear(appender.debugs(), "prior file", "/report.bin")
            }
        }

    // ---- UD-366: the collision that lands a conflict copy -----------------------------------------------------------

    @Test
    fun `a collision conflict-copy warn names the path by hash and not in clear`() =
        withDrive { drive, provider, tmp ->
            drive.files += UploadDriveFile("held", "report", "bin", 33, "bucket-entry-held", "root-folder-uuid")

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "collision on", "/report.bin")
            }
        }

    @Test
    fun `the collision clear path is on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.files += UploadDriveFile("held", "report", "bin", 33, "bucket-entry-held", "root-folder-uuid")

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "collision on", "/report.bin")
            }
        }

    // ---- UD-366: the conflict name the server took too ---------------------------------------------------------------

    @Test
    fun `a taken conflict name warn names it by hash and not in clear`() =
        withDrive { drive, provider, tmp ->
            drive.files += UploadDriveFile("held", "report", "bin", 33, "bucket-entry-held", "root-folder-uuid")
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 2 } }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                val name = clearNameBetween(appender.debugs(), "also taken; trying counter", "conflict name '", " also taken")
                assertWarnHashed(appender.warns(), "also taken; trying counter", name)
                assertTrue(name.startsWith("report"), "the conflict name derives from the file's name: $name")
            }
        }

    @Test
    fun `the taken conflict name is in clear on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.files += UploadDriveFile("held", "report", "bin", 33, "bucket-entry-held", "root-folder-uuid")
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 2 } }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                val name = clearNameBetween(appender.debugs(), "also taken; trying counter", "conflict name '", " also taken")
                assertTrue(name in appender.debugLines("also taken; trying counter").single(), "the clear name on the DEBUG line: ${appender.debugs()}")
            }
        }

    // ---- the create whose response was lost, and the listing that checks it -----------------------------------------

    @Test
    fun `a lost create warn names the path by hash, never the exception message`() =
        withDrive { drive, provider, tmp ->
            drive.createThrow = { call -> java.io.IOException("the server prematurely closed the connection").takeIf { call == 1 } }

            withProviderLog { appender ->
                assertFailsWith<java.io.IOException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertWarnHashed(appender.warns(), "response lost", "/report.bin", never = listOf("prematurely closed"))
            }
        }

    @Test
    fun `the lost create clear path and message are on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.createThrow = { call -> java.io.IOException("the server prematurely closed the connection").takeIf { call == 1 } }

            withProviderLog { appender ->
                assertFailsWith<java.io.IOException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertDebugClear(appender.debugs(), "response lost", "/report.bin", andAlso = listOf("prematurely closed"))
            }
        }

    @Test
    fun `a listing that cannot check the create names the path by hash and never the message`() =
        withDrive { drive, provider, tmp ->
            drive.createThrow = { call -> java.io.IOException("the server prematurely closed the connection").takeIf { call == 1 } }
            drive.contentFault = HttpStatusCode.InternalServerError

            withProviderLog { appender ->
                assertFailsWith<java.io.IOException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertWarnHashed(appender.warns(), "checks the create of", "/report.bin", never = listOf("injected"))
            }
        }

    @Test
    fun `the checking listing clear path and message are on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.createThrow = { call -> java.io.IOException("the server prematurely closed the connection").takeIf { call == 1 } }
            drive.contentFault = HttpStatusCode.InternalServerError

            withProviderLog { appender ->
                assertFailsWith<java.io.IOException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertDebugClear(appender.debugs(), "checks the create of", "/report.bin", andAlso = listOf("injected"))
            }
        }

    // ---- #485: the empty file that collides with a non-empty remote --------------------------------------------------

    @Test
    fun `an empty file collision warn names the path by hash and not in clear`() =
        withDrive { drive, provider, tmp ->
            val empty = tmp.resolve("empty.bin").also { Files.write(it, ByteArray(0)) }
            drive.files += UploadDriveFile("held", "empty", "bin", 11, "bucket-entry-held", "root-folder-uuid")

            withProviderLog { appender ->
                provider.upload(empty, "/empty.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "#485: collision on", "/empty.bin")
            }
        }

    @Test
    fun `the empty file collision clear path is on the debug line`() =
        withDrive { drive, provider, tmp ->
            val empty = tmp.resolve("empty.bin").also { Files.write(it, ByteArray(0)) }
            drive.files += UploadDriveFile("held", "empty", "bin", 11, "bucket-entry-held", "root-folder-uuid")

            withProviderLog { appender ->
                provider.upload(empty, "/empty.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "#485: collision on", "/empty.bin")
            }
        }

    // ---- the content compare against the remote copy ------------------------------------------------------------------

    @Test
    fun `a compare that cannot read the remote names the path by hash, never the message`() =
        withDrive { drive, provider, tmp ->
            // same size, another bucket entry: the bytes must decide, and the remote's bridge object is missing
            drive.files += UploadDriveFile("held", "report", "bin", 16, "bucket-entry-held", "root-folder-uuid")
            drive.bridgeObjects = mutableSetOf()

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "could not compare", "/report.bin", never = listOf("not found"))
            }
        }

    @Test
    fun `the compare clear path and message are on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.files += UploadDriveFile("held", "report", "bin", 16, "bucket-entry-held", "root-folder-uuid")
            drive.bridgeObjects = mutableSetOf()

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                val line = appender.debugLines("could not compare").single()
                assertTrue("/report.bin" in line, "the clear path on the DEBUG line: $line")
                assertTrue(line.length > "/report.bin".length, "the DEBUG line carries the message too: $line")
            }
        }

    @Test
    fun `a failed meta read shows the status on the warn and keeps the message for debug`() =
        withDrive(keepOverwritten = true) { _, provider, tmp ->
            withProviderLog { appender ->
                // the drive holds no such file: the meta read is refused, the replace after it too
                runCatching { provider.upload(local(tmp), "/report.bin", existingRemoteId = "gone-1", onProgress = null) }

                val warn = appender.warns().single { "keep_overwritten: getFileMeta" in it }
                assertTrue("InternxtApiException 404" in warn, warn)
                assertFalse("API error" in warn, warn)
                val debug = appender.debugs().single { "keep_overwritten: getFileMeta" in it }
                assertTrue("API error" in debug, debug)
            }
        }

    // ---- keep_overwritten: the archive rename -------------------------------------------------------------------------

    @Test
    fun `a refused archive rename names it by hash and never the message`() =
        withDrive(keepOverwritten = true) { drive, provider, tmp ->
            drive.files += UploadDriveFile("old-1", "report", "bin", 5, "bucket-entry-old", "root-folder-uuid")
            drive.renameFault = { HttpStatusCode.Conflict }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = "old-1", onProgress = null)
                val archiveName = clearNameBetween(appender.debugs(), "keep_overwritten: rename of", "to '", " failed")
                assertWarnHashed(appender.warns(), "keep_overwritten: rename of", archiveName, never = listOf("injected"))
                assertTrue("old-1" in appender.warnLines("keep_overwritten: rename of").single(), "the remote id stays (not a path)")
            }
        }

    @Test
    fun `the archive rename clear name and message are on the debug line`() =
        withDrive(keepOverwritten = true) { drive, provider, tmp ->
            drive.files += UploadDriveFile("old-1", "report", "bin", 5, "bucket-entry-old", "root-folder-uuid")
            drive.renameFault = { HttpStatusCode.Conflict }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = "old-1", onProgress = null)

                val archiveName = clearNameBetween(appender.debugs(), "keep_overwritten: rename of", "to '", " failed")
                val line = appender.debugLines("keep_overwritten: rename of").single()
                assertTrue(archiveName in line, "the clear name on the DEBUG line: $line")
                assertTrue("injected" in line, "the message on the DEBUG line: $line")
            }
        }

    @Test
    fun `a broken archive rename names it by hash and never the message`() =
        withDrive(keepOverwritten = true) { drive, provider, tmp ->
            drive.files += UploadDriveFile("old-1", "report", "bin", 5, "bucket-entry-old", "root-folder-uuid")
            drive.renameThrow = { call -> java.io.IOException("the server prematurely closed the connection").takeIf { call == 1 } }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = "old-1", onProgress = null)

                val archiveName = clearNameBetween(appender.debugs(), "keep_overwritten: rename of", "to '", " failed")
                assertWarnHashed(appender.warns(), "keep_overwritten: rename of", archiveName, never = listOf("prematurely closed"))
            }
        }

    @Test
    fun `the broken archive rename clear name and message are on the debug line`() =
        withDrive(keepOverwritten = true) { drive, provider, tmp ->
            drive.files += UploadDriveFile("old-1", "report", "bin", 5, "bucket-entry-old", "root-folder-uuid")
            drive.renameThrow = { call -> java.io.IOException("the server prematurely closed the connection").takeIf { call == 1 } }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = "old-1", onProgress = null)

                val line = appender.debugLines("keep_overwritten: rename of").single()
                assertTrue(clearNameBetween(appender.debugs(), "keep_overwritten: rename of", "to '", " failed") in line, "the clear name on the DEBUG line: $line")
                assertTrue("prematurely closed" in line, "the message on the DEBUG line: $line")
            }
        }

    // ---- the tombstone of an unusable resume ---------------------------------------------------------------------------

    @Test
    fun `a discarded tombstone warn names the resume key by hash and not in clear`() =
        withDrive(tune = asMultipart) { drive, provider, tmp ->
            val plain = local(tmp, "resume.bin", 3_500_000)
            seededMultipartTombstone(drive, provider, tmp, plain, "/resume.bin") { it.copy(indexBytesHex = "zz") }

            withProviderLog { appender ->
                provider.upload(plain, "/resume.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "discarding upload tombstone for", plain.toAbsolutePath().toString())
            }
        }

    @Test
    fun `the discarded tombstone clear resume key is on the debug line`() =
        withDrive(tune = asMultipart) { drive, provider, tmp ->
            val plain = local(tmp, "resume.bin", 3_500_000)
            seededMultipartTombstone(drive, provider, tmp, plain, "/resume.bin") { it.copy(indexBytesHex = "zz") }

            withProviderLog { appender ->
                provider.upload(plain, "/resume.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "discarding upload tombstone for", plain.toAbsolutePath().toString())
            }
        }

    // The guard does not flag these two INFO lines, so only a test holds their hash.
    private fun assertDiscardedAtInfo(
        marker: String,
        doctor: (UploadTombstone) -> UploadTombstone,
    ) = withDrive(tune = asMultipart) { drive, provider, tmp ->
        val plain = local(tmp, "resume.bin", 3_500_000)
        val key = plain.toAbsolutePath().toString()
        seededMultipartTombstone(drive, provider, tmp, plain, "/resume.bin", doctor)

        withProviderLog { appender ->
            provider.upload(plain, "/resume.bin", existingRemoteId = null, onProgress = null)

            val info = appender.list.filter { it.level == Level.INFO }.map { it.formattedMessage }.single { marker in it }
            assertTrue("tombstone for ${LogPath.of(key)} (" in info, "the INFO line names the resume key by hash: $info")
            assertFalse(key in info, "and not in clear: $info")
            assertDebugClear(appender.debugs(), marker, key)
        }
    }

    @Test
    fun `a tombstone of changed content is discarded with the resume key hashed at info and clear at debug`() =
        assertDiscardedAtInfo("content-fingerprint drift") { it.copy(contentFingerprintHex = "00".repeat(32)) }

    @Test
    fun `a tombstone with an unverifiable ciphertext is discarded with the resume key hashed at info and clear at debug`() =
        assertDiscardedAtInfo("with unverifiable .enc") { it.copy(encryptedSize = 1) }

    // ---- the multipart session -------------------------------------------------------------------------------------

    @Test
    fun `an unusable multipart session warn names the path by hash and not in clear`() =
        withDrive(tune = asMultipart) { drive, provider, tmp ->
            val plain = local(tmp, "parts.bin", 3_500_000)
            seededMultipartTombstone(drive, provider, tmp, plain, "/parts.bin") { tomb ->
                val mp = tomb.multipart ?: error("the failed upload was multipart: $tomb")
                tomb.copy(multipart = mp.copy(chunkSize = mp.chunkSize * 7))
            }

            withProviderLog { appender ->
                provider.upload(plain, "/parts.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "unusable multipart session", "/parts.bin")
            }
        }

    @Test
    fun `the unusable multipart session clear path is on the debug line`() =
        withDrive(tune = asMultipart) { drive, provider, tmp ->
            val plain = local(tmp, "parts.bin", 3_500_000)
            seededMultipartTombstone(drive, provider, tmp, plain, "/parts.bin") { tomb ->
                val mp = tomb.multipart ?: error("the failed upload was multipart: $tomb")
                tomb.copy(multipart = mp.copy(chunkSize = mp.chunkSize * 7))
            }

            withProviderLog { appender ->
                provider.upload(plain, "/parts.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "unusable multipart session", "/parts.bin")
            }
        }

    @Test
    fun `a 403 on presigned part urls names the path by hash and never the message`() =
        withDrive(tune = asMultipart) { drive, provider, tmp ->
            val puts = AtomicInteger()
            drive.shardPutFault = { HttpStatusCode.Forbidden.takeIf { puts.incrementAndGet() == 1 } }

            withProviderLog { appender ->
                provider.upload(local(tmp, "part403.bin", 2_500_000), "/part403.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "met a 403", "/part403.bin", never = listOf("injected"))
            }
        }

    @Test
    fun `the 403 clear path and message are on the debug line`() =
        withDrive(tune = asMultipart) { drive, provider, tmp ->
            val puts = AtomicInteger()
            drive.shardPutFault = { HttpStatusCode.Forbidden.takeIf { puts.incrementAndGet() == 1 } }

            withProviderLog { appender ->
                provider.upload(local(tmp, "part403.bin", 2_500_000), "/part403.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "met a 403", "/part403.bin", andAlso = listOf("Shard upload failed"))
            }
        }

    // ---- archive#1203: the commit record that cannot be written ------------------------------------------------------

    @Test
    fun `an unwritable commit record warn names the path by hash and never the message`() =
        withDrive { drive, provider, tmp ->
            provider.tombstoneStore.writeFailure = { tomb ->
                java.io.IOException("injected write failure").takeIf { tomb.stage == UploadTombstone.Stage.FINISH_DONE }
            }

            withProviderLog { appender ->
                provider.upload(local(tmp, "report.bin", singlePartSize), "/report.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "could not record the finished commit of", "/report.bin", never = listOf("injected write failure"))
            }
        }

    @Test
    fun `the unwritable commit record clear path and message are on the debug line`() =
        withDrive { drive, provider, tmp ->
            provider.tombstoneStore.writeFailure = { tomb ->
                java.io.IOException("injected write failure").takeIf { tomb.stage == UploadTombstone.Stage.FINISH_DONE }
            }

            withProviderLog { appender ->
                provider.upload(local(tmp, "report.bin", singlePartSize), "/report.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "could not record the finished commit of", "/report.bin", andAlso = listOf("injected write failure"))
            }
        }

    // ---- UD-368: the bulk folder create that fell back to serial ones ------------------------------------------------

    @Test
    fun `a bulk folder 409 warn names the parent path by hash and not in clear`() =
        withDrive { drive, provider, _ ->
            drive.foldersBatchFault = HttpStatusCode.Conflict

            withProviderLog { appender ->
                provider.createFolders(listOf("/alpha", "/beta"))

                val warned = appender.warnLines("bulk POST /folders returned 409")
                assertTrue(warned.isNotEmpty(), "the bulk WARN fired: ${appender.warns()}")
                assertTrue(LogPath.of("/") in warned.single(), "the WARN names the root's hash: ${warned.single()}")
                assertFalse("parent /;" in warned.single(), "the clear root is not in the WARN: ${warned.single()}")
            }
        }

    @Test
    fun `the bulk folder clear parent path is on the debug line`() =
        withDrive { drive, provider, _ ->
            drive.foldersBatchFault = HttpStatusCode.Conflict

            withProviderLog { appender ->
                provider.createFolders(listOf("/alpha", "/beta"))

                val debugged = appender.debugLines("bulk POST /folders returned 409")
                assertTrue(debugged.isNotEmpty(), "the DEBUG twin fired: ${appender.debugs()}")
                assertTrue("parent /;" in debugged.single(), "the clear root on the DEBUG line: ${debugged.single()}")
            }
        }

    // ---- the delta fallbacks ----------------------------------------------------------------------------------------

    /**
     * A server without working listings: the cursor (sync) endpoints answer 404 (unsupported, so the cursor gather
     * hands back to the offset listing), and the offset listing answers 503 (unavailable) — the fallback's own trigger.
     */
    private fun syncUnavailableEngine() =
        MockEngine { request ->
            val url = request.url.toString()
            val path = request.url.encodedPath
            val json = headersOf("Content-Type", "application/json")
            when {
                path.endsWith("/users/usage") -> respond("""{"drive":0}""", HttpStatusCode.OK, json)
                path.endsWith("/drive/files/sync") || path.endsWith("/drive/folders/sync") ->
                    respond("""{"statusCode":404}""", HttpStatusCode.NotFound, json)
                path.endsWith("/drive/folders/content/root") ->
                    respond("""{"children":[{"uuid":"inbox","plainName":"_INBOX","parentUuid":"root","status":"EXISTS"}],"files":[]}""", HttpStatusCode.OK, json)
                path.contains("/drive/folders/content/") -> respond("""{"children":[],"files":[]}""", HttpStatusCode.OK, json)
                path.endsWith("/drive/folders") || path.endsWith("/drive/files") ->
                    respond("""{"statusCode":503,"message":"listing unavailable (injected)"}""", HttpStatusCode.ServiceUnavailable, json)
                else -> respond("""{"statusCode":404}""", HttpStatusCode.NotFound, json)
            }
        }

    /** A valid offset-listing cursor: the incremental poll's position, an instant the provider rewinds a little. */
    private val cursor = "2026-05-18T10:00:00Z"

    private fun deltaProvider(engine: MockEngine): InternxtProvider {
        val payload = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString("""{"exp":9999999999}""".toByteArray())
        return InternxtProvider(
            httpClient = HttpClient(engine),
            credentials =
                org.krost.unidrive.internxt.model.InternxtCredentials(
                    jwt = "header.$payload.signature",
                    mnemonic = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about",
                    rootFolderId = "root",
                    email = "test@example.invalid",
                    bridgeUser = "bridge-user",
                    bridgeUserId = "bridge-secret",
                    bucket = "6928426c1a2316b856c9ab81",
                ),
        )
    }

    @Test
    fun `an account-wide listing fallback warn carries no message text and no clear root`() =
        runTest {
            val provider = deltaProvider(syncUnavailableEngine())
            try {
                withProviderLog { appender ->
                    provider.delta(null, null, ScanContext(null, emptyList(), { _, _ -> }))

                    val warned = appender.warnLines("falling back to the folder tree walk")
                    assertTrue(warned.isNotEmpty(), "the fallback WARN fired: ${appender.warns()}")
                    assertFalse("injected" in warned.single(), "the message text is not in the WARN: ${warned.single()}")
                }
            } finally {
                provider.close()
            }
        }

    @Test
    fun `the account-wide listing fallback message is on the debug line`() =
        runTest {
            val provider = deltaProvider(syncUnavailableEngine())
            try {
                withProviderLog { appender ->
                    provider.delta(null, null, ScanContext(null, emptyList(), { _, _ -> }))

                    val debugged = appender.debugLines("falling back to the folder tree walk")
                    assertTrue(debugged.isNotEmpty(), "the DEBUG twin fired: ${appender.debugs()}")
                    assertTrue("injected" in debugged.single(), "the message on the DEBUG line: ${debugged.single()}")
                }
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a skipped account-wide attempt warn carries no message text`() =
        runTest {
            val provider = deltaProvider(syncUnavailableEngine())
            try {
                provider.delta(null, null, ScanContext(null, emptyList(), { _, _ -> }))
                withProviderLog { appender ->
                    provider.delta(null, null, ScanContext(null, emptyList(), { _, _ -> }))

                    val warned = appender.warnLines("walking the folder tree directly")
                    assertTrue(warned.isNotEmpty(), "the skip WARN fired: ${appender.warns()}")
                    assertFalse("injected" in warned.single(), "no message text: ${warned.single()}")
                }
            } finally {
                provider.close()
            }
        }

    @Test
    fun `the skipped attempt debug twin carries the window and no clear root`() =
        runTest {
            val provider = deltaProvider(syncUnavailableEngine())
            try {
                provider.delta(null, null, ScanContext(null, emptyList(), { _, _ -> }))
                withProviderLog { appender ->
                    provider.delta(null, null, ScanContext(null, emptyList(), { _, _ -> }))

                    assertTrue(appender.debugLines("walking the folder tree directly").isNotEmpty(), "the DEBUG twin fired: ${appender.debugs()}")
                }
            } finally {
                provider.close()
            }
        }

    @Test
    fun `an incremental fallback warn hashes the scope roots and never the message`() =
        runTest {
            val provider = deltaProvider(syncUnavailableEngine())
            try {
                assertFailsWith<InternxtApiException> {
                    provider.delta(cursor, null, ScanContext(null, emptyList(), { _, _ -> }, scopeRoots = listOf("/_INBOX")))
                }
                provider.clock = { Instant.now().plus(InternxtProvider.INCREMENTAL_WALK_AFTER).plusSeconds(60) }

                withProviderLog { appender ->
                    provider.delta(cursor, null, ScanContext(null, emptyList(), { _, _ -> }, scopeRoots = listOf("/_INBOX")))

                    assertWarnHashed(appender.warns(), "walking the folder tree once", "/_INBOX", never = listOf("injected"))
                }
            } finally {
                provider.close()
            }
        }

    @Test
    fun `the incremental fallback clear roots and message are on the debug line`() =
        runTest {
            val provider = deltaProvider(syncUnavailableEngine())
            try {
                assertFailsWith<InternxtApiException> {
                    provider.delta(cursor, null, ScanContext(null, emptyList(), { _, _ -> }, scopeRoots = listOf("/_INBOX")))
                }
                provider.clock = { Instant.now().plus(InternxtProvider.INCREMENTAL_WALK_AFTER).plusSeconds(60) }

                withProviderLog { appender ->
                    provider.delta(cursor, null, ScanContext(null, emptyList(), { _, _ -> }, scopeRoots = listOf("/_INBOX")))

                    assertDebugClear(appender.debugs(), "walking the folder tree once", "/_INBOX", andAlso = listOf("injected"))
                }
            } finally {
                provider.close()
            }
        }

    // ---- the scoped walk's twin folders -----------------------------------------------------------------------------

    private fun twinTree() =
        mapOf(
            "root" to
                """{"children":[
                {"uuid":"docs-a","plainName":"docs","parentUuid":"root","status":"EXISTS"},
                {"uuid":"docs-b","plainName":"docs","parentUuid":"root","status":"EXISTS"}],
              "files":[]}""",
            "docs-a" to """{"children":[],"files":[]}""",
            "docs-b" to """{"children":[],"files":[]}""",
        )

    private fun walkTwins(log: org.slf4j.Logger) =
        runTest {
            val tree = twinTree()
            InternxtProvider.collectScopedInventoryImpl(
                getContents = { uuid -> folderContentOf(tree[uuid] ?: error("unexpected uuid $uuid")) },
                driveRootUuid = "root",
                scopeRoots = listOf("/docs"),
                scanned = AtomicInteger(),
                skipped = AtomicInteger(),
                log = log,
            )
        }

    @Test
    fun `the sync path twin warn names the root by hash and keeps the uuid ids`() {
        val logger = LoggerFactory.getLogger("InternxtLogPathTest.twins") as ch.qos.logback.classic.Logger
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
        try {
            walkTwins(logger)
            val warned = appender.warnLines("live folders share the name")
            assertTrue(warned.isNotEmpty(), "the twin WARN fired: ${appender.warns()}")
            assertFalse("/docs" in warned.single(), "the clear root is not in the WARN: ${warned.single()}")
            assertTrue(LogPath.of("/docs") in warned.single(), "the WARN names the root's hash: ${warned.single()}")
            assertTrue("docs-a" in warned.single() && "docs-b" in warned.single(), "the uuid ids stay: ${warned.single()}")
        } finally {
            logger.detachAppender(appender)
            appender.stop()
        }
    }

    @Test
    fun `the sync path twin clear root is on the debug line`() {
        val logger = LoggerFactory.getLogger("InternxtLogPathTest.twins") as ch.qos.logback.classic.Logger
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
        try {
            walkTwins(logger)
            assertDebugClear(appender.debugs(), "live folders share the name", "/docs")
        } finally {
            logger.detachAppender(appender)
            appender.stop()
        }
    }

    // ---- the staging space preflight ---------------------------------------------------------------------------------

    @Test
    fun `an unreadable staging volume warn names the path by hash and never the message`() =
        withDrive { _, provider, tmp ->
            provider.usableSpaceOf = { _ -> throw java.io.IOException("injected volume read failure") }

            withProviderLog { appender ->
                provider.upload(local(tmp, "report.bin", singlePartSize), "/report.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "cannot be read", "/report.bin", never = listOf("injected volume read failure"))
            }
        }

    @Test
    fun `the staging volume clear path and message are on the debug line`() =
        withDrive { _, provider, tmp ->
            provider.usableSpaceOf = { _ -> throw java.io.IOException("injected volume read failure") }

            withProviderLog { appender ->
                provider.upload(local(tmp, "report.bin", singlePartSize), "/report.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "cannot be read", "/report.bin", andAlso = listOf("injected volume read failure"))
            }
        }

    // ---- the create-collision classification (InternxtNames.kt) ------------------------------------------------------

    @Test
    fun `a 409 with a same-named live folder is refused and names the path by hash`() =
        withDrive { drive, provider, tmp ->
            drive.folders += UploadDriveFolder("folder-held", "report.bin", "root-folder-uuid")
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                assertFailsWith<InternxtApiException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertWarnHashed(appender.warns(), "holds a folder of that name", "/report.bin")
            }
        }

    @Test
    fun `the same-named folder refusal clear path is on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.folders += UploadDriveFolder("folder-held", "report.bin", "root-folder-uuid")
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                assertFailsWith<InternxtApiException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertDebugClear(appender.debugs(), "holds a folder of that name", "/report.bin")
            }
        }

    @Test
    fun `a case-form near miss runs the identity check and names the path by hash`() =
        withDrive { drive, provider, tmp ->
            drive.files += UploadDriveFile("near", "Report", "bin", 33, "bucket-entry-near", "root-folder-uuid")
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "another case form", "/report.bin")
            }
        }

    @Test
    fun `the case-form near miss clear path is on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.files += UploadDriveFile("near", "Report", "bin", 33, "bucket-entry-near", "root-folder-uuid")
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "another case form", "/report.bin")
            }
        }

    private val trashedHolderBody: String =
        """{"children":[],"files":[
            {"uuid":"dead","plainName":"report","type":"bin","size":"16","fileId":"bucket-entry-dead",
             "bucket":"6928426c1a2316b856c9ab81","folderUuid":"root-folder-uuid","status":"TRASHED",
             "creationTime":"2026-10-01T10:00:00.000Z","modificationTime":"2026-10-01T10:00:00.000Z",
             "updatedAt":"2026-10-01T10:00:00.000Z"}]}"""

    @Test
    fun `a trashed holder of the name keeps both and names the path by hash`() =
        withDrive { drive, provider, tmp ->
            drive.contentBody = { folder -> trashedHolderBody.takeIf { folder == "root-folder-uuid" } }
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertWarnHashed(appender.warns(), "non-live (trashed) item(s)", "/report.bin")
            }
        }

    @Test
    fun `the trashed holder clear path is on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.contentBody = { folder -> trashedHolderBody.takeIf { folder == "root-folder-uuid" } }
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null)

                assertDebugClear(appender.debugs(), "non-live (trashed) item(s)", "/report.bin")
            }
        }

    @Test
    fun `a 409 the listing cannot explain is rethrown and names the path by hash`() =
        withDrive { drive, provider, tmp ->
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                assertFailsWith<InternxtApiException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertWarnHashed(appender.warns(), "holds no live exact match", "/report.bin")
            }
        }

    @Test
    fun `the unexplained 409 clear path is on the debug line`() =
        withDrive { drive, provider, tmp ->
            drive.createFault = { call, _ -> HttpStatusCode.Conflict.takeIf { call == 1 } }

            withProviderLog { appender ->
                assertFailsWith<InternxtApiException> { provider.upload(local(tmp), "/report.bin", existingRemoteId = null, onProgress = null) }

                assertDebugClear(appender.debugs(), "holds no live exact match", "/report.bin")
            }
        }
}
