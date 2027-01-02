package org.krost.unidrive.onedrive

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.engine.mock.toByteArray
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNull

/**
 * gkrost/universal-drive-core#1849: a small upload sends the content and then the file's time. Another device's write between
 * the two keeps its own time, and the upload answers the token of the version it created, never the other one's.
 */
class OneDriveUploadTimeGuardTest {
    /** One item. Every change moves its eTag. */
    private class Drive(
        private val namesHash: Boolean = true,
        private val blankHash: Boolean = false,
        private val omitETag: Boolean = false,
    ) {
        var content = "old"
        var time = "2026-01-01T00:00:00Z"
        private var eTag = 1
        val requests = mutableListOf<String>()
        val patchIfMatches = mutableListOf<String?>()
        var afterPut: Drive.() -> Unit = {}
        var beforePatch: Drive.() -> Unit = {}
        var failReads = false
        var patchErrorStatus: HttpStatusCode? = null

        fun token() = "\"{A},$eTag\""

        fun write(
            bytes: String,
            at: String,
        ) {
            content = bytes
            time = at
            eTag++
        }

        fun touch() {
            eTag++
        }

        private fun json(): String {
            val hashes =
                when {
                    blankHash -> """"hashes":{"quickXorHash":""}"""
                    namesHash -> """"hashes":{"quickXorHash":"hash-of-$content"}"""
                    else -> ""
                }
            val eTagField = if (omitETag) "" else """"eTag":"\"{A},$eTag\"","""
            return """{"id":"item-1","name":"doc.txt","size":${content.length},$eTagField"lastModifiedDateTime":"$time",""" +
                """"file":{$hashes},"parentReference":{"path":"/drive/root:"}}"""
        }

        suspend fun answer(
            scope: MockRequestHandleScope,
            request: HttpRequestData,
        ): HttpResponseData {
            val ifMatch = request.headers[HttpHeaders.IfMatch]
            requests += request.method.value
            if (request.method == HttpMethod.Patch) {
                patchIfMatches += ifMatch
                beforePatch()
                patchErrorStatus?.let { status ->
                    return scope.respond("""{"error":{"code":"serverError"}}""", status, JSON)
                }
            }
            val stale = ifMatch != null && ifMatch != token()
            return when {
                stale -> scope.respond("""{"error":{"code":"resourceModified"}}""", HttpStatusCode.PreconditionFailed, JSON)
                request.method == HttpMethod.Put -> {
                    write(request.body.toByteArray().decodeToString(), "2026-06-01T00:00:00Z")
                    val landed = json()
                    afterPut()
                    scope.respond(landed, HttpStatusCode.OK, JSON)
                }
                request.method == HttpMethod.Patch -> {
                    time = TIME.find(request.body.toByteArray().decodeToString())!!.groupValues[1]
                    touch()
                    scope.respond(json(), HttpStatusCode.OK, JSON)
                }
                failReads -> scope.respond("""{"error":{"code":"itemNotFound"}}""", HttpStatusCode.NotFound, JSON)
                else -> scope.respond(json(), HttpStatusCode.OK, JSON)
            }
        }
    }

    private suspend fun upload(
        drive: Drive,
        replace: Boolean = true,
    ): CloudItem {
        val dir = TestScratch.directory("ud-onedrive-time-guard")
        val engine = MockEngine { drive.answer(this, it) }
        val provider = OneDriveProvider(OneDriveConfig(tokenPath = dir), graphApi = GraphApiService(OneDriveConfig(tokenPath = dir), engine = engine, tokenProvider = { _, _ -> "token" }))
        val local = dir.resolve("doc.txt")
        Files.writeString(local, "mine")
        Files.setLastModifiedTime(local, FileTime.from(Instant.parse(MY_TIME)))
        return try {
            provider.upload(local, "/doc.txt", "item-1".takeIf { replace }, drive.token().takeIf { replace }, null)
        } finally {
            provider.close()
        }
    }

    @Test
    fun `the time is set on the version the upload created`() =
        runTest {
            val drive = Drive()
            val putToken = "\"{A},2\""

            val landed = upload(drive)

            assertEquals(listOf("PUT", "PATCH"), drive.requests)
            assertEquals(listOf<String?>(putToken), drive.patchIfMatches)
            assertEquals(MY_TIME, drive.time)
            assertEquals(drive.token(), landed.version)
        }

    @Test
    fun `another device's write right after the content keeps its time, and its token is not this upload's`() =
        runTest {
            for (replace in listOf(true, false)) {
                for (namesHash in listOf(true, false)) {
                    val drive = Drive(namesHash)
                    var mine = ""
                    drive.afterPut = {
                        mine = token()
                        write("them", THEIR_TIME)
                    }

                    val landed = upload(drive, replace)

                    assertEquals("them", drive.content)
                    assertEquals(THEIR_TIME, drive.time)
                    assertEquals(mine, landed.version)
                    assertEquals("hash-of-mine".takeIf { namesHash }, landed.hash)
                    assertFalse(landed.keptBoth, "the content landed: no second copy")
                    assertEquals(1, drive.requests.count { it == "PUT" })
                }
            }
        }

    @Test
    fun `an eTag the drive moves by itself does not cost the file its time`() =
        runTest {
            val drive = Drive()
            drive.afterPut = { touch() }

            val landed = upload(drive)

            assertEquals(MY_TIME, drive.time)
            assertEquals(drive.token(), landed.version)
            assertEquals(1, drive.requests.count { it == "PUT" })
        }

    @Test
    fun `an eTag that keeps moving ends the tries with the current token of the same content`() =
        runTest {
            val drive = Drive()
            drive.beforePatch = { touch() }

            val landed = upload(drive)

            assertEquals(3, drive.requests.count { it == "PATCH" })
            assertNotEquals(MY_TIME, drive.time)
            assertEquals("hash-of-mine", landed.hash)
            assertEquals(1, drive.requests.count { it == "PUT" })
        }

    @Test
    fun `an item that cannot be read again leaves the upload as it landed`() =
        runTest {
            val drive = Drive()
            var mine = ""
            drive.afterPut = {
                mine = token()
                touch()
                failReads = true
            }

            val landed = upload(drive)

            assertEquals(mine, landed.version)
            assertEquals(1, drive.requests.count { it == "PUT" })
        }

    @Test
    fun `a missing eTag leaves the time unset without retrying or reading again`() =
        runTest {
            val drive = Drive(omitETag = true)

            val landed = upload(drive, replace = false)

            assertEquals(listOf("PUT"), drive.requests)
            assertNull(landed.version)
            assertNotEquals(MY_TIME, drive.time)
        }

    @Test
    fun `a non-412 PATCH failure propagates without retrying`() =
        runTest {
            val drive = Drive()
            drive.patchErrorStatus = HttpStatusCode.InternalServerError

            val error = assertFailsWith<GraphApiException> { upload(drive) }

            assertEquals(500, error.statusCode)
            assertEquals(listOf("PUT", "PATCH"), drive.requests)
        }

    @Test
    fun `a blank quickXorHash does not count as matching content`() =
        runTest {
            val drive = Drive(blankHash = true)
            var mine = ""
            drive.afterPut = {
                mine = token()
                write("them", THEIR_TIME)
            }

            val landed = upload(drive)

            assertEquals("them", drive.content)
            assertEquals(THEIR_TIME, drive.time)
            assertEquals(mine, landed.version)
            assertEquals(listOf("PUT", "PATCH", "GET"), drive.requests)
        }

    private companion object {
        const val MY_TIME = "2026-02-02T02:02:02Z"
        const val THEIR_TIME = "2026-03-03T03:03:03Z"
        val TIME = Regex("\"lastModifiedDateTime\":\"([^\"]+)\"")
        val JSON = headersOf(HttpHeaders.ContentType, "application/json")
    }
}
