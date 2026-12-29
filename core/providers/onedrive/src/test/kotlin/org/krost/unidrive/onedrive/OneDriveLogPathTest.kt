package org.krost.unidrive.onedrive

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.toByteArray
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.NameRefusedException
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.onedrive.model.Token
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertIs
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 (S7, `providers` group, onedrive): every WARN that names a cloud path, a file name or the local
 * token path names it only as its `LogPath` hash; the clear text and the full message stay on the DEBUG
 * line beside each WARN. The tests run on `LogPath`'s per-process fallback key — no [LogPath.use] here.
 */
class OneDriveLogPathTest {
    private lateinit var tmp: Path
    private val json = headersOf(HttpHeaders.ContentType, "application/json")

    private val appenders = mutableMapOf<Class<*>, ListAppender<ILoggingEvent>>()

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("onedrive-logpath")
        appenders[TokenManager::class.java] = attach(TokenManager::class.java)
        appenders[OneDriveProvider::class.java] = attach(OneDriveProvider::class.java)
        appenders[GraphApiService::class.java] = attach(GraphApiService::class.java)
        appenders[OneDriveNameFolds::class.java] = attach(OneDriveNameFolds::class.java)
    }

    @AfterTest
    fun tearDown() {
        appenders.forEach { (type, appender) ->
            (LoggerFactory.getLogger(type) as Logger).detachAppender(appender)
            appender.stop()
        }
        tmp.toFile().deleteRecursively()
    }

    private fun attach(type: Class<*>): ListAppender<ILoggingEvent> {
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        (LoggerFactory.getLogger(type) as Logger).addAppender(appender)
        return appender
    }

    private fun line(
        type: Class<*>,
        level: String,
        prefix: String,
    ): String {
        val appender = appenders.getValue(type)
        return appender.list
            .firstOrNull { it.level.levelStr == level && it.formattedMessage.startsWith(prefix) }
            ?.formattedMessage
            ?: error("no $level starting '$prefix'; got ${appender.list.map { "${it.level}: ${it.formattedMessage}" }}")
    }

    private fun config() = OneDriveConfig(tokenPath = tmp.resolve("token"))

    private fun providerWith(engine: MockEngine): OneDriveProvider {
        val api = GraphApiService(config = config(), httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" })
        return OneDriveProvider(config(), graphApi = api)
    }

    private fun local(name: String = "src.bin", content: String = "hello"): Path =
        TestScratch.file(tmp, name, ".bin").also { Files.write(it, content.toByteArray()) }

    // ── TokenManager: the save of the refreshed token fails ─────────────────────────────────

    private fun tokenManager(): Pair<TokenManager, Path> {
        // A regular file where the token file should be: every save fails, deterministically.
        val blocked = TestScratch.file(tmp, "blocked", ".json")
        val engine =
            MockEngine { _ ->
                respond(
                    content =
                        """{"access_token":"${"B".repeat(64)}","token_type":"Bearer",""" +
                            """"expires_in":3600,"refresh_token":"${"n".repeat(80)}"}""",
                    status = HttpStatusCode.OK,
                    headers = json,
                )
            }
        val cfg = OneDriveConfig(tokenPath = blocked)
        val manager = TokenManager(cfg, OAuthService(cfg, httpClient = HttpClient(engine)))
        manager.token =
            Token(
                accessToken = "A".repeat(64),
                tokenType = "Bearer",
                expiresAt = System.currentTimeMillis() + 1_000,
                refreshToken = "r".repeat(80),
                scope = "openid Files.ReadWrite.All",
            )
        return manager to blocked
    }

    @Test
    fun `a failed token save warns with the path hash and no clear path`() =
        runTest {
            val (manager, blocked) = tokenManager()

            manager.getValidToken(forceRefresh = true)

            val warn = line(TokenManager::class.java, "WARN", "The refreshed token could not be saved")
            assertFalse(warn.contains(blocked.toString()), warn)
            assertTrue(warn.contains(LogPath.of(blocked)), warn)
        }

    @Test
    fun `a failed token save names the path and the message at debug`() =
        runTest {
            val (manager, blocked) = tokenManager()

            manager.getValidToken(forceRefresh = true)

            val debug = line(TokenManager::class.java, "DEBUG", "The refreshed token could not be saved")
            assertTrue(debug.contains(blocked.toString()), debug)
        }

    // ── OneDriveProvider: the name refusals name the path twice (asked and landed) ──────────

    @Test
    fun `a similar name landing warns with both path hashes and no clear path`() =
        runTest {
            // A name OneDrive folds onto a sibling's ("g2-c-ⵜ.txt" = "g2-c-ꕙ.txt"): the create is refused.
            val asked = "/african/g2-c-ꕙ.txt"
            val sibling = "g2-c-ⵜ.txt"
            val graph =
                SimilarNameGraph().also {
                    it.seed("/african", isFolder = true)
                    it.seed("/african/$sibling", bytes = "old".toByteArray())
                }
            val api = GraphApiService(config = config(), httpClient = graph.client(), tokenProvider = { _, _ -> "test-token" })
            val provider = OneDriveProvider(config(), graphApi = api)

            provider.upload(local(), asked, existingRemoteId = null)
            provider.close()

            val serverPath = "/african/${OneDriveServerNames.disambiguate("g2-c-ꕙ.txt")}"
            val warn = line(OneDriveProvider::class.java, "WARN", "OneDrive refuses the name of")
            assertFalse(warn.contains("african"), warn)
            assertFalse(warn.contains("ꕙ"), warn)
            assertFalse(warn.contains("ⵜ"), warn)
            assertTrue(warn.contains(LogPath.of(asked)), warn)
            assertTrue(warn.contains(LogPath.of(serverPath)), warn)
        }

    @Test
    fun `a similar name landing names both paths at debug`() =
        runTest {
            val asked = "/african/g2-c-ꕙ.txt"
            val sibling = "g2-c-ⵜ.txt"
            val graph =
                SimilarNameGraph().also {
                    it.seed("/african", isFolder = true)
                    it.seed("/african/$sibling", bytes = "old".toByteArray())
                }
            val api = GraphApiService(config = config(), httpClient = graph.client(), tokenProvider = { _, _ -> "test-token" })
            val provider = OneDriveProvider(config(), graphApi = api)

            provider.upload(local(), asked, existingRemoteId = null)
            provider.close()

            val serverPath = "/african/${OneDriveServerNames.disambiguate("g2-c-ꕙ.txt")}"
            val debug = line(OneDriveProvider::class.java, "DEBUG", "OneDrive refuses the name of")
            assertTrue(debug.contains(asked), debug)
            assertTrue(debug.contains(serverPath), debug)
        }

    @Test
    fun `a refused folder name warns with the path and name hashes and no clear name`() =
        runTest {
            val asked = "/african/ߒ"
            val graph =
                SimilarNameGraph().also {
                    it.seed("/african", isFolder = true)
                    it.seed("/african/አአ", isFolder = true)
                }
            val api = GraphApiService(config = config(), httpClient = graph.client(), tokenProvider = { _, _ -> "test-token" })
            val provider = OneDriveProvider(config(), graphApi = api)

            provider.createFolder(asked)
            provider.close()

            val serverName = OneDriveServerNames.disambiguate("ߒ")
            val warn = line(OneDriveProvider::class.java, "WARN", "OneDrive refuses the folder name")
            assertFalse(warn.contains("african"), warn)
            assertFalse(warn.contains("ߒ"), warn)
            assertFalse(warn.contains(serverName), warn)
            assertTrue(warn.contains(LogPath.of("/african")), warn)
            assertTrue(warn.contains(LogPath.of("ߒ")), warn)
            assertTrue(warn.contains(LogPath.of(serverName)), warn)
        }

    @Test
    fun `a refused folder name names the path and the names at debug`() =
        runTest {
            val asked = "/african/ߒ"
            val graph =
                SimilarNameGraph().also {
                    it.seed("/african", isFolder = true)
                    it.seed("/african/አአ", isFolder = true)
                }
            val api = GraphApiService(config = config(), httpClient = graph.client(), tokenProvider = { _, _ -> "test-token" })
            val provider = OneDriveProvider(config(), graphApi = api)

            provider.createFolder(asked)
            provider.close()

            val serverName = OneDriveServerNames.disambiguate("ߒ")
            val debug = line(OneDriveProvider::class.java, "DEBUG", "OneDrive refuses the folder name")
            assertTrue(debug.contains("/african/ߒ"), debug)
            assertTrue(debug.contains(serverName), debug)
        }

    // ── OneDriveProvider: the replace and collision WARNs name the path ─────────────────────

    /** A replace whose PUT answers [status], the keep-both rename after it landing normally. */
    private fun replaceEngine(
        replaceStatus: HttpStatusCode,
        replaceBody: String,
    ): MockEngine =
        MockEngine { request ->
            when {
                request.method == HttpMethod.Put && request.url.encodedPath.endsWith("/content") -> {
                    val cb = request.url.parameters["@microsoft.graph.conflictBehavior"]
                    if (cb == "rename") {
                        respond("""{"id":"kept-id","name":"doc 1.txt","size":5,"file":{},"parentReference":{"path":"/drive/root:"}}""", HttpStatusCode.OK, json)
                    } else {
                        respond(replaceBody, replaceStatus, json)
                    }
                }
                request.method == HttpMethod.Get && request.url.encodedPath.endsWith("/children") ->
                    respond("""{"value":[{"id":"existing-id","name":"doc.txt","size":1,"file":{}}]}""", HttpStatusCode.OK, json)
                request.method == HttpMethod.Get ->
                    respond("""{"id":"busy-id","name":"doc.txt","size":99,"file":{},"parentReference":{"path":"/drive/root:"}}""", HttpStatusCode.OK, json)
                else ->
                    respond("""{"id":"x","name":"x","size":0,"file":{},"parentReference":{"path":"/drive/root:"}}""", HttpStatusCode.OK, json)
            }
        }

    @Test
    fun `a 412 replace warns with the path hash and no clear path`() =
        runTest {
            val provider =
                providerWith(
                    replaceEngine(
                        HttpStatusCode.PreconditionFailed,
                        """{"error":{"code":"conditionFailed","message":"precondition failed"}}""",
                    ),
                )

            provider.upload(local(), "/doc.txt", existingRemoteId = "ex-id", ifMatchETag = "a")
            provider.close()

            val warn = line(OneDriveProvider::class.java, "WARN", "#291: OneDrive replace of")
            assertFalse(warn.contains("doc.txt"), warn)
            assertTrue(warn.contains(LogPath.of("/doc.txt")), warn)
        }

    @Test
    fun `a 412 replace names the path at debug`() =
        runTest {
            val provider =
                providerWith(
                    replaceEngine(
                        HttpStatusCode.PreconditionFailed,
                        """{"error":{"code":"conditionFailed","message":"precondition failed"}}""",
                    ),
                )

            provider.upload(local(), "/doc.txt", existingRemoteId = "ex-id", ifMatchETag = "a")
            provider.close()

            val debug = line(OneDriveProvider::class.java, "DEBUG", "#291: OneDrive replace of")
            assertTrue(debug.contains("/doc.txt"), debug)
        }

    @Test
    fun `a nameAlreadyExists replace warns with the path hash and no clear path`() =
        runTest {
            val provider =
                providerWith(
                    replaceEngine(
                        HttpStatusCode.Conflict,
                        """{"error":{"code":"nameAlreadyExists","message":"Name already exists"}}""",
                    ),
                )

            assertFailsWith<GraphApiException> {
                provider.upload(local(), "/doc.txt", existingRemoteId = "ex-id", ifMatchETag = "a")
            }
            provider.close()

            val warn = line(OneDriveProvider::class.java, "WARN", "UD-307: OneDrive rejected")
            assertFalse(warn.contains("doc.txt"), warn)
            assertTrue(warn.contains(LogPath.of("/doc.txt")), warn)
        }

    @Test
    fun `a nameAlreadyExists replace names the path at debug`() =
        runTest {
            val provider =
                providerWith(
                    replaceEngine(
                        HttpStatusCode.Conflict,
                        """{"error":{"code":"nameAlreadyExists","message":"Name already exists"}}""",
                    ),
                )

            assertFailsWith<GraphApiException> {
                provider.upload(local(), "/doc.txt", existingRemoteId = "ex-id", ifMatchETag = "a")
            }
            provider.close()

            val debug = line(OneDriveProvider::class.java, "DEBUG", "UD-307: OneDrive rejected")
            assertTrue(debug.contains("/doc.txt"), debug)
        }

    @Test
    fun `a create collision warns with the path hash and no clear path`() =
        runTest {
            val provider = providerWith(replaceEngine(HttpStatusCode.Conflict, """{"error":{"code":"nameAlreadyExists","message":"name exists"}}"""))

            provider.upload(local(), "/doc.txt", existingRemoteId = null)
            provider.close()

            val warn = line(OneDriveProvider::class.java, "WARN", "UD-366: create-collision on")
            assertFalse(warn.contains("doc.txt"), warn)
            assertTrue(warn.contains(LogPath.of("/doc.txt")), warn)
        }

    @Test
    fun `a create collision names the path at debug`() =
        runTest {
            val provider = providerWith(replaceEngine(HttpStatusCode.Conflict, """{"error":{"code":"nameAlreadyExists","message":"name exists"}}"""))

            provider.upload(local(), "/doc.txt", existingRemoteId = null)
            provider.close()

            val debug = line(OneDriveProvider::class.java, "DEBUG", "UD-366: create-collision on")
            assertTrue(debug.contains("/doc.txt"), debug)
        }

    // ── OneDriveProvider: the empty item that changed mid-completion ────────────────────────

    /** The chunked create of `empty.txt` collides with the empty item the reservation holds. */
    private fun emptyItemEngine(): MockEngine =
        MockEngine { request ->
            when {
                request.method == HttpMethod.Post && request.url.encodedPath.endsWith("/createUploadSession") -> {
                    val body = request.body.toByteArray().toString(Charsets.UTF_8)
                    when (Regex("""conflictBehavior":"(\w+)"""").find(body)?.groupValues?.get(1)) {
                        "fail" ->
                            respond("""{"error":{"code":"nameAlreadyExists","message":"name exists"}}""", HttpStatusCode.Conflict, json)
                        "replace" ->
                            respond("""{"error":{"code":"conditionFailed","message":"precondition failed"}}""", HttpStatusCode.PreconditionFailed, json)
                        else ->
                            respond("""{"uploadUrl":"https://upload.example/chunk","expirationDateTime":"2030-01-01T00:00:00Z"}""", HttpStatusCode.OK, json)
                    }
                }
                request.method == HttpMethod.Post && request.url.encodedPath.endsWith("/children") ->
                    respond("""{"error":{"code":"nameAlreadyExists","message":"Name already exists"}}""", HttpStatusCode.Conflict, json)
                request.method == HttpMethod.Put && request.url.toString() == "https://upload.example/chunk" ->
                    respond("""{"id":"kept-id","name":"empty 1.txt","size":${5 * 1024 * 1024},"file":{},"parentReference":{"path":"/drive/root:"}}""", HttpStatusCode.Created, json)
                request.method == HttpMethod.Get && request.url.encodedPath.endsWith("/children") ->
                    respond("""{"value":[{"id":"other-id","name":"empty.txt","size":1,"file":{}}]}""", HttpStatusCode.OK, json)
                request.method == HttpMethod.Get ->
                    respond("""{"id":"empty-id","name":"empty.txt","size":0,"file":{},"eTag":"e1","parentReference":{"path":"/drive/root:"}}""", HttpStatusCode.OK, json)
                else ->
                    respond("""{"id":"x","name":"x","size":0,"file":{},"parentReference":{"path":"/drive/root:"}}""", HttpStatusCode.OK, json)
            }
        }

    @Test
    fun `an empty item that changed mid completion warns with the path hash and no clear path`() =
        runTest {
            val cfg = config()
            val api = GraphApiService(config = cfg, httpClient = HttpClient(emptyItemEngine()), tokenProvider = { _, _ -> "test-token" })
            val provider = OneDriveProvider(cfg, graphApi = api)
            api.uploadReservations.record("/empty.txt", "empty-id")

            // The empty-item completion runs on the chunked ladder only, so the file must be a large one.
            val big = TestScratch.file(tmp, "empty", ".bin").also { Files.write(it, ByteArray(5 * 1024 * 1024) { 6 }) }
            provider.upload(big, "/empty.txt", existingRemoteId = null)
            provider.close()

            val warn = line(OneDriveProvider::class.java, "WARN", "The empty item at")
            assertFalse(warn.contains("empty.txt"), warn)
            assertTrue(warn.contains(LogPath.of("/empty.txt")), warn)
        }

    @Test
    fun `an empty item that changed mid completion names the path at debug`() =
        runTest {
            val cfg = config()
            val api = GraphApiService(config = cfg, httpClient = HttpClient(emptyItemEngine()), tokenProvider = { _, _ -> "test-token" })
            val provider = OneDriveProvider(cfg, graphApi = api)
            api.uploadReservations.record("/empty.txt", "empty-id")

            // The empty-item completion runs on the chunked ladder only, so the file must be a large one.
            val big = TestScratch.file(tmp, "empty", ".bin").also { Files.write(it, ByteArray(5 * 1024 * 1024) { 6 }) }
            provider.upload(big, "/empty.txt", existingRemoteId = null)
            provider.close()

            val debug = line(OneDriveProvider::class.java, "DEBUG", "The empty item at")
            assertTrue(debug.contains("/empty.txt"), debug)
        }

    // ── OneDriveProvider: the shared entry and the orphaned delta item ──────────────────────

    private fun goneFolderEngine(): MockEngine =
        MockEngine { request ->
            val path = request.url.encodedPath
            when {
                path.endsWith("/delta") ->
                    respond(
                        """{"value":""" +
                            """[{"id":"R","name":"root","folder":{},"root":{},"parentReference":{"driveId":"b!drive"}},""" +
                            """{"id":"F","name":"report.txt","size":12,"file":{},"parentReference":{"id":"GONE","driveId":"b!drive"}}],""" +
                            """"@odata.deltaLink":"https://graph.microsoft.com/v1.0/me/drive/root/delta?token=NEXT"}""",
                        HttpStatusCode.OK,
                        json,
                    )
                path.contains("/items/") ->
                    respond("""{"error":{"code":"itemNotFound","message":"gone"}}""", HttpStatusCode.NotFound, json)
                else -> respond("""{"error":{"code":"x","message":"unhandled $path"}}""", HttpStatusCode.BadRequest, json)
            }
        }

    @Test
    fun `a delta item below a gone folder warns with the name hash and no clear name`() =
        runTest {
            val provider = providerWith(goneFolderEngine())

            provider.delta(null)
            provider.close()

            val warn = line(OneDriveProvider::class.java, "WARN", "Delta item")
            assertFalse(warn.contains("report.txt"), warn)
            assertTrue(warn.contains(LogPath.of("report.txt")), warn)
        }

    @Test
    fun `a delta item below a gone folder names the file at debug`() =
        runTest {
            val provider = providerWith(goneFolderEngine())

            provider.delta(null)
            provider.close()

            val debug = line(OneDriveProvider::class.java, "DEBUG", "Delta item")
            assertTrue(debug.contains("report.txt"), debug)
        }

    // ── GraphApiService: the upload session cancel ──────────────────────────────────────────

    private val storedUrl = "https://upload.example/stored-session"
    private val freshUrl = "https://upload.example/fresh-session"
    private val fileSize = 5L * 1024 * 1024

    private fun cancelEngine(cancel: suspend io.ktor.client.engine.mock.MockRequestHandleScope.() -> io.ktor.client.request.HttpResponseData): MockEngine =
        MockEngine { request ->
            val url = request.url.toString()
            when {
                request.method == HttpMethod.Post && request.url.encodedPath.endsWith("/createUploadSession") ->
                    respond("""{"uploadUrl":"$freshUrl","expirationDateTime":"2030-01-01T00:00:00Z"}""", HttpStatusCode.OK, json)
                request.method == HttpMethod.Delete && url.startsWith("https://upload.example/") -> cancel()
                request.method == HttpMethod.Put && url == freshUrl ->
                    respond("""{"id":"big-id","name":"big.bin","size":$fileSize,"eTag":"e","file":{},"parentReference":{"path":"/drive/root:"}}""", HttpStatusCode.Created, json)
                else -> respond("{}", HttpStatusCode.OK, json)
            }
        }

    private fun cancelService(engine: MockEngine): GraphApiService =
        GraphApiService(config = config(), httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" })

    /** Seeds the stored upload session the upload completes into and then cancels at its URL. */
    private fun seedStoredSession(local: Path) {
        UploadSessionStore(tmp.resolve("token")).put(
            "/big.bin",
            storedUrl,
            java.time.Instant.now().plusSeconds(3600),
            localSize = Files.size(local) + 1,
            localMtimeMillis = Files.getLastModifiedTime(local).toMillis(),
            ifMatchETag = null,
            conflictBehavior = "fail",
        )
    }

    @Test
    fun `a failed upload session cancel warns with the path hash and no clear path`() =
        runTest {
            val local = TestScratch.file(tmp, "big", ".bin").also { Files.write(it, ByteArray(fileSize.toInt()) { 6 }) }
            seedStoredSession(local)
            val service = cancelService(cancelEngine { throw java.io.IOException("connection reset") })

            service.uploadLargeFile(local, "/big.bin", conflictBehavior = "fail")
            service.close()

            val warn = line(GraphApiService::class.java, "WARN", "Cancelling the upload session of")
            assertFalse(warn.contains("big.bin"), warn)
            assertTrue(warn.contains(LogPath.of("/big.bin")), warn)
        }

    @Test
    fun `a failed upload session cancel names the path and the message at debug`() =
        runTest {
            val local = TestScratch.file(tmp, "big", ".bin").also { Files.write(it, ByteArray(fileSize.toInt()) { 6 }) }
            seedStoredSession(local)
            val service = cancelService(cancelEngine { throw java.io.IOException("connection reset") })

            service.uploadLargeFile(local, "/big.bin", conflictBehavior = "fail")
            service.close()

            val debug = line(GraphApiService::class.java, "DEBUG", "Cancelling the upload session of")
            assertTrue(debug.contains("/big.bin"), debug)
            assertTrue(debug.contains("connection reset"), debug)
        }

    @Test
    fun `a refused upload session cancel warns with the path hash and no clear path`() =
        runTest {
            val local = TestScratch.file(tmp, "big", ".bin").also { Files.write(it, ByteArray(fileSize.toInt()) { 6 }) }
            seedStoredSession(local)
            val service =
                cancelService(
                    cancelEngine {
                        respond("", HttpStatusCode.Forbidden, json)
                    },
                )

            service.uploadLargeFile(local, "/big.bin", conflictBehavior = "fail")
            service.close()

            val warn = line(GraphApiService::class.java, "WARN", "Cancelling the upload session of")
            assertFalse(warn.contains("big.bin"), warn)
            assertTrue(warn.contains(LogPath.of("/big.bin")), warn)
        }

    @Test
    fun `a refused upload session cancel names the path at debug`() =
        runTest {
            val local = TestScratch.file(tmp, "big", ".bin").also { Files.write(it, ByteArray(fileSize.toInt()) { 6 }) }
            seedStoredSession(local)
            val service =
                cancelService(
                    cancelEngine {
                        respond("", HttpStatusCode.Forbidden, json)
                    },
                )

            service.uploadLargeFile(local, "/big.bin", conflictBehavior = "fail")
            service.close()

            val debug = line(GraphApiService::class.java, "DEBUG", "Cancelling the upload session of")
            assertTrue(debug.contains("/big.bin"), debug)
        }

    // ── OneDriveNameFolds: the fold the key does not know ───────────────────────────────────

    @Test
    fun `a fold the key does not know warns with the path hash and no clear names`() =
        runTest {
            val service = GraphApiService(config = config(), httpClient = HttpClient(MockEngine { respond("{}", HttpStatusCode.OK, json) }), tokenProvider = { _, _ -> "t" })

            assertFailsWith<NameRefusedException> {
                service.refuseFoldedName("/fold/Report.txt", GraphApiException("name already exists", statusCode = 409), list = { listOf(org.krost.unidrive.onedrive.model.DriveItem(id = "u1", name = "unrelated.txt")) })
            }
            service.close()

            val warn = line(OneDriveNameFolds::class.java, "WARN", "OneDrive answered 409 for")
            assertFalse(warn.contains("Report.txt"), warn)
            assertFalse(warn.contains("unrelated.txt"), warn)
            assertTrue(warn.contains(LogPath.of("/fold/Report.txt")), warn)
        }

    @Test
    fun `a fold the key does not know names the path and the siblings at debug`() =
        runTest {
            val service = GraphApiService(config = config(), httpClient = HttpClient(MockEngine { respond("{}", HttpStatusCode.OK, json) }), tokenProvider = { _, _ -> "t" })

            assertFailsWith<NameRefusedException> {
                service.refuseFoldedName("/fold/Report.txt", GraphApiException("name already exists", statusCode = 409), list = { listOf(org.krost.unidrive.onedrive.model.DriveItem(id = "u1", name = "unrelated.txt")) })
            }
            service.close()

            val debug = line(OneDriveNameFolds::class.java, "DEBUG", "OneDrive answered 409 for")
            assertTrue(debug.contains("/fold/Report.txt"), debug)
            assertTrue(debug.contains("unrelated.txt"), debug)
        }
}
