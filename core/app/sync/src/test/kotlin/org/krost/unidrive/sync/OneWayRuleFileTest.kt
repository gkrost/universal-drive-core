package org.krost.unidrive.sync

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** gkrost/universal-drive-core#1782: in an upload-only pass the rule file that is on this computer applies. */
class OneWayRuleFileTest {
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private var cursor = 0
    private var settings = IgnoreSettings()

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("rule-file")
        db = StateDatabase(TestScratch.directory("rule-file-db").resolve("state.db"))
        db.initialize()
    }

    @AfterTest
    fun tearDown() = db.close()

    private class Pass(val sent: List<String>, val heldBack: List<String>, val warnings: List<String>)

    private fun pass(
        direction: SyncDirection,
        vararg items: CloudItem,
        content: Map<String, String> = emptyMap(),
        downloadsFail: Boolean = false,
        policy: ConflictPolicy = ConflictPolicy.KEEP_BOTH,
        times: Int = 1,
    ): Pass =
        runBlocking {
            val warnings = ArrayList<String>()
            val reporter =
                object : ProgressReporter by ProgressReporter.Silent {
                    override fun onWarning(message: String) { warnings += message }
                }
            val provider = FakeCloudProvider()
            items.filterNot { it.isFolder }.forEach { provider.files[it.path] = content.getValue(it.path).toByteArray() }
            provider.deltaItems = items.toList()
            provider.deltaCursor = "c-${cursor++}"
            if (downloadsFail) provider.downloadFailCount = Int.MAX_VALUE
            val engine =
                SyncEngine(
                    provider = provider,
                    db = db,
                    syncRoot = root,
                    conflictPolicy = policy,
                    reporter = reporter,
                    syncDirection = direction,
                    mirrorIgnore = settings,
                )
            runCatching { repeat(times) { engine.syncOnce() } }.onFailure { if (!downloadsFail) throw it }
            Pass(provider.uploadedPaths.filterNot { "conflict" in it }.sorted(), engine.uploadIgnore!!.heldBack().map { it.dir }, warnings)
        }

    private fun file(
        path: String,
        content: String,
        version: Long = 0,
    ) = CloudItem(
        "id-$path",
        path.substringAfterLast('/'),
        path,
        content.length.toLong(),
        false,
        Instant.parse("2026-03-28T12:00:00Z").plusSeconds(version),
        null,
        "hash-$content",
        null,
    )

    private fun folder(path: String) =
        CloudItem("id-$path", path.substringAfterLast('/'), path, 0, true, Instant.parse("2026-03-28T12:00:00Z"), null, null, null)

    private fun sync(
        rule: String,
        content: String,
        version: Long,
        direction: SyncDirection,
        downloadsFail: Boolean = false,
    ) = pass(direction, file(rule, content, version), content = mapOf(rule to content), downloadsFail = downloadsFail)

    private fun write(
        path: String,
        content: String = "new",
    ) {
        val target = root.resolve(path)
        Files.createDirectories(target.parent)
        Files.writeString(target, content)
    }

    private fun sentAfterCloudEdit(
        rule: String = "/.unidrive.ignore",
        editedHere: Boolean = false,
        vararg newFiles: String = arrayOf("new.txt"),
    ): List<String> {
        sync(rule, "*.tmp\n", 0, SyncDirection.BIDIRECTIONAL)
        if (editedHere) write(rule.drop(1), "*.mine\n")
        val first = sync(rule, "*.other\n", 60, SyncDirection.UPLOAD)
        newFiles.forEach { write(rule.drop(1).substringBeforeLast('/', "").let { dir -> if (dir.isEmpty()) it else "$dir/$it" }) }
        return (first.sent + pass(SyncDirection.UPLOAD).sent).sorted()
    }

    @Test
    fun `an upload-only pass sends new files after the rule file changed in the cloud`() =
        assertEquals(listOf("/new.txt"), sentAfterCloudEdit())

    @Test
    fun `an upload-only pass sends new files when the rule file was edited on both sides`() =
        assertEquals(listOf("/new.txt"), sentAfterCloudEdit(editedHere = true))

    @Test
    fun `an upload-only pass applies the local rules, not the cloud's newer ones`() =
        assertEquals(listOf("/new.other"), sentAfterCloudEdit(newFiles = arrayOf("new.tmp", "new.other")))

    @Test
    fun `an upload-only pass applies a local gitignore that changed in the cloud`() {
        settings = IgnoreSettings(honorGitignore = true)
        assertEquals(listOf("/new.other"), sentAfterCloudEdit("/.gitignore", newFiles = arrayOf("new.tmp", "new.other")))
    }

    @Test
    fun `an upload-only pass applies a subfolder's local rule file that changed in the cloud`() {
        Files.createDirectories(root.resolve("sub"))
        pass(SyncDirection.BIDIRECTIONAL, folder("/sub"))
        assertEquals(
            listOf("/sub/new.other"),
            sentAfterCloudEdit("/sub/.unidrive.ignore", newFiles = arrayOf("new.tmp", "new.other")),
        )
    }

    @Test
    fun `an upload-only pass holds the folder back for a rule file that was never here`() {
        val first = sync("/.unidrive.ignore", "*.tmp\n", 0, SyncDirection.UPLOAD)
        write("new.txt")
        val second = pass(SyncDirection.UPLOAD)
        assertEquals(emptyList(), first.sent + second.sent)
        assertEquals(listOf("/"), second.heldBack)
    }

    private fun assertHeldWithStub(stub: ByteArray) {
        sync("/.unidrive.ignore", "*.tmp\n", 0, SyncDirection.BIDIRECTIONAL)
        sync("/.unidrive.ignore", "*.other\n", 60, SyncDirection.UPLOAD)
        Files.write(root.resolve(".unidrive.ignore"), stub)
        write("new.tmp")
        val sent = pass(SyncDirection.UPLOAD)
        assertTrue("/new.tmp" !in sent.sent, "${sent.sent}")
        assertEquals(listOf("/"), sent.heldBack)
    }

    @Test
    fun `an upload-only pass holds the folder back for a rule file that is an empty stub`() = assertHeldWithStub(ByteArray(0))

    @Test
    fun `an upload-only pass holds the folder back for a rule file that is a zero-filled stub`() = assertHeldWithStub(ByteArray(6))

    private fun assertStillWaits(direction: SyncDirection) {
        sync("/.unidrive.ignore", "*.tmp\n", 0, SyncDirection.BIDIRECTIONAL)
        sync("/.unidrive.ignore", "*.other\n", 60, SyncDirection.UPLOAD)
        write("new.txt")
        val result = pass(direction, downloadsFail = true)
        assertEquals(emptyList(), result.sent)
        assertEquals(listOf("/"), result.heldBack)
    }

    @Test
    fun `a normal pass still holds the folder back until the changed rule file is downloaded`() =
        assertStillWaits(SyncDirection.BIDIRECTIONAL)

    @Test
    fun `a download-only pass still holds the folder back until the changed rule file is downloaded`() =
        assertStillWaits(SyncDirection.DOWNLOAD)

    private fun downloadedAfterBothEdited(rule: String = "/.unidrive.ignore"): List<String> {
        val policy = ConflictPolicy.LAST_WRITER_WINS
        val dir = rule.substringBeforeLast('/')
        if (dir.isNotEmpty()) {
            Files.createDirectories(root.resolve(dir.drop(1)))
            pass(SyncDirection.BIDIRECTIONAL, folder(dir))
        }
        sync(rule, "*.tmp\n", 0, SyncDirection.BIDIRECTIONAL)
        write(rule.drop(1), "*.mine\n")
        val names = listOf("$dir/new.mine", "$dir/new.other", "$dir/new.txt")
        val content = names.associateWith { "new" } + (rule to "*.other\n")
        pass(SyncDirection.DOWNLOAD, file(rule, "*.other\n", 60), content = content, policy = policy)
        val later =
            pass(
                SyncDirection.DOWNLOAD,
                *names.map { file(it, "new", 90) }.toTypedArray(),
                content = content,
                policy = policy,
            )
        assertEquals(emptyList(), later.heldBack)
        assertEquals("*.mine\n", Files.readString(root.resolve(rule.drop(1))))
        return names.filter { Files.exists(root.resolve(it.drop(1))) }
    }

    @Test
    fun `a download-only pass applies a waiting rule file that was edited here`() =
        assertEquals(listOf("/new.other", "/new.txt"), downloadedAfterBothEdited())

    @Test
    fun `a download-only pass applies a waiting gitignore that was edited here`() {
        settings = IgnoreSettings(honorGitignore = true)
        assertEquals(listOf("/new.other", "/new.txt"), downloadedAfterBothEdited("/.gitignore"))
    }

    @Test
    fun `a download-only pass applies a subfolder's waiting rule file that was edited here`() =
        assertEquals(listOf("/sub/new.other", "/sub/new.txt"), downloadedAfterBothEdited("/sub/.unidrive.ignore"))

    private fun assertDownloadOnlyHeldWithStub(stub: ByteArray) {
        sync("/.unidrive.ignore", "*.tmp\n", 0, SyncDirection.BIDIRECTIONAL)
        sync("/.unidrive.ignore", "*.other\n", 60, SyncDirection.UPLOAD)
        Files.write(root.resolve(".unidrive.ignore"), stub)
        val result = pass(SyncDirection.DOWNLOAD, file("/new.txt", "new", 90), content = mapOf("/new.txt" to "new"), downloadsFail = true)
        assertEquals(listOf("/"), result.heldBack)
        assertTrue(!Files.exists(root.resolve("new.txt")))
    }

    @Test
    fun `a download-only pass holds the folder back for a waiting rule file that is an empty stub`() = assertDownloadOnlyHeldWithStub(ByteArray(0))

    @Test
    fun `a download-only pass holds the folder back for a waiting rule file that is a zero-filled stub`() =
        assertDownloadOnlyHeldWithStub(ByteArray(6))

    private fun rulesEditedInTheCloud(times: Int): Pass {
        sync("/.unidrive.ignore", "*.tmp\n", 0, SyncDirection.BIDIRECTIONAL)
        return pass(SyncDirection.UPLOAD, file("/.unidrive.ignore", "*.other\n", 60), content = mapOf("/.unidrive.ignore" to "*.other\n"), times = times)
    }

    @Test
    fun `an upload-only pass says once that it applies older rules than the cloud's`() {
        val warnings = rulesEditedInTheCloud(times = 3).warnings
        assertEquals(1, warnings.size, "$warnings")
        assertTrue("/.unidrive.ignore" in warnings.single(), warnings.single())
    }

    @Test
    fun `a later upload-only run says again that the cloud's rules are newer`() {
        rulesEditedInTheCloud(times = 1)
        assertEquals(1, pass(SyncDirection.UPLOAD).warnings.size)
    }

    @Test
    fun `an upload-only pass says nothing while the rule file here is the cloud's or was edited here`() {
        sync("/.unidrive.ignore", "*.tmp\n", 0, SyncDirection.BIDIRECTIONAL)
        assertEquals(emptyList(), pass(SyncDirection.UPLOAD).warnings)
        write(".unidrive.ignore", "*.mine and more\n")
        assertEquals(emptyList(), pass(SyncDirection.UPLOAD).warnings)
    }
}
