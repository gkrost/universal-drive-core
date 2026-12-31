package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

private val XDG_KEY_TO_ENGLISH =
    mapOf(
        "XDG_DESKTOP_DIR" to "Desktop",
        "XDG_DOWNLOAD_DIR" to "Downloads",
        "XDG_TEMPLATES_DIR" to "Templates",
        "XDG_PUBLICSHARE_DIR" to "Public",
        "XDG_DOCUMENTS_DIR" to "Documents",
        "XDG_MUSIC_DIR" to "Music",
        "XDG_PICTURES_DIR" to "Pictures",
        "XDG_VIDEOS_DIR" to "Videos",
    )

class XdgPublicShareAndCloudSpellingTest {
    private lateinit var db: StateDatabase
    private lateinit var syncRoot: Path

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("unidrive-xdg-spelling-test")
        db = StateDatabase(TestScratch.directory("unidrive-xdg-spelling-db").resolve("state.db"))
        db.initialize()
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    @Test
    fun `every XDG key maps a locale name absent from the table to the cloud's English folder`() {
        val mapped =
            XDG_KEY_TO_ENGLISH.mapValues { (key, english) ->
                XdgLocaleDirAliases.build(setOf(english), userDirsOverrides = mapOf(key to "Zzyzx")).canonicalFor("Zzyzx")
            }

        assertEquals<Map<String, String?>>(XDG_KEY_TO_ENGLISH, mapped)
    }

    @Test
    fun `a cloud folder that itself has the local name is not aliased`() {
        for ((key, english) in XDG_KEY_TO_ENGLISH) {
            val aliases = XdgLocaleDirAliases.build(setOf(english, "Zzyzx"), userDirsOverrides = mapOf(key to "Zzyzx"))

            assertNull(aliases.canonicalFor("Zzyzx"), key)
        }
    }

    @Test
    fun `an unknown XDG key maps nothing`() {
        for (key in listOf("XDG_GAMES_DIR", "XDG_SHARE_DIR", "PICTURES")) {
            val aliases = XdgLocaleDirAliases.build(XDG_KEY_TO_ENGLISH.values.toSet(), userDirsOverrides = mapOf(key to "Zzyzx"))

            assertNull(aliases.canonicalFor("Zzyzx"), key)
        }
    }

    @Test
    fun `a locale folder is aliased to the cloud's spelling of the folder`() {
        val aliases = XdgLocaleDirAliases.build(setOf("pictures"))

        assertEquals("pictures", aliases.canonicalFor("Bilder"))
        assertNull(aliases.canonicalFor("Pictures"), "another spelling of the cloud folder is not a locale alias")
    }

    @Test
    fun `the table's spelling wins when the cloud holds both spellings`() {
        for (names in listOf(listOf("Pictures", "pictures"), listOf("pictures", "Pictures"))) {
            val aliases = XdgLocaleDirAliases.build(LinkedHashSet(names))

            assertEquals("Pictures", aliases.canonicalFor("Bilder"), "$names")
        }
    }

    @Test
    fun `a lower-case cloud folder takes the local locale folder without a second cloud folder`() {
        Files.createDirectories(syncRoot.resolve("Bilder"))
        Files.write(syncRoot.resolve("Bilder/new.jpg"), ByteArray(77))
        val remote =
            mapOf(
                "/pictures" to cloudItem("/pictures", isFolder = true),
                "/pictures/cloud.jpg" to cloudItem("/pictures/cloud.jpg"),
            )
        val local = mapOf("/Bilder" to ChangeState.NEW, "/Bilder/new.jpg" to ChangeState.NEW)

        val actions = Reconciler(db, syncRoot, ConflictPolicy.KEEP_BOTH).reconcile(remote, local)

        assertTrue(actions.filterIsInstance<SyncAction.CreateRemoteFolder>().isEmpty(), "$actions")
        assertEquals(
            listOf("/pictures/new.jpg"),
            actions.filterIsInstance<SyncAction.Upload>().map { it.remoteTarget },
            "$actions",
        )
        assertEquals(
            listOf("/Bilder/cloud.jpg"),
            actions.filterIsInstance<SyncAction.DownloadContent>().map { it.path },
            "$actions",
        )
    }

    private fun cloudItem(
        path: String,
        isFolder: Boolean = false,
    ) = CloudItem(
        id = "id$path",
        name = path.substringAfterLast("/"),
        path = path,
        size = if (isFolder) 0 else 100,
        isFolder = isFolder,
        modified = Instant.parse("2026-01-01T00:00:00Z"),
        created = Instant.parse("2026-01-01T00:00:00Z"),
        hash = if (isFolder) null else "abc",
        mimeType = null,
    )
}
