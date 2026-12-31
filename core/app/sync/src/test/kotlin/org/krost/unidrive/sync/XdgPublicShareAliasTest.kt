package org.krost.unidrive.sync

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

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

class XdgPublicShareAliasTest {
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
}
