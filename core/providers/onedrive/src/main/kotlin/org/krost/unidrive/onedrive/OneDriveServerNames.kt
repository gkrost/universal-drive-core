package org.krost.unidrive.onedrive

import java.security.MessageDigest
import java.text.Normalizer
import java.util.HexFormat

/**
 * Disambiguates names that collide under OneDrive's undocumented uniqueness key by appending an ASCII SHA-256 tag.
 */
internal object OneDriveServerNames {
    private const val MAX_NAME_UTF16 = 255
    private const val MAX_EXTENSION = 16
    private const val TAG = "~ud"
    private const val DIGEST_BYTES = 4

    /** Inserts `~ud<8 hex>` (SHA-256 of NFC [name]) before the extension, keeping the 255 UTF-16 unit limit. */
    fun disambiguate(name: String): String {
        val nfc = Normalizer.normalize(name, Normalizer.Form.NFC)
        val digest = MessageDigest.getInstance("SHA-256").digest(nfc.toByteArray(Charsets.UTF_8))
        val tag = TAG + HexFormat.of().formatHex(digest, 0, DIGEST_BYTES)
        val dot = nfc.lastIndexOf('.')
        val hasExtension = dot > 0 && nfc.length - dot <= MAX_EXTENSION && ' ' !in nfc.substring(dot)
        val base = if (hasExtension) nfc.substring(0, dot) else nfc
        val extension = if (hasExtension) nfc.substring(dot) else ""
        return truncated(base, MAX_NAME_UTF16 - tag.length - extension.length) + tag + extension
    }

    private fun truncated(base: String, room: Int): String {
        if (base.length <= room) return base
        var end = room
        if (end > 0 && Character.isHighSurrogate(base[end - 1])) end--
        return base.substring(0, end)
    }

    /** Lower-cased ASCII skeleton used only to label similar-name conflict candidates. */
    fun skeleton(name: String): String = name.filter { it.code < 0x80 }.lowercase()

    fun sameName(a: String, b: String): Boolean =
        Normalizer.normalize(a, Normalizer.Form.NFC).equals(Normalizer.normalize(b, Normalizer.Form.NFC), ignoreCase = true)
}
