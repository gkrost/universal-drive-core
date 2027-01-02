package org.krost.unidrive.xtra

import com.google.crypto.tink.subtle.AesSiv
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Path
import java.util.HexFormat
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class XtraNameCodecTest {
    private val hex = HexFormat.of()

    private fun testCodec(threshold: Int = XtraNameCodec.DEFAULT_SHORTEN_THRESHOLD): XtraNameCodec {
        val dir: Path = TestScratch.directory("xtra-name-codec")
        val ks = XtraSymmetricKeyStore(dir.resolve("xtra-sym.key"))
        ks.generate("testpassphrase123".toCharArray())
        return XtraNameCodec(XtraNameKeys.deriveFrom(ks), shortenThreshold = threshold)
    }

    @Test
    fun `aes siv matches rfc 5297 appendix a1 vector`() {
        val key = hex.parseHex("fffefdfcfbfaf9f8f7f6f5f4f3f2f1f0f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")
        val ad = hex.parseHex("101112131415161718191a1b1c1d1e1f2021222324252627")
        val plaintext = hex.parseHex("112233445566778899aabbccddee")
        val expected = hex.parseHex("85632d07c6e8f37f950acd320a2ecc9340c02b9690c4dc04daef7f6afe5c")
        val siv = AesSiv(key)
        assertContentEquals(expected, siv.encryptDeterministically(plaintext, ad))
        assertContentEquals(plaintext, siv.decryptDeterministically(expected, ad))
    }

    @Test
    fun `hkdf derives distinct subkeys from symmetric master key`() {
        val dir: Path = TestScratch.directory("xtra-name-hkdf")
        val ks = XtraSymmetricKeyStore(dir.resolve("xtra-sym.key"))
        ks.generate("testpassphrase123".toCharArray())
        val keys = XtraNameKeys.deriveFrom(ks)
        assertEquals(32, keys.encKey.size)
        assertEquals(32, keys.macKey.size)
        assertEquals(32, keys.dirIdKey.size)
        assertFalse(keys.encKey.contentEquals(keys.macKey))
        assertFalse(keys.encKey.contentEquals(keys.dirIdKey))
        assertFalse(keys.macKey.contentEquals(keys.dirIdKey))
    }

    @Test
    fun `nfc normalization makes unicode twins produce identical ciphertexts`() {
        val codec = testCodec()
        val nfc = "caf\u00e9.txt"
        val nfd = "cafe\u0301.txt"
        val encNfc = codec.encryptName(nfc, "parent-1")
        val encNfd = codec.encryptName(nfd, "parent-1")
        assertEquals(encNfc, encNfd)
        assertTrue(encNfc.endsWith(".c9r"))
        assertEquals(nfc, codec.decryptName(encNfc, "parent-1"))
    }

    @Test
    fun `identical names in different folders produce distinct ciphertexts`() {
        val codec = testCodec()
        val a = codec.encryptName("report.pdf", "dir-a")
        val b = codec.encryptName("report.pdf", "dir-b")
        assertNotEquals(a, b)
        assertFailsWith<XtraNameFormatException> {
            codec.decryptName(a, "dir-b")
        }
    }

    @Test
    fun `bucket path uses flat two level base32 layout`() {
        val codec = testCodec()
        val rootBucket = codec.bucketPath(XtraNameCodec.ROOT_DIR_ID)
        assertTrue(Regex("""^d/[A-Z2-7]{2}/[A-Z2-7]{30}$""").matches(rootBucket), "unexpected bucket: $rootBucket")
        assertEquals(rootBucket, codec.bucketPath(XtraNameCodec.ROOT_DIR_ID))
        assertNotEquals(rootBucket, codec.bucketPath("550e8400-e29b-41d4-a716-446655440000"))
    }

    @Test
    fun `long name shortens to c9s and validates hash`() {
        val codec = testCodec(threshold = 60)
        val enc = codec.encryptName("a".repeat(80) + ".txt", "dir-1")
        val encoded = codec.encodeNode(enc)
        assertTrue(encoded is EncodedNode.Shortened)
        assertTrue(encoded.dirName.endsWith(".c9s"))
        assertEquals(enc, encoded.fullEncName)
        codec.validateShortName(encoded.dirName, encoded.fullEncName)
        assertFailsWith<XtraNameFormatException> {
            codec.validateShortName(encoded.dirName, enc + "x")
        }
    }

    @Test
    fun `invalid name formats throw XtraNameFormatException`() {
        val codec = testCodec()
        assertFailsWith<XtraNameFormatException> { codec.decryptName("plain.txt", "p") }
        assertFailsWith<XtraNameFormatException> { codec.decryptName(".c9r", "p") }
        assertFailsWith<XtraNameFormatException> { codec.decryptName("!!!invalid!!!.c9r", "p") }
        assertFailsWith<XtraNameFormatException> { codec.decryptDirIdNode(ByteArray(0)) }
        assertFailsWith<XtraNameFormatException> { codec.decryptDirIdBackup(ByteArray(8) { 1 }) }
        val nodeBytes = codec.encryptDirIdNode("uuid-1")
        assertFailsWith<XtraNameFormatException> { codec.decryptDirIdBackup(nodeBytes) }
    }

    @Test
    fun `conflict copy parser extracts base name and suffix`() {
        val codec = testCodec()
        assertEquals(ConflictCopy("abc123.c9r", " (1)"), codec.parseConflictCopy("abc123 (1).c9r"))
        assertEquals(ConflictCopy("short.c9s", " (12)"), codec.parseConflictCopy("short (12).c9s"))
        assertNull(codec.parseConflictCopy("abc123.c9r"))
        assertNull(codec.parseConflictCopy("plain (1).txt"))
    }

    @Test
    fun `base32 no pad matches rfc 4648 vectors`() {
        assertEquals("", XtraNameCodec.encodeBase32NoPad(ByteArray(0)))
        assertEquals("MY", XtraNameCodec.encodeBase32NoPad("f".toByteArray()))
        assertEquals("MZXQ", XtraNameCodec.encodeBase32NoPad("fo".toByteArray()))
        assertEquals("MZXW6", XtraNameCodec.encodeBase32NoPad("foo".toByteArray()))
        assertEquals("MZXW6YQ", XtraNameCodec.encodeBase32NoPad("foob".toByteArray()))
        assertEquals("MZXW6YTB", XtraNameCodec.encodeBase32NoPad("fooba".toByteArray()))
        assertEquals("MZXW6YTBOI", XtraNameCodec.encodeBase32NoPad("foobar".toByteArray()))
    }
}
