package org.krost.unidrive.xtra

import kotlinx.coroutines.runBlocking
import org.bouncycastle.asn1.nist.NISTObjectIdentifiers
import org.bouncycastle.asn1.x509.AlgorithmIdentifier
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo
import org.bouncycastle.crypto.params.MLKEMPublicKeyParameters
import org.bouncycastle.crypto.util.PublicKeyFactory
import org.bouncycastle.pqc.crypto.xwing.XWingKEMExtractor
import org.bouncycastle.pqc.crypto.xwing.XWingKEMGenerator
import org.bouncycastle.pqc.crypto.xwing.XWingKeyGenerationParameters
import org.bouncycastle.pqc.crypto.xwing.XWingKeyPairGenerator
import org.bouncycastle.pqc.crypto.xwing.XWingPrivateKeyParameters
import org.bouncycastle.pqc.crypto.xwing.XWingPublicKeyParameters
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.testing.TestScratch
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyFactory
import java.security.KeyPairGenerator
import java.security.MessageDigest
import java.security.SecureRandom
import java.security.interfaces.XECPublicKey
import java.security.spec.X509EncodedKeySpec
import javax.crypto.AEADBadTagException
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

class XtraHybridKeyStoreTest {
    private val pass = "hybrid-pq-pass-1234"
    private val dir: Path = TestScratch.directory("xtra-pq")

    private fun store(name: String = "xtra-pq.key") =
        XtraHybridKeyStore(dir.resolve(name)).also { it.generate(pass.toCharArray()) }

    private fun strategy(store: XtraHybridKeyStore) = AesGcmStrategy.hybridPq(lazy { store })

    private fun chain(
        inner: FakeCloudProvider,
        strategy: XtraEncryptionStrategy,
    ) = XtraEncryptedProvider(XtraPlaintextListings(inner, strategy), strategy)

    private fun seal(
        strategy: XtraEncryptionStrategy,
        plaintext: ByteArray,
    ): ByteArray {
        val fileKey = ByteArray(32).also { SecureRandom().nextBytes(it) }
        val iv = ByteArray(strategy.ivLength).also { SecureRandom().nextBytes(it) }
        val header = XtraHeader.serialize(strategy.algorithmId, strategy.wrapFileKey(fileKey), iv)
        return header + ByteArrayOutputStream().also { strategy.encrypt(ByteArrayInputStream(plaintext), it, fileKey, iv, header) }.toByteArray()
    }

    private fun open(
        strategy: XtraEncryptionStrategy,
        stored: ByteArray,
    ): ByteArray {
        val input = ByteArrayInputStream(stored)
        val header = assertIs<XtraHeader.ReadResult.Valid>(XtraHeader.read(input))
        assertEquals(strategy.algorithmId, header.algorithmId)
        val fileKey = strategy.unwrapFileKey(header.wrappedKey)
        return ByteArrayOutputStream().also { strategy.decrypt(input, it, fileKey, header.iv, header.bytes) }.toByteArray()
    }

    @Test
    fun `wrap and unwrap round-trip with 1180-byte slot`() {
        val keys = store()
        val fileKey = ByteArray(32).also { SecureRandom().nextBytes(it) }
        val wrapped = keys.wrapKey(fileKey)
        assertEquals(1180, wrapped.size)
        assertEquals(XtraHybridKeyStore.WRAPPED_KEY_LENGTH, wrapped.size)
        assertContentEquals(fileKey, keys.unwrapKey(wrapped))
    }

    @Test
    fun `x-wing combiner matches SHA3-256 specification and is deterministic`() {
        val ssM = ByteArray(32) { it.toByte() }
        val ssX = ByteArray(32) { (it + 32).toByte() }
        val ekX = ByteArray(32) { (it + 64).toByte() }
        val pkX = ByteArray(32) { (it + 96).toByte() }
        val label = byteArrayOf(0x5c, 0x2e, 0x2f, 0x2f, 0x5e, 0x5c)

        val expected = MessageDigest.getInstance("SHA3-256").digest(ssM + ssX + ekX + pkX + label)
        val actual1 = xWingCombiner(ssM, ssX, ekX, pkX)
        val actual2 = xWingCombiner(ssM, ssX, ekX, pkX)
        assertContentEquals(expected, actual1)
        assertContentEquals(actual1, actual2)
    }

    @Test
    fun `raw X25519 encoding round-trips and PKCS8 X509 reload opens prior wraps`() {
        val pair = KeyPairGenerator.getInstance("X25519").generateKeyPair()
        val pub = pair.public as XECPublicKey
        val raw = encodeX25519PublicRaw(pub)
        assertEquals(32, raw.size)
        val decoded = decodeX25519PublicRaw(raw) as XECPublicKey
        assertEquals(pub.u, decoded.u)

        val first = store("reload.key")
        val fileKey = ByteArray(32).also { SecureRandom().nextBytes(it) }
        val wrapped = first.wrapKey(fileKey)

        val reloaded = XtraHybridKeyStore(dir.resolve("reload.key"))
        assertFalse(reloaded.isLoaded)
        reloaded.load(pass.toCharArray())
        assertTrue(reloaded.isLoaded)
        assertContentEquals(fileKey, reloaded.unwrapKey(wrapped))
    }

    @Test
    fun `wrong key refuses wrapped key`() {
        val first = store("first.key")
        val second = store("second.key")
        val wrapped = first.wrapKey(ByteArray(32).also { SecureRandom().nextBytes(it) })
        assertFailsWith<AEADBadTagException> { second.unwrapKey(wrapped) }
        assertFailsWith<XtraFileKeyRefusedException> { strategy(second).unwrapFileKey(wrapped) }
    }

    @Test
    fun `flipped byte in ct_M ek_X nonce or tag is refused`() {
        val keys = store("tamper.key")
        val wrapped = keys.wrapKey(ByteArray(32).also { SecureRandom().nextBytes(it) })
        val offsets = listOf(0, 500, 1087, 1088, 1119, 1120, 1131, 1132, 1163, 1164, 1179)
        for (offset in offsets) {
            val flipped = wrapped.copyOf().also { it[offset] = (it[offset].toInt() xor 1).toByte() }
            val ex = assertFailsWith<Exception>("offset $offset") { keys.unwrapKey(flipped) }
            assertTrue(ex is AEADBadTagException || ex is XtraFileKeyRefusedException, "offset $offset threw ${ex::class}")
        }
    }

    @Test
    fun `truncated or oversized wrapped key is refused with XtraFileKeyRefusedException`() {
        val keys = store("len.key")
        assertFailsWith<XtraFileKeyRefusedException> { keys.unwrapKey(ByteArray(0)) }
        assertFailsWith<XtraFileKeyRefusedException> { keys.unwrapKey(ByteArray(1179)) }
        assertFailsWith<XtraFileKeyRefusedException> { keys.unwrapKey(ByteArray(1181)) }
        assertFailsWith<XtraFileKeyRefusedException> { strategy(keys).unwrapFileKey(ByteArray(60)) }
    }

    @Test
    fun `all-zero X25519 point and shared secret are rejected with XtraFileKeyRefusedException`() {
        assertFailsWith<XtraFileKeyRefusedException> { requireNonZeroSharedSecret(ByteArray(32)) }
        assertFailsWith<XtraFileKeyRefusedException> { requireNonZeroSharedSecret(ByteArray(31) { 1 }) }

        val keys = store("loworder.key")
        val wrapped = keys.wrapKey(ByteArray(32).also { SecureRandom().nextBytes(it) })
        // Replace ek_X (bytes 1088..1119) with all-zero low-order X25519 point.
        val zeroEk = wrapped.copyOf()
        for (i in 1088 until 1120) zeroEk[i] = 0
        assertFailsWith<XtraFileKeyRefusedException> { keys.unwrapKey(zeroEk) }
    }

    @Test
    fun `wrong passphrase is refused by key file and not as refused file key`() {
        val keys = store("wrongpass.key")
        val sealed = seal(strategy(keys), "secret".toByteArray())

        val wrong = XtraHybridKeyStore(dir.resolve("wrongpass.key"))
        assertFailsWith<AEADBadTagException> { wrong.load("not-the-passphrase".toCharArray()) }
        assertFalse(wrong.opens("not-the-passphrase".toCharArray()))
        assertTrue(wrong.opens(pass.toCharArray()))

        val strat = AesGcmStrategy.hybridPq(lazy { wrong.also { it.load("not-the-passphrase".toCharArray()) } })
        val header = assertIs<XtraHeader.ReadResult.Valid>(XtraHeader.read(ByteArrayInputStream(sealed)))
        assertFailsWith<AEADBadTagException> { strat.unwrapFileKey(header.wrappedKey) }
    }

    @Test
    fun `modified iteration count in key file is refused`() {
        store("iters.key")
        val path = dir.resolve("iters.key")
        val original = Files.readAllBytes(path)
        assertEquals("XTRQ", String(original.copyOfRange(0, 4)))

        Files.write(path, original.copyOf().also { ByteBuffer.wrap(it).putInt(6, 600_001) })
        assertFailsWith<AEADBadTagException> { XtraHybridKeyStore(path).load(pass.toCharArray()) }
        Files.write(path, original.copyOf().also { ByteBuffer.wrap(it).putInt(6, 1_000) })
        assertFailsWith<IllegalStateException> { XtraHybridKeyStore(path).load(pass.toCharArray()) }
        Files.write(path, original.copyOf().also { ByteBuffer.wrap(it).putInt(6, Int.MAX_VALUE) })
        assertFailsWith<IllegalStateException> { XtraHybridKeyStore(path).load(pass.toCharArray()) }
    }

    @Test
    fun `stale changePassphrase after concurrent import is refused`() {
        val first = store("race.key")
        val other = store("race-other.key")
        val otherBytes = other.exportKey()

        first.importKey(otherBytes, force = true)
        assertFailsWith<IllegalStateException> { first.changePassphrase("another-new-pass-123".toCharArray()) }
        assertContentEquals(otherBytes, Files.readAllBytes(dir.resolve("race.key")))
    }

    @Test
    fun `export and import round-trip with force backup and refusals`() {
        val first = store("exp-first.key")
        val existing = first.exportKey()
        val sealed = seal(strategy(first), "travels-pq".toByteArray())

        val secondDir = TestScratch.directory("xtra-pq-second")
        val second = XtraHybridKeyStore(secondDir.resolve("xtra-pq.key"))
        second.importKey(existing)
        second.load(pass.toCharArray())
        assertEquals("travels-pq", String(open(AesGcmStrategy.hybridPq(lazy { second }), sealed)))

        assertFailsWith<IllegalArgumentException> { first.importKey(ByteArray(100)) }
        assertFailsWith<IllegalArgumentException> { first.importKey(existing.copyOf(30)) }

        val other = store("exp-other.key")
        assertFailsWith<IllegalStateException> { first.importKey(other.exportKey()) }
        assertContentEquals(existing, first.exportKey())

        first.importKey(other.exportKey(), force = true)
        assertContentEquals(other.exportKey(), first.exportKey())
        val backups = Files.list(dir).use { s -> s.filter { it.fileName.toString().startsWith("exp-first.key.bak-") }.toList() }
        assertEquals(1, backups.size)
        assertContentEquals(existing, Files.readAllBytes(backups.single()))
    }

    @Test
    fun `passphrase change keeps key pair and opens files wrapped before change`() {
        val keys = store("change.key")
        val sealed = seal(strategy(keys), "before-pq-change".toByteArray())
        keys.changePassphrase("the-new-pq-passphrase".toCharArray())

        val reloaded = XtraHybridKeyStore(dir.resolve("change.key"))
        assertFalse(reloaded.opens(pass.toCharArray()))
        reloaded.load("the-new-pq-passphrase".toCharArray())
        assertEquals("before-pq-change", String(open(AesGcmStrategy.hybridPq(lazy { reloaded }), sealed)))
        assertFailsWith<IllegalArgumentException> { reloaded.changePassphrase("short".toCharArray()) }
        assertTrue(reloaded.opens("the-new-pq-passphrase".toCharArray()))
    }

    @Test
    fun `algorithm 5 provider round-trips empty and multi-segment files with plaintextSizeOf parity`() {
        val inner = FakeCloudProvider()
        val strat = strategy(store("provider.key"))
        val xtra = chain(inner, strat)

        val emptyLocal = dir.resolve("empty.bin").also { Files.write(it, ByteArray(0)) }
        runBlocking { xtra.upload(emptyLocal, "/empty.bin") }
        val emptyStored = inner.files.getValue("/empty.bin")
        val emptyHeader = assertIs<XtraHeader.ReadResult.Valid>(XtraHeader.read(ByteArrayInputStream(emptyStored)))
        assertEquals(5, emptyHeader.algorithmId.toInt())
        assertEquals(1180, emptyHeader.wrappedKey.size)
        assertEquals(0L, strat.plaintextSizeOf(emptyStored.size.toLong()))
        val emptyBack = dir.resolve("empty-back.bin")
        runBlocking { xtra.download("/empty.bin", emptyBack) }
        assertContentEquals(ByteArray(0), Files.readAllBytes(emptyBack))

        val plaintext = ByteArray(3 * 65536 + 17).also { SecureRandom().nextBytes(it) }
        val local = dir.resolve("multi.bin").also { Files.write(it, plaintext) }
        runBlocking { xtra.upload(local, "/multi.bin") }
        val stored = inner.files.getValue("/multi.bin")
        val header = assertIs<XtraHeader.ReadResult.Valid>(XtraHeader.read(ByteArrayInputStream(stored)))
        assertEquals(5, header.algorithmId.toInt())
        assertEquals(1180, header.wrappedKey.size)
        assertEquals(plaintext.size.toLong(), strat.plaintextSizeOf(stored.size.toLong()))
        val back = dir.resolve("multi-back.bin")
        runBlocking { xtra.download("/multi.bin", back) }
        assertContentEquals(plaintext, Files.readAllBytes(back))
    }

    @Test
    fun `changed header byte on algorithm 5 file is refused`() {
        val strat = strategy(store("hdr.key"))
        val sealed = seal(strat, "header-bound-pq".toByteArray())
        val headerLength = 4 + 1 + 1 + 2 + 1180 + 2 + 12
        val slot = 8 until 8 + 1180
        for (offset in listOf(4 + 1 + 1 + 2, 8 + 10, 8 + 1088, 8 + 1179, 8 + 1180 + 2, headerLength - 1)) {
            val changed = sealed.copyOf().also { it[offset] = (it[offset].toInt() xor 1).toByte() }
            val failure = assertFailsWith<Exception>("header byte $offset") { open(strat, changed) }
            if (offset in slot) {
                assertIs<XtraFileKeyRefusedException>(failure, "slot byte $offset")
            } else {
                assertIs<AEADBadTagException>(failure, "header byte $offset")
            }
        }
        assertEquals("header-bound-pq", String(open(strat, sealed)))
    }

    @Test
    fun `algorithm 5 file is mismatch for other algorithms without demanding key`() {
        val inner = FakeCloudProvider()
        inner.files["/pq.xtra"] = seal(strategy(store("mm.key")), "pq".toByteArray())
        val symOnly = AesGcmStrategy.symmetric(lazy { error("sym key demanded") })
        val rsaOnly = AesGcmStrategy(lazy { error("rsa key demanded") })

        assertEquals(
            5,
            assertFailsWith<XtraAlgorithmMismatchException> {
                runBlocking { chain(inner, symOnly).download("/pq.xtra", dir.resolve("mm1")) }
            }.storedAlgorithmId.toInt(),
        )
        assertEquals(
            5,
            assertFailsWith<XtraAlgorithmMismatchException> {
                runBlocking { chain(inner, rsaOnly).download("/pq.xtra", dir.resolve("mm2")) }
            }.storedAlgorithmId.toInt(),
        )
    }

    @Test
    fun `generate refuses existing file and short passphrase`() {
        store("exists.key")
        assertFailsWith<IllegalStateException> { XtraHybridKeyStore(dir.resolve("exists.key")).generate(pass.toCharArray()) }
        assertFailsWith<IllegalArgumentException> { XtraHybridKeyStore(dir.resolve("short.key")).generate("short".toCharArray()) }
    }

    @Test
    fun `x-wing interoperates with BouncyCastle 1_87 in both directions`() {
        // Direction 1: this code encapsulates -> BouncyCastle XWingKEMExtractor decapsulates.
        val bcGen = XWingKeyPairGenerator().also { it.init(XWingKeyGenerationParameters(SecureRandom())) }
        val bcPair = bcGen.generateKeyPair()
        val bcPub = bcPair.public as XWingPublicKeyParameters
        val bcPriv = bcPair.private as XWingPrivateKeyParameters
        val bcPubBytes = bcPub.encoded // mlKemPubRaw(1184) || x25519PubRaw(32)
        val mlKemPubRaw = bcPubBytes.copyOfRange(0, 1184)
        val x25519PubRaw = bcPubBytes.copyOfRange(1184, 1216)
        val jdkMlKemPub =
            KeyFactory.getInstance("ML-KEM-768").generatePublic(
                X509EncodedKeySpec(SubjectPublicKeyInfo(AlgorithmIdentifier(NISTObjectIdentifiers.id_alg_ml_kem_768), mlKemPubRaw).encoded),
            )
        val (ourSecret, ourCt) = xWingEncapsulate(jdkMlKemPub, x25519PubRaw)
        val bcSecret = XWingKEMExtractor(bcPriv).extractSecret(ourCt)
        assertContentEquals(ourSecret, bcSecret)

        // Direction 2: BouncyCastle XWingKEMGenerator encapsulates -> this code decapsulates.
        val mlKemPair = KeyPairGenerator.getInstance("ML-KEM-768").generateKeyPair()
        val x25519Pair = KeyPairGenerator.getInstance("X25519").generateKeyPair()
        val ourX25519PubRaw = encodeX25519PublicRaw(x25519Pair.public as XECPublicKey)
        val ourMlKemSpki = SubjectPublicKeyInfo.getInstance(mlKemPair.public.encoded)
        val bcMlKemPub = PublicKeyFactory.createKey(ourMlKemSpki) as MLKEMPublicKeyParameters
        val bcXwingPub = XWingPublicKeyParameters(bcMlKemPub.encoded + ourX25519PubRaw)
        val enc = XWingKEMGenerator(SecureRandom()).generateEncapsulated(bcXwingPub)
        val decapped = xWingDecapsulate(mlKemPair.private, x25519Pair.private, ourX25519PubRaw, enc.encapsulation)
        assertContentEquals(enc.secret, decapped)
    }

    @Test
    fun `checked-in xtra-pq key file and wrapped key fixture still open`() {
        val loader = checkNotNull(javaClass.classLoader)
        val keyBytes = checkNotNull(loader.getResourceAsStream("xtra-pq/xtra-pq.key")).use { it.readAllBytes() }
        val wrapped = checkNotNull(loader.getResourceAsStream("xtra-pq/wrapped-key.bin")).use { it.readAllBytes() }
        val expectedFileKey = checkNotNull(loader.getResourceAsStream("xtra-pq/file-key.bin")).use { it.readAllBytes() }

        val fixturePath = dir.resolve("fixture-xtra-pq.key")
        Files.write(fixturePath, keyBytes)
        val store = XtraHybridKeyStore(fixturePath)
        store.load("fixture-pq-passphrase-1005".toCharArray())
        assertEquals(XtraHybridKeyStore.WRAPPED_KEY_LENGTH, wrapped.size)
        assertContentEquals(expectedFileKey, store.unwrapKey(wrapped))
    }
}
