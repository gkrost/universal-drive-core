package org.krost.unidrive.xtra.cryptomator

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.localfs.LocalFsProvider
import org.krost.unidrive.testing.TestScratch
import org.krost.unidrive.xtra.AesGcmStrategy
import org.krost.unidrive.xtra.XtraEncryptedProvider
import org.krost.unidrive.xtra.XtraPlaintextListings
import org.krost.unidrive.xtra.XtraSymmetricKeyStore
import java.nio.file.Files
import java.nio.file.Path
import java.security.SecureRandom
import java.text.Normalizer
import java.util.HexFormat
import java.util.concurrent.atomic.AtomicLong
import kotlin.system.measureNanoTime
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Spike verification and `localfs` round-trip benchmark for Cryptomator vault format 8 (`SIV_GCM`), issue #1008.
 */
class CryptomatorV8SpikeTest {
    private val hex = HexFormat.of()

    private class CountingCloudProvider(
        private val delegate: CloudProvider,
    ) : CloudProvider by delegate {
        val calls = AtomicLong(0)

        fun reset(): Long = calls.getAndSet(0)

        override suspend fun listChildren(path: String): List<CloudItem> {
            calls.incrementAndGet()
            return delegate.listChildren(path)
        }

        override suspend fun download(
            remotePath: String,
            destination: Path,
        ): Long {
            calls.incrementAndGet()
            return delegate.download(remotePath, destination)
        }

        override suspend fun downloadWithHash(
            remotePath: String,
            destination: Path,
            targetMtimeMillis: Long?,
        ): org.krost.unidrive.DownloadReceipt {
            calls.incrementAndGet()
            return delegate.downloadWithHash(remotePath, destination, targetMtimeMillis)
        }

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem {
            calls.incrementAndGet()
            return delegate.upload(localPath, remotePath, existingRemoteId, ifMatchETag, onProgress)
        }

        override suspend fun upload(
            source: org.krost.unidrive.UploadSource,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem {
            calls.incrementAndGet()
            return delegate.upload(source, remotePath, existingRemoteId, ifMatchETag, onProgress)
        }

        override suspend fun createFolder(path: String): CloudItem {
            calls.incrementAndGet()
            return delegate.createFolder(path)
        }

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem {
            calls.incrementAndGet()
            return delegate.move(fromPath, toPath, ifMatchETag)
        }
    }

    @Test
    fun `aes-siv matches RFC 5297 appendix A-1 test vector`() {
        // RFC 5297 A.1: 256-bit key = K1 (macKey) || K2 (ctrKey)
        val k1 = hex.parseHex("fffefdfcfbfaf9f8f7f6f5f4f3f2f1f0")
        val k2 = hex.parseHex("f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")
        val ad = hex.parseHex("101112131415161718191a1b1c1d1e1f2021222324252627")
        val plaintext = hex.parseHex("112233445566778899aabbccddee")
        val expected =
            hex.parseHex("85632d07c6e8f37f950acd320a2ecc9340c02b9690c4dc04daef7f6afe5c")

        val actual = CryptomatorV8Spike.aesSivEncrypt(ctrKey = k2, macKey = k1, plaintext = plaintext, ad)
        assertContentEquals(expected, actual)
        assertContentEquals(plaintext, CryptomatorV8Spike.aesSivDecrypt(ctrKey = k2, macKey = k1, sivCiphertext = actual, ad))
    }

    @Test
    fun `masterkey round-trips with scrypt N=32768 and refuses wrong passphrase or bad parameters`() {
        val keys = CryptomatorV8Spike.generateMasterKeys()
        val pass = "spike-vault-passphrase".toCharArray()
        val jsonText = CryptomatorV8Spike.writeMasterKeyFile(keys, pass)

        val elapsedMs = measureNanoTime {
            val loaded = CryptomatorV8Spike.loadMasterKeyFile(jsonText, pass)
            assertContentEquals(keys.encryptionKey, loaded.encryptionKey)
            assertContentEquals(keys.macKey, loaded.macKey)
            loaded.clear()
        } / 1_000_000.0
        println("SCRYPT_OPEN_MS=${"%.1f".format(elapsedMs)}")

        assertFailsWith<Exception> {
            CryptomatorV8Spike.loadMasterKeyFile(jsonText, "wrong-pass".toCharArray())
        }
        val badCost = jsonText.replace("\"scryptCostParam\":32768", "\"scryptCostParam\":1024")
        assertFailsWith<IllegalArgumentException> {
            CryptomatorV8Spike.loadMasterKeyFile(badCost, pass)
        }
        keys.clear()
    }

    @Test
    fun `vault JWT verifies valid SIV_GCM config and refuses tampered or unsupported vaults`() {
        val keys = CryptomatorV8Spike.generateMasterKeys()
        val jwt = CryptomatorV8Spike.createVaultJwt(keys)
        val cfg = CryptomatorV8Spike.verifyVaultJwt(jwt, keys)
        assertEquals(8, cfg.format)
        assertEquals("SIV_GCM", cfg.cipherCombo)
        assertEquals(220, cfg.shorteningThreshold)

        // Tampered signature
        val otherKeys = CryptomatorV8Spike.generateMasterKeys()
        assertFailsWith<IllegalArgumentException> {
            CryptomatorV8Spike.verifyVaultJwt(jwt, otherKeys)
        }

        // Unsupported format 7
        val b64Url = java.util.Base64.getUrlEncoder().withoutPadding()
        fun signJwt(header: String, payload: String): String {
            val input =
                "${b64Url.encodeToString(header.toByteArray())}.${b64Url.encodeToString(payload.toByteArray())}"
            val mac = javax.crypto.Mac.getInstance("HmacSHA256").apply {
                init(javax.crypto.spec.SecretKeySpec(keys.rawCombined, "HmacSHA256"))
            }
            return "$input.${b64Url.encodeToString(mac.doFinal(input.toByteArray()))}"
        }

        val validHeader = """{"kid":"masterkeyfile:masterkey.cryptomator","typ":"JWT","alg":"HS256"}"""
        assertFailsWith<IllegalArgumentException> {
            CryptomatorV8Spike.verifyVaultJwt(
                signJwt(validHeader, """{"format":7,"shorteningThreshold":220,"jti":"x","cipherCombo":"SIV_GCM"}"""),
                keys,
            )
        }
        // Unsupported cipherCombo SIV_CTRMAC
        assertFailsWith<IllegalArgumentException> {
            CryptomatorV8Spike.verifyVaultJwt(
                signJwt(validHeader, """{"format":8,"shorteningThreshold":220,"jti":"x","cipherCombo":"SIV_CTRMAC"}"""),
                keys,
            )
        }
        // Hub kid refused
        assertFailsWith<IllegalArgumentException> {
            CryptomatorV8Spike.verifyVaultJwt(
                signJwt(
                    """{"kid":"hub+https://hub.example/api/config","typ":"JWT","alg":"HS256"}""",
                    """{"format":8,"shorteningThreshold":220,"jti":"x","cipherCombo":"SIV_GCM"}""",
                ),
                keys,
            )
        }
        // Missing field
        assertFailsWith<IllegalArgumentException> {
            CryptomatorV8Spike.verifyVaultJwt(
                signJwt(validHeader, """{"format":8,"shorteningThreshold":220,"cipherCombo":"SIV_GCM"}"""),
                keys,
            )
        }
    }

    @Test
    fun `encrypted filename binds parentDirId AD and rejects cross-directory transplant`() {
        val keys = CryptomatorV8Spike.generateMasterKeys()
        val enc = CryptomatorV8Spike.encryptName(keys, "secret.txt", "dir-a")
        assertEquals("secret.txt", CryptomatorV8Spike.decryptName(keys, enc, "dir-a"))
        assertFailsWith<SecurityException> {
            CryptomatorV8Spike.decryptName(keys, enc, "dir-b")
        }
    }

    @Test
    fun `chunk-boundary truncation passes GCM verification documenting format limit`() {
        val keys = CryptomatorV8Spike.generateMasterKeys()
        val twoChunksPlus = ByteArray(2 * CryptomatorV8Spike.CHUNK_PAYLOAD_BYTES + 123).also(SecureRandom()::nextBytes)
        val ciphertext = CryptomatorV8Spike.encryptFileContent(keys, twoChunksPlus)

        // Truncate after exactly 1 full chunk (header + 32 KiB + 28 B)
        val truncatedAtBoundary = ciphertext.copyOfRange(0, CryptomatorV8Spike.HEADER_BYTES + CryptomatorV8Spike.FULL_CHUNK_BYTES)
        val recovered = CryptomatorV8Spike.decryptFileContent(keys, truncatedAtBoundary)
        assertEquals(CryptomatorV8Spike.CHUNK_PAYLOAD_BYTES, recovered.size)
        assertContentEquals(twoChunksPlus.copyOfRange(0, CryptomatorV8Spike.CHUNK_PAYLOAD_BYTES), recovered)

        // Mid-chunk truncation fails GCM tag / length check
        val midChunkTruncated = ciphertext.copyOfRange(0, CryptomatorV8Spike.HEADER_BYTES + 100)
        assertFailsWith<Exception> {
            CryptomatorV8Spike.decryptFileContent(keys, midChunkTruncated)
        }
        assertNull(CryptomatorV8Spike.plaintextSizeOf(CryptomatorV8Spike.HEADER_BYTES + 10L))
    }

    @Test
    fun `localfs vault supports ASCII, Unicode NFC, long names over 220 chars, nested dirs and 1 MB multi-chunk files`() = runBlocking {
        val root = TestScratch.directory("cm-v8-layout")
        val cloud = root.resolve("vault").also(Files::createDirectories)
        val scratch = root.resolve("scratch").also(Files::createDirectories)
        val localfs = LocalFsProvider(cloud).also { it.authenticate() }

        val keys = CryptomatorV8Spike.generateMasterKeys()
        val cfg = CryptomatorV8Spike.verifyVaultJwt(CryptomatorV8Spike.createVaultJwt(keys), keys)
        val client = CryptomatorV8VaultClient(localfs, keys, cfg, scratch)
        client.initRoot()

        val nfdName = Normalizer.normalize("café-über-日本語.txt", Normalizer.Form.NFD)
        val longName = "long_" + "a".repeat(210) + ".bin"
        val bigPayload = ByteArray(1_048_576 + 777).also(SecureRandom()::nextBytes)

        client.uploadFile("/hello.txt", "hello world".toByteArray())
        client.uploadFile("/$nfdName", "unicode payload".toByteArray())
        client.uploadFile("/$longName", "long name payload".toByteArray())
        client.uploadFile("/empty.bin", ByteArray(0))
        client.createDirectory("/nested")
        client.createDirectory("/nested/deep")
        client.uploadFile("/nested/deep/big.bin", bigPayload)

        val rootEntries = client.listDirectory("/").map { it.first }.toSet()
        assertTrue("hello.txt" in rootEntries)
        assertTrue(Normalizer.normalize(nfdName, Normalizer.Form.NFC) in rootEntries)
        assertTrue(longName in rootEntries)
        assertTrue("empty.bin" in rootEntries)
        assertTrue("nested" in rootEntries)

        // Verify .c9s directory was actually created on disk for the >220 char name
        val rootBucket = cloud.resolve(CryptomatorV8Spike.dirStoragePath(keys, "").removePrefix("/"))
        val bucketChildren = Files.list(rootBucket).use { it.map { p -> p.fileName.toString() }.toList() }
        assertTrue(bucketChildren.any { it.endsWith(".c9s") }, "Expected a .c9s node in root bucket: $bucketChildren")

        assertContentEquals(bigPayload, client.downloadFile("/nested/deep/big.bin"))
        assertContentEquals(ByteArray(0), client.downloadFile("/empty.bin"))
        assertContentEquals("long name payload".toByteArray(), client.downloadFile("/$longName"))
    }

    @Test
    fun `localfs benchmark compares plain, aes-gcm-sym, and cryptomator v8 cold vs warm cache`() = runBlocking {
        val base = TestScratch.directory("cm-v8-bench")
        val scratch = base.resolve("scratch").also(Files::createDirectories)
        val oneMb = ByteArray(1_048_576).also(SecureRandom()::nextBytes)
        val oneMbLocal = scratch.resolve("one-mb.bin").also { Files.write(it, oneMb) }
        val smallLocal = scratch.resolve("small.bin").also { Files.write(it, ByteArray(128)) }
        val dlTarget = scratch.resolve("downloaded.bin")

        data class Metrics(val calls: Long, val ms: Double)

        suspend fun measure(
            counter: CountingCloudProvider,
            block: suspend () -> Unit,
        ): Metrics {
            counter.reset()
            val nanos = measureNanoTime { block() }
            return Metrics(counter.calls.get(), nanos / 1_000_000.0)
        }

        // --- 1. Plain localfs ---
        val plainRoot = base.resolve("plain").also(Files::createDirectories)
        val plainProvider = CountingCloudProvider(LocalFsProvider(plainRoot).also { it.authenticate() })
        plainProvider.createFolder("/shallow")
        repeat(100) { i -> plainProvider.upload(smallLocal, "/shallow/f$i.txt") }
        plainProvider.createFolder("/tree")
        var cur = "/tree"
        for (d in 1..5) {
            cur = "$cur/d$d"
            plainProvider.createFolder(cur)
            repeat(100) { i -> plainProvider.upload(smallLocal, "$cur/f$i.txt") }
        }
        plainProvider.upload(oneMbLocal, "/one-mb.bin")
        plainProvider.createFolder("/move-src")
        repeat(50) { i -> plainProvider.upload(smallLocal, "/move-src/f$i.txt") }

        val plainShallow = measure(plainProvider) { plainProvider.listChildren("/shallow") }
        val plainNested = measure(plainProvider) {
            suspend fun walk(p: String) {
                for (item in plainProvider.listChildren(p)) if (item.isFolder) walk(item.path)
            }
            walk("/tree")
        }
        val plainFirstPin = measure(plainProvider) { plainProvider.download("/one-mb.bin", dlTarget) }
        val plainRepeatPin = measure(plainProvider) { plainProvider.download("/one-mb.bin", dlTarget) }
        val plainRename = measure(plainProvider) { plainProvider.move("/shallow/f0.txt", "/shallow/f0-renamed.txt") }
        val plainMove = measure(plainProvider) { plainProvider.move("/move-src", "/move-dst") }

        // --- 2. aes-gcm-sym ---
        val symRoot = base.resolve("sym").also(Files::createDirectories)
        val symKey = XtraSymmetricKeyStore(base.resolve("sym.key")).also { it.generate("bench-pass".toCharArray()) }
        val symStrategy = AesGcmStrategy.symmetric(lazy { symKey })
        val symRaw = CountingCloudProvider(LocalFsProvider(symRoot).also { it.authenticate() })
        val symProvider = XtraEncryptedProvider(XtraPlaintextListings(symRaw, symStrategy), symStrategy)
        symProvider.createFolder("/shallow")
        repeat(100) { i -> symProvider.upload(smallLocal, "/shallow/f$i.txt") }
        symProvider.createFolder("/tree")
        cur = "/tree"
        for (d in 1..5) {
            cur = "$cur/d$d"
            symProvider.createFolder(cur)
            repeat(100) { i -> symProvider.upload(smallLocal, "$cur/f$i.txt") }
        }
        symProvider.upload(oneMbLocal, "/one-mb.bin")
        symProvider.createFolder("/move-src")
        repeat(50) { i -> symProvider.upload(smallLocal, "/move-src/f$i.txt") }

        val symShallow = measure(symRaw) { symProvider.listChildren("/shallow") }
        val symNested = measure(symRaw) {
            suspend fun walk(p: String) {
                for (item in symProvider.listChildren(p)) if (item.isFolder) walk(item.path)
            }
            walk("/tree")
        }
        val symFirstPin = measure(symRaw) { symProvider.download("/one-mb.bin", dlTarget) }
        val symRepeatPin = measure(symRaw) { symProvider.download("/one-mb.bin", dlTarget) }
        val symRename = measure(symRaw) { symProvider.move("/shallow/f0.txt", "/shallow/f0-renamed.txt") }
        val symMove = measure(symRaw) { symProvider.move("/move-src", "/move-dst") }

        // --- 3. Cryptomator v8 (cold vs warm dirId cache) ---
        val cmRoot = base.resolve("cm").also(Files::createDirectories)
        val cmRaw = CountingCloudProvider(LocalFsProvider(cmRoot).also { it.authenticate() })
        val keys = CryptomatorV8Spike.generateMasterKeys()
        val cfg = CryptomatorV8Spike.verifyVaultJwt(CryptomatorV8Spike.createVaultJwt(keys), keys)
        val cm = CryptomatorV8VaultClient(cmRaw, keys, cfg, scratch)
        cm.initRoot()
        cm.createDirectory("/shallow")
        repeat(100) { i -> cm.uploadFile("/shallow/f$i.txt", ByteArray(128)) }
        cm.createDirectory("/tree")
        cur = "/tree"
        for (d in 1..5) {
            cur = "$cur/d$d"
            cm.createDirectory(cur)
            repeat(100) { i -> cm.uploadFile("$cur/f$i.txt", ByteArray(128)) }
        }
        cm.uploadFile("/one-mb.bin", oneMb)
        cm.createDirectory("/move-src")
        repeat(50) { i -> cm.uploadFile("/move-src/f$i.txt", ByteArray(128)) }

        suspend fun walkCm(p: String) {
            for ((name, isDir) in cm.listDirectory(p)) if (isDir) walkCm("$p/$name")
        }

        // Cold cache measurements
        cm.clearDirIdCache()
        val cmColdShallow = measure(cmRaw) { cm.listDirectory("/shallow") }
        cm.clearDirIdCache()
        val cmColdNested = measure(cmRaw) { walkCm("/tree") }
        cm.clearDirIdCache()
        val cmColdFirstPin = measure(cmRaw) { cm.downloadFile("/one-mb.bin") }
        cm.clearDirIdCache()
        val cmColdRepeatPin = measure(cmRaw) { cm.downloadFile("/one-mb.bin") }
        cm.clearDirIdCache()
        val cmColdRename = measure(cmRaw) { cm.renameFile("/shallow/f0.txt", "f0-renamed.txt") }
        cm.clearDirIdCache()
        val cmColdMove = measure(cmRaw) { cm.moveFolder("/move-src", "/move-dst") }

        // Warm cache measurements (reset state of renamed/moved paths)
        cm.renameFile("/shallow/f0-renamed.txt", "f0.txt")
        cm.moveFolder("/move-dst", "/move-src")
        // Ensure all paths are cached
        walkCm("/tree")
        cm.listDirectory("/shallow")

        val cmWarmShallow = measure(cmRaw) { cm.listDirectory("/shallow") }
        val cmWarmNested = measure(cmRaw) { walkCm("/tree") }
        val cmWarmFirstPin = measure(cmRaw) { cm.downloadFile("/one-mb.bin") }
        val cmWarmRepeatPin = measure(cmRaw) { cm.downloadFile("/one-mb.bin") }
        val cmWarmRename = measure(cmRaw) { cm.renameFile("/shallow/f0.txt", "f0-renamed.txt") }
        val cmWarmMove = measure(cmRaw) { cm.moveFolder("/move-src", "/move-dst") }

        fun fmt(m: Metrics) = "${m.calls} calls (${"%.1f".format(m.ms)} ms)"

        println("BENCHMARK_TABLE_START")
        println("| Operation | Plain | `aes-gcm-sym` | Cryptomator v8 (cold cache) | Cryptomator v8 (warm `dirId` cache) |")
        println("|---|---|---|---|---|")
        println("| List shallow folder (100 files) | ${fmt(plainShallow)} | ${fmt(symShallow)} | ${fmt(cmColdShallow)} | ${fmt(cmWarmShallow)} |")
        println("| List nested tree (depth 5, 500 files) | ${fmt(plainNested)} | ${fmt(symNested)} | ${fmt(cmColdNested)} | ${fmt(cmWarmNested)} |")
        println("| First pin (1 MB file) | ${fmt(plainFirstPin)} | ${fmt(symFirstPin)} | ${fmt(cmColdFirstPin)} | ${fmt(cmWarmFirstPin)} |")
        println("| Repeat pin (1 MB file) | ${fmt(plainRepeatPin)} | ${fmt(symRepeatPin)} | ${fmt(cmColdRepeatPin)} | ${fmt(cmWarmRepeatPin)} |")
        println("| Rename file | ${fmt(plainRename)} | ${fmt(symRename)} | ${fmt(cmColdRename)} | ${fmt(cmWarmRename)} |")
        println("| Move folder (50 files) | ${fmt(plainMove)} | ${fmt(symMove)} | ${fmt(cmColdMove)} | ${fmt(cmWarmMove)} |")
        println("BENCHMARK_TABLE_END")
    }
}
