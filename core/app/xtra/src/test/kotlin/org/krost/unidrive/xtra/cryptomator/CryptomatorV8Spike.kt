package org.krost.unidrive.xtra.cryptomator

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import org.bouncycastle.crypto.engines.AESEngine
import org.bouncycastle.crypto.engines.AESWrapEngine
import org.bouncycastle.crypto.generators.SCrypt
import org.bouncycastle.crypto.macs.CMac
import org.bouncycastle.crypto.params.KeyParameter
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.security.SecureRandom
import java.text.Normalizer
import java.util.Base64
import java.util.UUID
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.IvParameterSpec
import javax.crypto.spec.SecretKeySpec

/**
 * Isolated spike implementation of Cryptomator Vault Format 8 (`SIV_GCM`) using only JDK APIs and the already-pinned
 * `bcprov 1.87` (`SCrypt`, `AESWrapEngine`, `AESEngine`, `CMac`) — zero new dependencies.
 *
 * Test-only prototype for issue #1008; not wired into production `:app:xtra`.
 */
object CryptomatorV8Spike {
    const val SUPPORTED_FORMAT = 8
    const val SUPPORTED_CIPHER_COMBO = "SIV_GCM"
    const val DEFAULT_SHORTENING_THRESHOLD = 220
    const val MIN_SHORTENING_THRESHOLD = 36
    const val HEADER_BYTES = 68
    const val CHUNK_PAYLOAD_BYTES = 32 * 1024
    const val CHUNK_OVERHEAD_BYTES = 12 + 16
    const val FULL_CHUNK_BYTES = CHUNK_PAYLOAD_BYTES + CHUNK_OVERHEAD_BYTES
    const val SCRYPT_COST = 32_768
    const val SCRYPT_BLOCK_SIZE = 8
    const val SCRYPT_PARALLELISM = 1
    const val KEY_BYTES = 32
    const val MASTERKEY_FILE = "masterkey.cryptomator"
    const val VAULT_FILE = "vault.cryptomator"
    const val EXPECTED_KID = "masterkeyfile:$MASTERKEY_FILE"

    private const val MASTERKEY_VERSION = 999
    private const val GCM_NONCE_BYTES = 12
    private const val GCM_TAG_BITS = 128
    private const val SIV_BLOCK_BYTES = 16
    private val RESERVED_HEADER_PREFIX = ByteArray(8) { 0xFF.toByte() }
    private const val BASE32_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
    private val json = Json { ignoreUnknownKeys = false }
    private val random = SecureRandom()

    data class MasterKeys(
        val encryptionKey: ByteArray,
        val macKey: ByteArray,
    ) {
        val rawCombined: ByteArray get() = encryptionKey + macKey

        fun clear() {
            encryptionKey.fill(0)
            macKey.fill(0)
        }
    }

    data class VaultConfig(
        val format: Int,
        val cipherCombo: String,
        val shorteningThreshold: Int,
        val jti: String,
        val kid: String,
    )

    data class MasterKeyFileDto(
        val version: Int,
        val scryptSalt: String,
        val scryptCostParam: Int,
        val scryptBlockSize: Int,
        val primaryMasterKey: String,
        val hmacMasterKey: String,
        val versionMac: String,
    )

    fun generateMasterKeys(): MasterKeys =
        MasterKeys(
            encryptionKey = ByteArray(KEY_BYTES).also(random::nextBytes),
            macKey = ByteArray(KEY_BYTES).also(random::nextBytes),
        )

    fun writeMasterKeyFile(
        keys: MasterKeys,
        passphrase: CharArray,
    ): String {
        val salt = ByteArray(8).also(random::nextBytes)
        val kek = deriveKek(passphrase, salt, SCRYPT_COST, SCRYPT_BLOCK_SIZE)
        try {
            val wrappedEnc = rfc3394Wrap(kek, keys.encryptionKey)
            val wrappedMac = rfc3394Wrap(kek, keys.macKey)
            val versionMac = computeVersionMac(keys.macKey, MASTERKEY_VERSION)
            val b64 = Base64.getEncoder()
            return buildJsonObject {
                put("version", MASTERKEY_VERSION)
                put("scryptSalt", b64.encodeToString(salt))
                put("scryptCostParam", SCRYPT_COST)
                put("scryptBlockSize", SCRYPT_BLOCK_SIZE)
                put("primaryMasterKey", b64.encodeToString(wrappedEnc))
                put("hmacMasterKey", b64.encodeToString(wrappedMac))
                put("versionMac", b64.encodeToString(versionMac))
            }.toString()
        } finally {
            kek.fill(0)
        }
    }

    fun loadMasterKeyFile(
        content: String,
        passphrase: CharArray,
    ): MasterKeys {
        val obj = json.decodeFromString<JsonObject>(content)
        val dto =
            MasterKeyFileDto(
                version = obj.getValue("version").jsonPrimitive.int,
                scryptSalt = obj.getValue("scryptSalt").jsonPrimitive.content,
                scryptCostParam = obj.getValue("scryptCostParam").jsonPrimitive.int,
                scryptBlockSize = obj.getValue("scryptBlockSize").jsonPrimitive.int,
                primaryMasterKey = obj.getValue("primaryMasterKey").jsonPrimitive.content,
                hmacMasterKey = obj.getValue("hmacMasterKey").jsonPrimitive.content,
                versionMac = obj.getValue("versionMac").jsonPrimitive.content,
            )
        require(dto.scryptCostParam == SCRYPT_COST && dto.scryptBlockSize == SCRYPT_BLOCK_SIZE) {
            "Unsupported scrypt parameters: N=${dto.scryptCostParam}, r=${dto.scryptBlockSize}"
        }
        val b64 = Base64.getDecoder()
        val kek = deriveKek(passphrase, b64.decode(dto.scryptSalt), dto.scryptCostParam, dto.scryptBlockSize)
        try {
            val encKey = rfc3394Unwrap(kek, b64.decode(dto.primaryMasterKey))
            val macKey = rfc3394Unwrap(kek, b64.decode(dto.hmacMasterKey))
            val expectedMac = computeVersionMac(macKey, dto.version)
            val actualMac = b64.decode(dto.versionMac)
            if (!MessageDigest.isEqual(expectedMac, actualMac)) {
                encKey.fill(0)
                macKey.fill(0)
                throw IllegalArgumentException("masterkey.cryptomator versionMac verification failed")
            }
            return MasterKeys(encKey, macKey)
        } finally {
            kek.fill(0)
        }
    }

    fun createVaultJwt(
        keys: MasterKeys,
        shorteningThreshold: Int = DEFAULT_SHORTENING_THRESHOLD,
        jti: String = UUID.randomUUID().toString(),
    ): String {
        val b64Url = Base64.getUrlEncoder().withoutPadding()
        val header = """{"kid":"$EXPECTED_KID","typ":"JWT","alg":"HS256"}"""
        val payload =
            """{"format":$SUPPORTED_FORMAT,"shorteningThreshold":$shorteningThreshold,"jti":"$jti","cipherCombo":"$SUPPORTED_CIPHER_COMBO"}"""
        val signingInput = "${b64Url.encodeToString(header.toByteArray(Charsets.UTF_8))}.${b64Url.encodeToString(payload.toByteArray(Charsets.UTF_8))}"
        val sig = hmacSha256(keys.rawCombined, signingInput.toByteArray(Charsets.UTF_8))
        return "$signingInput.${b64Url.encodeToString(sig)}"
    }

    fun verifyVaultJwt(
        jwt: String,
        keys: MasterKeys,
    ): VaultConfig {
        val parts = jwt.trim().split('.')
        require(parts.size == 3) { "Malformed vault JWT: expected 3 segments" }
        val b64Url = Base64.getUrlDecoder()
        val signingInput = "${parts[0]}.${parts[1]}".toByteArray(Charsets.UTF_8)
        val expectedSig = hmacSha256(keys.rawCombined, signingInput)
        val actualSig = b64Url.decode(parts[2])
        require(MessageDigest.isEqual(expectedSig, actualSig)) { "Invalid vault JWT signature" }

        val headerObj = json.decodeFromString<JsonObject>(b64Url.decode(parts[0]).toString(Charsets.UTF_8))
        val alg = requireNotNull(headerObj["alg"]?.jsonPrimitive?.content) { "Missing JWT alg" }
        require(alg == "HS256") { "Unsupported JWT alg: $alg" }
        val kid = requireNotNull(headerObj["kid"]?.jsonPrimitive?.content) { "Missing JWT kid" }
        require(kid == EXPECTED_KID) { "Unsupported vault key source (Hub or non-masterkeyfile): $kid" }
        val typ = requireNotNull(headerObj["typ"]?.jsonPrimitive?.content) { "Missing JWT typ" }
        require(typ == "JWT") { "Unsupported JWT typ: $typ" }

        val payloadObj = json.decodeFromString<JsonObject>(b64Url.decode(parts[1]).toString(Charsets.UTF_8))
        val format = requireNotNull(payloadObj["format"]?.jsonPrimitive?.int) { "Missing vault format" }
        require(format == SUPPORTED_FORMAT) { "Unsupported vault format: $format (expected $SUPPORTED_FORMAT)" }
        val cipherCombo = requireNotNull(payloadObj["cipherCombo"]?.jsonPrimitive?.content) { "Missing cipherCombo" }
        require(cipherCombo == SUPPORTED_CIPHER_COMBO) {
            "Unsupported cipherCombo: $cipherCombo (expected $SUPPORTED_CIPHER_COMBO)"
        }
        val threshold = requireNotNull(payloadObj["shorteningThreshold"]?.jsonPrimitive?.int) {
            "Missing shorteningThreshold"
        }
        require(threshold in MIN_SHORTENING_THRESHOLD..DEFAULT_SHORTENING_THRESHOLD) {
            "Unsupported shorteningThreshold: $threshold"
        }
        val jti = requireNotNull(payloadObj["jti"]?.jsonPrimitive?.content) { "Missing jti" }
        return VaultConfig(format, cipherCombo, threshold, jti, kid)
    }

    /**
     * RFC 5297 AES-SIV encryption matching Cryptomator `siv-mode` parameter order:
     * [ctrKey] encrypts plaintext via AES-CTR; [macKey] authenticates AD and plaintext via S2V/AES-CMAC.
     */
    fun aesSivEncrypt(
        ctrKey: ByteArray,
        macKey: ByteArray,
        plaintext: ByteArray,
        vararg associatedData: ByteArray,
    ): ByteArray {
        val v = s2v(macKey, associatedData, plaintext)
        val q = v.copyOf().apply {
            this[8] = (this[8].toInt() and 0x7f).toByte()
            this[12] = (this[12].toInt() and 0x7f).toByte()
        }
        val cipher = Cipher.getInstance("AES/CTR/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(ctrKey, "AES"), IvParameterSpec(q))
        val ciphertext = cipher.doFinal(plaintext)
        return v + ciphertext
    }

    fun aesSivDecrypt(
        ctrKey: ByteArray,
        macKey: ByteArray,
        sivCiphertext: ByteArray,
        vararg associatedData: ByteArray,
    ): ByteArray {
        require(sivCiphertext.size >= SIV_BLOCK_BYTES) { "SIV ciphertext too short" }
        val v = sivCiphertext.copyOfRange(0, SIV_BLOCK_BYTES)
        val ciphertext = sivCiphertext.copyOfRange(SIV_BLOCK_BYTES, sivCiphertext.size)
        val q = v.copyOf().apply {
            this[8] = (this[8].toInt() and 0x7f).toByte()
            this[12] = (this[12].toInt() and 0x7f).toByte()
        }
        val cipher = Cipher.getInstance("AES/CTR/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(ctrKey, "AES"), IvParameterSpec(q))
        val plaintext = cipher.doFinal(ciphertext)
        val expectedV = s2v(macKey, associatedData, plaintext)
        if (!MessageDigest.isEqual(v, expectedV)) {
            plaintext.fill(0)
            throw SecurityException("AES-SIV authentication failed")
        }
        return plaintext
    }

    private fun s2v(
        macKey: ByteArray,
        associatedData: Array<out ByteArray>,
        plaintext: ByteArray,
    ): ByteArray {
        var d = aesCmac(macKey, ByteArray(SIV_BLOCK_BYTES))
        for (ad in associatedData) {
            d = xor(dbl(d), aesCmac(macKey, ad))
        }
        val t =
            if (plaintext.size >= SIV_BLOCK_BYTES) {
                val out = plaintext.copyOf()
                for (i in 0 until SIV_BLOCK_BYTES) {
                    val idx = out.size - SIV_BLOCK_BYTES + i
                    out[idx] = (out[idx].toInt() xor d[i].toInt()).toByte()
                }
                out
            } else {
                val padded = ByteArray(SIV_BLOCK_BYTES)
                System.arraycopy(plaintext, 0, padded, 0, plaintext.size)
                padded[plaintext.size] = 0x80.toByte()
                xor(dbl(d), padded)
            }
        return aesCmac(macKey, t)
    }

    private fun aesCmac(
        key: ByteArray,
        input: ByteArray,
    ): ByteArray {
        val cmac = CMac(AESEngine.newInstance())
        cmac.init(KeyParameter(key))
        cmac.update(input, 0, input.size)
        val out = ByteArray(SIV_BLOCK_BYTES)
        cmac.doFinal(out, 0)
        return out
    }

    private fun dbl(block: ByteArray): ByteArray {
        val out = ByteArray(SIV_BLOCK_BYTES)
        var carry = 0
        for (i in SIV_BLOCK_BYTES - 1 downTo 0) {
            val v = block[i].toInt() and 0xff
            out[i] = ((v shl 1) or carry).toByte()
            carry = (v ushr 7) and 1
        }
        if (carry != 0) {
            out[SIV_BLOCK_BYTES - 1] = (out[SIV_BLOCK_BYTES - 1].toInt() xor 0x87).toByte()
        }
        return out
    }

    private fun xor(
        a: ByteArray,
        b: ByteArray,
    ): ByteArray = ByteArray(a.size) { i -> (a[i].toInt() xor b[i].toInt()).toByte() }

    fun dirIdHash(
        keys: MasterKeys,
        dirId: String,
    ): String {
        val encrypted = aesSivEncrypt(keys.encryptionKey, keys.macKey, dirId.toByteArray(Charsets.UTF_8))
        val digest = MessageDigest.getInstance("SHA-1").digest(encrypted)
        return encodeBase32NoPad(digest)
    }

    fun dirStoragePath(
        keys: MasterKeys,
        dirId: String,
    ): String {
        val hash = dirIdHash(keys, dirId)
        return "/d/${hash.substring(0, 2)}/${hash.substring(2)}"
    }

    fun encryptName(
        keys: MasterKeys,
        cleartextName: String,
        parentDirId: String,
    ): String {
        val nfc = Normalizer.normalize(cleartextName, Normalizer.Form.NFC)
        val encrypted =
            aesSivEncrypt(
                keys.encryptionKey,
                keys.macKey,
                nfc.toByteArray(Charsets.UTF_8),
                parentDirId.toByteArray(Charsets.UTF_8),
            )
        return Base64.getUrlEncoder().encodeToString(encrypted) + ".c9r"
    }

    fun decryptName(
        keys: MasterKeys,
        encryptedNameWithExt: String,
        parentDirId: String,
    ): String {
        require(encryptedNameWithExt.endsWith(".c9r")) { "Expected .c9r suffix: $encryptedNameWithExt" }
        val encoded = encryptedNameWithExt.removeSuffix(".c9r")
        val raw = Base64.getUrlDecoder().decode(encoded)
        val plain =
            aesSivDecrypt(
                keys.encryptionKey,
                keys.macKey,
                raw,
                parentDirId.toByteArray(Charsets.UTF_8),
            )
        return plain.toString(Charsets.UTF_8)
    }

    fun deflateName(
        encryptedNameWithExt: String,
        shorteningThreshold: Int = DEFAULT_SHORTENING_THRESHOLD,
    ): String {
        if (encryptedNameWithExt.length <= shorteningThreshold) return encryptedNameWithExt
        val sha1 = MessageDigest.getInstance("SHA-1").digest(encryptedNameWithExt.toByteArray(Charsets.UTF_8))
        return Base64.getUrlEncoder().encodeToString(sha1) + ".c9s"
    }

    fun encryptFileContent(
        keys: MasterKeys,
        plaintext: ByteArray,
    ): ByteArray {
        val headerNonce = ByteArray(GCM_NONCE_BYTES).also(random::nextBytes)
        val contentKey = ByteArray(KEY_BYTES).also(random::nextBytes)
        val headerPayload = RESERVED_HEADER_PREFIX + contentKey
        val headerCiphertext = aesGcmEncrypt(keys.encryptionKey, headerNonce, headerPayload, ByteArray(0))
        val totalChunks = if (plaintext.isEmpty()) 0 else (plaintext.size + CHUNK_PAYLOAD_BYTES - 1) / CHUNK_PAYLOAD_BYTES
        val output = ByteArray(HEADER_BYTES + plaintext.size + totalChunks * CHUNK_OVERHEAD_BYTES)
        var pos = 0
        System.arraycopy(headerNonce, 0, output, pos, GCM_NONCE_BYTES)
        pos += GCM_NONCE_BYTES
        System.arraycopy(headerCiphertext, 0, output, pos, headerCiphertext.size)
        pos += headerCiphertext.size

        var chunkIndex = 0L
        var srcOffset = 0
        while (srcOffset < plaintext.size) {
            val len = minOf(CHUNK_PAYLOAD_BYTES, plaintext.size - srcOffset)
            val chunkPlain = plaintext.copyOfRange(srcOffset, srcOffset + len)
            val chunkNonce = ByteArray(GCM_NONCE_BYTES).also(random::nextBytes)
            val aad = chunkAad(chunkIndex, headerNonce)
            val chunkCipher = aesGcmEncrypt(contentKey, chunkNonce, chunkPlain, aad)
            System.arraycopy(chunkNonce, 0, output, pos, GCM_NONCE_BYTES)
            pos += GCM_NONCE_BYTES
            System.arraycopy(chunkCipher, 0, output, pos, chunkCipher.size)
            pos += chunkCipher.size
            srcOffset += len
            chunkIndex++
        }
        contentKey.fill(0)
        return output
    }

    fun decryptFileContent(
        keys: MasterKeys,
        ciphertext: ByteArray,
    ): ByteArray {
        require(ciphertext.size >= HEADER_BYTES) { "Encrypted file shorter than 68-byte header" }
        val headerNonce = ciphertext.copyOfRange(0, GCM_NONCE_BYTES)
        val headerCipher = ciphertext.copyOfRange(GCM_NONCE_BYTES, HEADER_BYTES)
        val headerPayload = aesGcmDecrypt(keys.encryptionKey, headerNonce, headerCipher, ByteArray(0))
        val contentKey = headerPayload.copyOfRange(8, 8 + KEY_BYTES)
        try {
            val bodyLen = ciphertext.size - HEADER_BYTES
            if (bodyLen == 0) return ByteArray(0)
            val out = java.io.ByteArrayOutputStream(bodyLen)
            var pos = HEADER_BYTES
            var chunkIndex = 0L
            while (pos < ciphertext.size) {
                val chunkEnd = minOf(pos + FULL_CHUNK_BYTES, ciphertext.size)
                require(chunkEnd - pos >= CHUNK_OVERHEAD_BYTES) { "Truncated chunk $chunkIndex" }
                val chunkNonce = ciphertext.copyOfRange(pos, pos + GCM_NONCE_BYTES)
                val chunkCipher = ciphertext.copyOfRange(pos + GCM_NONCE_BYTES, chunkEnd)
                val aad = chunkAad(chunkIndex, headerNonce)
                val plain = aesGcmDecrypt(contentKey, chunkNonce, chunkCipher, aad)
                out.write(plain)
                pos = chunkEnd
                chunkIndex++
            }
            return out.toByteArray()
        } finally {
            contentKey.fill(0)
            headerPayload.fill(0)
        }
    }

    fun plaintextSizeOf(ciphertextSize: Long): Long? {
        if (ciphertextSize < HEADER_BYTES) return null
        val body = ciphertextSize - HEADER_BYTES
        if (body == 0L) return 0L
        val fullChunks = body / FULL_CHUNK_BYTES
        val remainder = body % FULL_CHUNK_BYTES
        if (remainder == 0L) return fullChunks * CHUNK_PAYLOAD_BYTES
        if (remainder < CHUNK_OVERHEAD_BYTES) return null
        return fullChunks * CHUNK_PAYLOAD_BYTES + (remainder - CHUNK_OVERHEAD_BYTES)
    }

    private fun chunkAad(
        chunkIndex: Long,
        headerNonce: ByteArray,
    ): ByteArray =
        ByteBuffer.allocate(8 + headerNonce.size)
            .putLong(chunkIndex)
            .put(headerNonce)
            .array()

    private fun aesGcmEncrypt(
        key: ByteArray,
        nonce: ByteArray,
        plaintext: ByteArray,
        aad: ByteArray,
    ): ByteArray {
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(key, "AES"), GCMParameterSpec(GCM_TAG_BITS, nonce))
        if (aad.isNotEmpty()) cipher.updateAAD(aad)
        return cipher.doFinal(plaintext)
    }

    private fun aesGcmDecrypt(
        key: ByteArray,
        nonce: ByteArray,
        ciphertext: ByteArray,
        aad: ByteArray,
    ): ByteArray {
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(key, "AES"), GCMParameterSpec(GCM_TAG_BITS, nonce))
        if (aad.isNotEmpty()) cipher.updateAAD(aad)
        return cipher.doFinal(ciphertext)
    }

    private fun deriveKek(
        passphrase: CharArray,
        salt: ByteArray,
        cost: Int,
        blockSize: Int,
    ): ByteArray {
        val normalized = Normalizer.normalize(String(passphrase), Normalizer.Form.NFC)
        return SCrypt.generate(
            normalized.toByteArray(Charsets.UTF_8),
            salt,
            cost,
            blockSize,
            SCRYPT_PARALLELISM,
            KEY_BYTES,
        )
    }

    private fun rfc3394Wrap(
        kek: ByteArray,
        key: ByteArray,
    ): ByteArray {
        val engine = AESWrapEngine()
        engine.init(true, KeyParameter(kek))
        return engine.wrap(key, 0, key.size)
    }

    private fun rfc3394Unwrap(
        kek: ByteArray,
        wrapped: ByteArray,
    ): ByteArray {
        val engine = AESWrapEngine()
        engine.init(false, KeyParameter(kek))
        return engine.unwrap(wrapped, 0, wrapped.size)
    }

    private fun computeVersionMac(
        macKey: ByteArray,
        version: Int,
    ): ByteArray = hmacSha256(macKey, ByteBuffer.allocate(4).putInt(version).array())

    private fun hmacSha256(
        key: ByteArray,
        data: ByteArray,
    ): ByteArray {
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(key, "HmacSHA256"))
        return mac.doFinal(data)
    }

    private fun encodeBase32NoPad(bytes: ByteArray): String {
        val out = StringBuilder((bytes.size * 8 + 4) / 5)
        var buffer = 0
        var bitsLeft = 0
        for (b in bytes) {
            buffer = (buffer shl 8) or (b.toInt() and 0xff)
            bitsLeft += 8
            while (bitsLeft >= 5) {
                out.append(BASE32_ALPHABET[(buffer ushr (bitsLeft - 5)) and 0x1f])
                bitsLeft -= 5
            }
        }
        if (bitsLeft > 0) {
            out.append(BASE32_ALPHABET[(buffer shl (5 - bitsLeft)) and 0x1f])
        }
        return out.toString()
    }
}

/**
 * Minimal Cryptomator v8 directory/file layout client over a [CloudProvider] for measuring SPI round-trips.
 */
class CryptomatorV8VaultClient(
    private val inner: CloudProvider,
    private val keys: CryptomatorV8Spike.MasterKeys,
    private val config: CryptomatorV8Spike.VaultConfig,
    private val scratchDir: Path,
) {
    private val dirIdCache = mutableMapOf<String, String>("/" to "")

    fun clearDirIdCache() {
        dirIdCache.clear()
        dirIdCache["/"] = ""
    }

    suspend fun initRoot() {
        val rootPath = CryptomatorV8Spike.dirStoragePath(keys, "")
        inner.createFolder(rootPath)
    }

    suspend fun createDirectory(logicalPath: String): String {
        val normalized = logicalPath.trimEnd('/')
        val parentPath = normalized.substringBeforeLast('/').ifEmpty { "/" }
        val name = normalized.substringAfterLast('/')
        val parentDirId = resolveDirId(parentPath)
        val parentBucket = CryptomatorV8Spike.dirStoragePath(keys, parentDirId)
        val encName = CryptomatorV8Spike.encryptName(keys, name, parentDirId)
        val nodeName = CryptomatorV8Spike.deflateName(encName, config.shorteningThreshold)
        val nodePath = "$parentBucket/$nodeName"
        inner.createFolder(nodePath)
        if (nodeName.endsWith(".c9s")) {
            uploadBytes("$nodePath/name.c9s", encName.toByteArray(Charsets.UTF_8))
        }
        val newDirId = UUID.randomUUID().toString()
        uploadBytes("$nodePath/dir.c9r", newDirId.toByteArray(Charsets.UTF_8))
        val newBucket = CryptomatorV8Spike.dirStoragePath(keys, newDirId)
        inner.createFolder(newBucket)
        dirIdCache[normalized] = newDirId
        return newDirId
    }

    suspend fun uploadFile(
        logicalPath: String,
        plaintext: ByteArray,
    ) {
        val parentPath = logicalPath.substringBeforeLast('/').ifEmpty { "/" }
        val name = logicalPath.substringAfterLast('/')
        val parentDirId = resolveDirId(parentPath)
        val parentBucket = CryptomatorV8Spike.dirStoragePath(keys, parentDirId)
        val encName = CryptomatorV8Spike.encryptName(keys, name, parentDirId)
        val nodeName = CryptomatorV8Spike.deflateName(encName, config.shorteningThreshold)
        val ciphertext = CryptomatorV8Spike.encryptFileContent(keys, plaintext)
        if (nodeName.endsWith(".c9s")) {
            val nodePath = "$parentBucket/$nodeName"
            inner.createFolder(nodePath)
            uploadBytes("$nodePath/name.c9s", encName.toByteArray(Charsets.UTF_8))
            uploadBytes("$nodePath/contents.c9r", ciphertext)
        } else {
            uploadBytes("$parentBucket/$nodeName", ciphertext)
        }
    }

    suspend fun downloadFile(logicalPath: String): ByteArray {
        val parentPath = logicalPath.substringBeforeLast('/').ifEmpty { "/" }
        val name = logicalPath.substringAfterLast('/')
        val parentDirId = resolveDirId(parentPath)
        val parentBucket = CryptomatorV8Spike.dirStoragePath(keys, parentDirId)
        val encName = CryptomatorV8Spike.encryptName(keys, name, parentDirId)
        val nodeName = CryptomatorV8Spike.deflateName(encName, config.shorteningThreshold)
        val remotePath =
            if (nodeName.endsWith(".c9s")) "$parentBucket/$nodeName/contents.c9r" else "$parentBucket/$nodeName"
        val ciphertext = downloadBytes(remotePath)
        return CryptomatorV8Spike.decryptFileContent(keys, ciphertext)
    }

    suspend fun listDirectory(logicalPath: String): List<Pair<String, Boolean>> {
        val normalized = logicalPath.trimEnd('/').ifEmpty { "/" }
        val dirId = resolveDirId(normalized)
        val bucket = CryptomatorV8Spike.dirStoragePath(keys, dirId)
        val entries = inner.listChildren(bucket)
        val results = mutableListOf<Pair<String, Boolean>>()
        for (item in entries) {
            if (item.name == "dirid.c9r" || item.name.endsWith(".c9u")) continue
            val isShort = item.name.endsWith(".c9s")
            val isDir =
                if (!item.isFolder) {
                    false
                } else {
                    val children = inner.listChildren(item.path).map { it.name }.toSet()
                    "dir.c9r" in children
                }
            val encName =
                if (isShort) {
                    downloadBytes("${item.path}/name.c9s").toString(Charsets.UTF_8)
                } else {
                    item.name
                }
            val clearName = CryptomatorV8Spike.decryptName(keys, encName, dirId)
            results += clearName to isDir
        }
        return results
    }

    suspend fun renameFile(
        logicalPath: String,
        newName: String,
    ) {
        val parentPath = logicalPath.substringBeforeLast('/').ifEmpty { "/" }
        val oldName = logicalPath.substringAfterLast('/')
        val parentDirId = resolveDirId(parentPath)
        val parentBucket = CryptomatorV8Spike.dirStoragePath(keys, parentDirId)
        val oldEnc = CryptomatorV8Spike.encryptName(keys, oldName, parentDirId)
        val oldNode = CryptomatorV8Spike.deflateName(oldEnc, config.shorteningThreshold)
        val newEnc = CryptomatorV8Spike.encryptName(keys, newName, parentDirId)
        val newNode = CryptomatorV8Spike.deflateName(newEnc, config.shorteningThreshold)
        inner.move("$parentBucket/$oldNode", "$parentBucket/$newNode")
    }

    suspend fun moveFolder(
        fromLogicalPath: String,
        toLogicalPath: String,
    ) {
        val src = fromLogicalPath.trimEnd('/')
        val dst = toLogicalPath.trimEnd('/')
        val srcParent = src.substringBeforeLast('/').ifEmpty { "/" }
        val dstParent = dst.substringBeforeLast('/').ifEmpty { "/" }
        val srcName = src.substringAfterLast('/')
        val dstName = dst.substringAfterLast('/')
        val srcParentDirId = resolveDirId(srcParent)
        val dstParentDirId = resolveDirId(dstParent)
        val srcBucket = CryptomatorV8Spike.dirStoragePath(keys, srcParentDirId)
        val dstBucket = CryptomatorV8Spike.dirStoragePath(keys, dstParentDirId)
        val srcNode = CryptomatorV8Spike.deflateName(CryptomatorV8Spike.encryptName(keys, srcName, srcParentDirId), config.shorteningThreshold)
        val dstEnc = CryptomatorV8Spike.encryptName(keys, dstName, dstParentDirId)
        val dstNode = CryptomatorV8Spike.deflateName(dstEnc, config.shorteningThreshold)
        inner.move("$srcBucket/$srcNode", "$dstBucket/$dstNode")
        val movedDirId = dirIdCache.remove(src)
        if (movedDirId != null) {
            dirIdCache[dst] = movedDirId
        }
    }

    private suspend fun resolveDirId(logicalPath: String): String {
        val normalized = logicalPath.trimEnd('/').ifEmpty { "/" }
        dirIdCache[normalized]?.let { return it }
        val parentPath = normalized.substringBeforeLast('/').ifEmpty { "/" }
        val name = normalized.substringAfterLast('/')
        val parentDirId = resolveDirId(parentPath)
        val parentBucket = CryptomatorV8Spike.dirStoragePath(keys, parentDirId)
        val encName = CryptomatorV8Spike.encryptName(keys, name, parentDirId)
        val nodeName = CryptomatorV8Spike.deflateName(encName, config.shorteningThreshold)
        val dirId = downloadBytes("$parentBucket/$nodeName/dir.c9r").toString(Charsets.UTF_8)
        dirIdCache[normalized] = dirId
        return dirId
    }

    private suspend fun uploadBytes(
        remotePath: String,
        bytes: ByteArray,
    ): CloudItem {
        val tmp = Files.createTempFile(scratchDir, "cm-up-", ".tmp")
        return try {
            Files.write(tmp, bytes)
            inner.upload(tmp, remotePath)
        } finally {
            Files.deleteIfExists(tmp)
        }
    }

    private suspend fun downloadBytes(remotePath: String): ByteArray {
        val tmp = Files.createTempFile(scratchDir, "cm-dn-", ".tmp")
        return try {
            inner.download(remotePath, tmp)
            Files.readAllBytes(tmp)
        } finally {
            Files.deleteIfExists(tmp)
        }
    }
}
