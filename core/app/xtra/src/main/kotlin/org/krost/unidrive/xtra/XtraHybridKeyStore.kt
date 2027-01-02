package org.krost.unidrive.xtra

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.OwnerOnlyAtomicWrite
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.security.InvalidKeyException
import java.security.KeyFactory
import java.security.KeyPairGenerator
import java.security.MessageDigest
import java.security.PrivateKey
import java.security.PublicKey
import java.security.SecureRandom
import java.security.interfaces.XECPublicKey
import java.security.spec.NamedParameterSpec
import java.security.spec.PKCS8EncodedKeySpec
import java.security.spec.X509EncodedKeySpec
import java.security.spec.XECPublicKeySpec
import javax.crypto.Cipher
import javax.crypto.KEM
import javax.crypto.KeyAgreement
import javax.crypto.SecretKeyFactory
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.PBEKeySpec
import javax.crypto.spec.SecretKeySpec

class XtraHybridKeyStore(
    private val keyPath: Path,
) {
    private var keys: HybridKeyMaterial? = null

    private var loadedFile: ByteArray? = null

    val path: Path
        get() = keyPath

    val isLoaded: Boolean
        get() = keys != null

    fun exists(): Boolean = Files.exists(keyPath)

    fun generate(passphrase: CharArray) {
        requirePassphrase(passphrase)
        check(!exists()) { "X-tra hybrid key file already exists, refusing to replace it: $keyPath" }
        val material = generateHybridKeyMaterial()
        loadedFile = writeKeyFile(keyPath, passphrase, material, createNew = true)
        keys = material
    }

    fun load(passphrase: CharArray) {
        val blob = Files.readAllBytes(keyPath)
        keys = openKeyFile(blob, passphrase, keyPath.toString())
        loadedFile = blob
    }

    fun opens(passphrase: CharArray): Boolean =
        runCatching { openKeyFile(Files.readAllBytes(keyPath), passphrase, keyPath.toString()).zero() }.isSuccess

    fun changePassphrase(newPassphrase: CharArray) {
        val material = checkNotNull(keys) { "Key not loaded — call load() first" }
        requirePassphrase(newPassphrase)
        withKeyFileLock(keyPath) {
            check(Files.readAllBytes(keyPath).contentEquals(loadedFile)) { keyFileChangedSinceLoad(keyPath) }
            loadedFile = writeKeyFile(keyPath, newPassphrase, material)
        }
    }

    fun wrapKey(fileKey: ByteArray): ByteArray {
        val material = checkNotNull(keys) { "Key not loaded" }
        if (fileKey.size != FILE_KEY_LENGTH) {
            throw XtraFileKeyRefusedException("X-tra file key is ${fileKey.size} bytes, not $FILE_KEY_LENGTH")
        }
        val (sharedSecret, kemCiphertext) = xWingEncapsulate(material.mlKemPublic, material.x25519PublicRaw)
        try {
            val nonce = ByteArray(NONCE_LENGTH).also { SecureRandom().nextBytes(it) }
            val sealedFileKey = gcm(Cipher.ENCRYPT_MODE, sharedSecret, nonce, WRAP_LABEL).doFinal(fileKey)
            return kemCiphertext + nonce + sealedFileKey
        } finally {
            sharedSecret.fill(0)
        }
    }

    fun unwrapKey(wrapped: ByteArray): ByteArray {
        val material = checkNotNull(keys) { "Key not loaded" }
        if (wrapped.size != WRAPPED_KEY_LENGTH) {
            throw XtraFileKeyRefusedException(
                "wrapped file key has ${wrapped.size} bytes, expected $WRAPPED_KEY_LENGTH",
            )
        }
        val kemCiphertext = wrapped.copyOfRange(0, XWING_CT_LENGTH)
        val nonce = wrapped.copyOfRange(XWING_CT_LENGTH, XWING_CT_LENGTH + NONCE_LENGTH)
        val sharedSecret =
            xWingDecapsulate(
                material.mlKemPrivate,
                material.x25519Private,
                material.x25519PublicRaw,
                kemCiphertext,
            )
        try {
            val fileKey =
                gcm(Cipher.DECRYPT_MODE, sharedSecret, nonce, WRAP_LABEL)
                    .doFinal(wrapped, XWING_CT_LENGTH + NONCE_LENGTH, wrapped.size - XWING_CT_LENGTH - NONCE_LENGTH)
            if (fileKey.size != FILE_KEY_LENGTH) {
                val length = fileKey.size
                fileKey.fill(0)
                throw XtraFileKeyRefusedException("X-tra file key is $length bytes, not $FILE_KEY_LENGTH")
            }
            return fileKey
        } finally {
            sharedSecret.fill(0)
        }
    }

    fun exportKey(): ByteArray = Files.readAllBytes(keyPath)

    fun importKey(
        data: ByteArray,
        force: Boolean = false,
    ) {
        require(looksLikeKeyFile(data)) { "The imported bytes are not an X-tra hybrid PQ key file" }
        withKeyFileLock(keyPath) {
            val replaced = exists()
            check(force || !replaced) {
                "A key already exists at $keyPath; import with --force to replace it, after an export of it is safe"
            }
            if (!replaced) {
                createKeyFileExclusively(keyPath, data) {}
                return@withKeyFileLock
            }
            retireKeyFile(keyPath)
            OwnerOnlyAtomicWrite.replace(keyPath, data)
        }
    }

    companion object {
        const val ML_KEM_CIPHERTEXT_LENGTH = 1088
        const val X25519_PUBLIC_KEY_LENGTH = 32
        const val XWING_CT_LENGTH = ML_KEM_CIPHERTEXT_LENGTH + X25519_PUBLIC_KEY_LENGTH
        const val NONCE_LENGTH = 12
        const val FILE_KEY_LENGTH = 32
        const val TAG_LENGTH = 16
        const val WRAPPED_KEY_LENGTH = XWING_CT_LENGTH + NONCE_LENGTH + FILE_KEY_LENGTH + TAG_LENGTH

        val MAGIC: ByteArray = FrozenNames.XTRA_PQ_KEY_MAGIC.toByteArray(Charsets.US_ASCII)
        val WRAP_LABEL: ByteArray = FrozenNames.XTRA_PQ_WRAP_LABEL.toByteArray(Charsets.US_ASCII)
    }
}

private const val VERSION: Byte = 1
private const val KDF_PBKDF2_SHA256: Byte = 1
private const val ITERATIONS = 600_000
private const val MAX_ITERATIONS = 10_000_000
private const val SALT_LENGTH = 16
private const val TAG_BITS = 128
private const val AAD_LENGTH = 4 + 1 + 1 + 4 + SALT_LENGTH + XtraHybridKeyStore.NONCE_LENGTH
private const val MIN_PAYLOAD_LENGTH = 4 + 4 + 4 + XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH

internal val XWING_LABEL: ByteArray = byteArrayOf(0x5c, 0x2e, 0x2f, 0x2f, 0x5e, 0x5c)

internal class HybridKeyMaterial(
    val mlKemPrivate: PrivateKey,
    val mlKemPublic: PublicKey,
    val x25519Private: PrivateKey,
    val x25519PublicRaw: ByteArray,
    val mlKemPkcs8: ByteArray,
    val mlKemX509: ByteArray,
    val x25519Pkcs8: ByteArray,
) {
    fun encode(): ByteArray {
        val size =
            4 + mlKemPkcs8.size +
                4 + mlKemX509.size +
                4 + x25519Pkcs8.size +
                XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH
        return ByteBuffer.allocate(size)
            .putInt(mlKemPkcs8.size).put(mlKemPkcs8)
            .putInt(mlKemX509.size).put(mlKemX509)
            .putInt(x25519Pkcs8.size).put(x25519Pkcs8)
            .put(x25519PublicRaw)
            .array()
    }

    fun zero() {
        mlKemPkcs8.fill(0)
        x25519Pkcs8.fill(0)
    }

    companion object {
        fun decode(payload: ByteArray): HybridKeyMaterial {
            val buf = ByteBuffer.wrap(payload)
            val mlKemPkcs8 = readLengthPrefixed(buf, "ML-KEM private key")
            val mlKemX509 = readLengthPrefixed(buf, "ML-KEM public key")
            val x25519Pkcs8 = readLengthPrefixed(buf, "X25519 private key")
            check(buf.remaining() == XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH) {
                "X-tra hybrid key payload has ${buf.remaining()} trailing bytes, expected ${XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH}"
            }
            val x25519PubRaw = ByteArray(XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH).also { buf.get(it) }
            val mlKemFactory = KeyFactory.getInstance("ML-KEM-768")
            val x25519Factory = KeyFactory.getInstance("X25519")
            val mlKemPriv = mlKemFactory.generatePrivate(PKCS8EncodedKeySpec(mlKemPkcs8))
            val mlKemPub = mlKemFactory.generatePublic(X509EncodedKeySpec(mlKemX509))
            val x25519Priv = x25519Factory.generatePrivate(PKCS8EncodedKeySpec(x25519Pkcs8))
            return HybridKeyMaterial(mlKemPriv, mlKemPub, x25519Priv, x25519PubRaw, mlKemPkcs8, mlKemX509, x25519Pkcs8)
        }
    }
}

private fun readLengthPrefixed(
    buf: ByteBuffer,
    label: String,
): ByteArray {
    check(buf.remaining() >= 4) { "X-tra hybrid key payload truncated before $label length" }
    val len = buf.int
    check(len in 1..buf.remaining()) { "X-tra hybrid key payload has invalid $label length: $len" }
    return ByteArray(len).also { buf.get(it) }
}

private fun generateHybridKeyMaterial(): HybridKeyMaterial {
    val mlKemPair = KeyPairGenerator.getInstance("ML-KEM-768").generateKeyPair()
    val x25519Pair = KeyPairGenerator.getInstance("X25519").generateKeyPair()
    val x25519PubRaw = encodeX25519PublicRaw(x25519Pair.public as XECPublicKey)
    return HybridKeyMaterial(
        mlKemPrivate = mlKemPair.private,
        mlKemPublic = mlKemPair.public,
        x25519Private = x25519Pair.private,
        x25519PublicRaw = x25519PubRaw,
        mlKemPkcs8 = mlKemPair.private.encoded,
        mlKemX509 = mlKemPair.public.encoded,
        x25519Pkcs8 = x25519Pair.private.encoded,
    )
}

internal fun encodeX25519PublicRaw(pub: XECPublicKey): ByteArray {
    val bigEndian = pub.u.toByteArray()
    val start = if (bigEndian.size > 1 && bigEndian[0].toInt() == 0) 1 else 0
    val len = bigEndian.size - start
    require(len <= XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH) {
        "X25519 public key u-coordinate exceeds 32 bytes: $len"
    }
    val out = ByteArray(XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH)
    for (i in 0 until len) {
        out[i] = bigEndian[bigEndian.size - 1 - i]
    }
    return out
}

internal fun decodeX25519PublicRaw(raw: ByteArray): PublicKey {
    if (raw.size != XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH) {
        throw XtraFileKeyRefusedException(
            "X25519 public key has ${raw.size} bytes, expected ${XtraHybridKeyStore.X25519_PUBLIC_KEY_LENGTH}",
        )
    }
    val bigEndian = ByteArray(raw.size) { i -> raw[raw.size - 1 - i] }
    bigEndian[0] = (bigEndian[0].toInt() and 0x7f).toByte()
    val u = java.math.BigInteger(1, bigEndian)
    return KeyFactory.getInstance("X25519").generatePublic(XECPublicKeySpec(NamedParameterSpec.X25519, u))
}

internal fun xWingCombiner(
    ssM: ByteArray,
    ssX: ByteArray,
    ekX: ByteArray,
    pkX: ByteArray,
): ByteArray {
    require(ssM.size == 32 && ssX.size == 32 && ekX.size == 32 && pkX.size == 32) {
        "X-Wing combiner inputs must each be 32 bytes"
    }
    val digest = MessageDigest.getInstance("SHA3-256")
    digest.update(ssM)
    digest.update(ssX)
    digest.update(ekX)
    digest.update(pkX)
    digest.update(XWING_LABEL)
    return digest.digest()
}

internal fun xWingEncapsulate(
    mlKemPublic: PublicKey,
    x25519PublicRaw: ByteArray,
): Pair<ByteArray, ByteArray> {
    val kem = KEM.getInstance("ML-KEM-768")
    val encapsulated = kem.newEncapsulator(mlKemPublic).encapsulate()
    val ssM = encapsulated.key().encoded
    var ephPair: java.security.KeyPair? = null
    var ssX: ByteArray? = null
    try {
        val ctM = encapsulated.encapsulation()
        val generated = KeyPairGenerator.getInstance("X25519").generateKeyPair()
        ephPair = generated
        val ekX = encodeX25519PublicRaw(generated.public as XECPublicKey)
        val peerPub = decodeX25519PublicRaw(x25519PublicRaw)
        val agreed = agreeX25519(generated.private, peerPub)
        ssX = agreed
        requireNonZeroSharedSecret(agreed)
        val ss = xWingCombiner(ssM, agreed, ekX, x25519PublicRaw)
        return ss to (ctM + ekX)
    } finally {
        ssM.fill(0)
        ssX?.fill(0)
        runCatching { encapsulated.key().destroy() }
        ephPair?.let { runCatching { it.private.destroy() } }
    }
}

internal fun xWingDecapsulate(
    mlKemPrivate: PrivateKey,
    x25519Private: PrivateKey,
    x25519PublicRaw: ByteArray,
    ct: ByteArray,
): ByteArray {
    if (ct.size != XtraHybridKeyStore.XWING_CT_LENGTH) {
        throw XtraFileKeyRefusedException(
            "X-Wing ciphertext has ${ct.size} bytes, expected ${XtraHybridKeyStore.XWING_CT_LENGTH}",
        )
    }
    val ctM = ct.copyOfRange(0, XtraHybridKeyStore.ML_KEM_CIPHERTEXT_LENGTH)
    val ekX = ct.copyOfRange(XtraHybridKeyStore.ML_KEM_CIPHERTEXT_LENGTH, XtraHybridKeyStore.XWING_CT_LENGTH)
    val kem = KEM.getInstance("ML-KEM-768")
    val secretKey = kem.newDecapsulator(mlKemPrivate).decapsulate(ctM)
    val ssM = secretKey.encoded
    var ssX: ByteArray? = null
    return try {
        val ephPub = decodeX25519PublicRaw(ekX)
        val agreed = agreeX25519(x25519Private, ephPub)
        ssX = agreed
        requireNonZeroSharedSecret(agreed)
        xWingCombiner(ssM, agreed, ekX, x25519PublicRaw)
    } finally {
        ssM.fill(0)
        ssX?.fill(0)
        runCatching { secretKey.destroy() }
    }
}

internal fun agreeX25519(
    privateKey: PrivateKey,
    peerPublic: PublicKey,
): ByteArray =
    try {
        val agreement = KeyAgreement.getInstance("X25519")
        agreement.init(privateKey)
        agreement.doPhase(peerPublic, true)
        agreement.generateSecret()
    } catch (e: InvalidKeyException) {
        throw XtraFileKeyRefusedException("X25519 key agreement rejected peer public key: ${e.message}", e)
    }

internal fun requireNonZeroSharedSecret(ssX: ByteArray) {
    if (ssX.size != 32) {
        ssX.fill(0)
        throw XtraFileKeyRefusedException("X25519 shared secret has invalid length: ${ssX.size}")
    }
    var acc = 0
    for (b in ssX) acc = acc or b.toInt()
    if (acc == 0) {
        throw XtraFileKeyRefusedException("X25519 shared secret is all zero (low-order point)")
    }
}

private fun requirePassphrase(passphrase: CharArray) =
    require(passphrase.size >= XtraKeyManager.MIN_PASSPHRASE_LENGTH) {
        "Passphrase must be at least ${XtraKeyManager.MIN_PASSPHRASE_LENGTH} characters"
    }

private fun looksLikeKeyFile(blob: ByteArray): Boolean =
    blob.size >= AAD_LENGTH + MIN_PAYLOAD_LENGTH + XtraHybridKeyStore.TAG_LENGTH &&
        blob.copyOfRange(0, 4).contentEquals(XtraHybridKeyStore.MAGIC) &&
        blob[4] == VERSION &&
        blob[5] == KDF_PBKDF2_SHA256

private fun sealKeyFile(
    passphrase: CharArray,
    material: HybridKeyMaterial,
): ByteArray {
    val salt = ByteArray(SALT_LENGTH).also { SecureRandom().nextBytes(it) }
    val nonce = ByteArray(XtraHybridKeyStore.NONCE_LENGTH).also { SecureRandom().nextBytes(it) }
    val aad =
        ByteBuffer.allocate(AAD_LENGTH)
            .put(XtraHybridKeyStore.MAGIC)
            .put(VERSION)
            .put(KDF_PBKDF2_SHA256)
            .putInt(ITERATIONS)
            .put(salt)
            .put(nonce)
            .array()
    val payload = material.encode()
    val kek = deriveKek(passphrase, salt, ITERATIONS)
    try {
        return aad + gcm(Cipher.ENCRYPT_MODE, kek, nonce, aad).doFinal(payload)
    } finally {
        kek.fill(0)
        payload.fill(0)
    }
}

private fun openKeyFile(
    blob: ByteArray,
    passphrase: CharArray,
    name: String,
): HybridKeyMaterial {
    check(looksLikeKeyFile(blob)) { "X-tra hybrid PQ key file is corrupted or not one: $name" }
    val iterations = ByteBuffer.wrap(blob, 6, 4).int
    check(iterations in ITERATIONS..MAX_ITERATIONS) {
        "X-tra hybrid PQ key file names an iteration count out of range: $name"
    }
    val salt = blob.copyOfRange(10, 10 + SALT_LENGTH)
    val nonce = blob.copyOfRange(26, 26 + XtraHybridKeyStore.NONCE_LENGTH)
    val aad = blob.copyOfRange(0, AAD_LENGTH)
    val kek = deriveKek(passphrase, salt, iterations)
    val payload =
        try {
            gcm(Cipher.DECRYPT_MODE, kek, nonce, aad).doFinal(blob, AAD_LENGTH, blob.size - AAD_LENGTH)
        } finally {
            kek.fill(0)
        }
    return try {
        HybridKeyMaterial.decode(payload)
    } finally {
        payload.fill(0)
    }
}

private fun writeKeyFile(
    keyPath: Path,
    passphrase: CharArray,
    material: HybridKeyMaterial,
    createNew: Boolean = false,
): ByteArray {
    val blob = sealKeyFile(passphrase, material)
    Files.createDirectories(keyPath.parent)
    val verify = { tmp: Path ->
        val verified = openKeyFile(Files.readAllBytes(tmp), passphrase, tmp.toString())
        try {
            check(
                verified.mlKemPkcs8.contentEquals(material.mlKemPkcs8) &&
                    verified.mlKemX509.contentEquals(material.mlKemX509) &&
                    verified.x25519Pkcs8.contentEquals(material.x25519Pkcs8) &&
                    verified.x25519PublicRaw.contentEquals(material.x25519PublicRaw),
            ) { "The new key file is not what was written; the old one was kept." }
        } finally {
            verified.zero()
        }
    }
    if (createNew) createKeyFileExclusively(keyPath, blob, verify) else OwnerOnlyAtomicWrite.replace(keyPath, blob, verify = verify)
    return blob
}

private fun deriveKek(
    passphrase: CharArray,
    salt: ByteArray,
    iterations: Int,
): ByteArray {
    val spec = PBEKeySpec(passphrase, salt, iterations, XtraHybridKeyStore.FILE_KEY_LENGTH * 8)
    try {
        return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).encoded
    } finally {
        spec.clearPassword()
    }
}

private fun gcm(
    mode: Int,
    key: ByteArray,
    nonce: ByteArray,
    aad: ByteArray,
): Cipher =
    Cipher.getInstance("AES/GCM/NoPadding").also {
        it.init(mode, SecretKeySpec(key, "AES"), GCMParameterSpec(TAG_BITS, nonce))
        it.updateAAD(aad)
    }
