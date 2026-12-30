package org.krost.unidrive.xtra

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.ContentProof
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.PathUploadSource
import org.krost.unidrive.PlaintextDigestUnused
import org.krost.unidrive.ProviderException
import org.krost.unidrive.DownloadReceipt
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.RemoteContentRefusedForVersionException
import org.krost.unidrive.UploadSource
import org.krost.unidrive.UploadSourceChangedException
import org.krost.unidrive.http.StagingDrops
import org.krost.unidrive.io.OwnerOnly
import org.krost.unidrive.io.createOwnerOnlyFile
import org.krost.unidrive.io.stagingSiblingName
import org.krost.unidrive.io.withLocalIoRetry
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.IOException
import java.io.InputStream
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.attribute.FileTime
import java.nio.file.attribute.PosixFileAttributeView
import java.security.DigestInputStream
import java.security.DigestOutputStream
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.HexFormat
import java.util.UUID
import javax.crypto.AEADBadTagException

/**
 * The content half of the X-tra layer (`xtra_encryption`): a [CloudProvider] decorator that encrypts every file on its
 * way to the inner provider and decrypts it on the way back, so the cloud sees only opaque ciphertext with a
 * self-describing [XtraHeader]. Paths, names and the tree stay as they are; listing sizes are the plaintext's, answered
 * by [XtraPlaintextListings], which the CLI wires below this decorator.
 *
 * Download receipts answer about the plaintext that lands in the destination (byte count, staged stats, digest, target
 * mtime); the inner provider's identity fields ride along, since they name the ciphertext object the row stands for.
 * The hash answers say "cannot tell", deliberately: the provider's content hash names the ciphertext while the engines
 * see plaintext, so [hashAlgorithm] is null (the AEAD tag is the integrity check), [contentMatchesLocal] yields no
 * proof and [reportsContentIds] is false. An upload's answer carries the plaintext's SHA-256 ([CloudItem.sentSha256]);
 * the AEAD binds only the header, so a download of that version is compared with it.
 *
 * The key material is the [strategy]'s, lazy on purpose: only upload and download may demand the passphrase, not
 * commands that merely list. A file without the XTRA header fails its download before any key demand instead of passing
 * plaintext through: answering as encrypted what is not is the one outcome this layer must never produce. A header
 * naming another algorithm is refused the same way with [XtraAlgorithmMismatchException], a retryable failure (see
 * that class); [XtraAlgorithmMismatchMemory] makes later downloads of that version cost no transfer.
 *
 * An AES-GCM upload stages nothing: the inner provider reads a ciphertext derived again on every read
 * ([XtraCiphertextSource], docs/dev/specs/xtra-streaming.md). age-v1 and Tink uploads, and all downloads, stage in this
 * process's owner-only folder ([XtraStaging]), never the shared temp folder.
 */
class XtraEncryptedProvider(
    private val inner: CloudProvider,
    private val strategy: XtraEncryptionStrategy,
) : CloudProvider by inner {
    // Each call decrypts from its own temporary ciphertext file.
    override val resumesDownloads: Boolean get() = false

    private val mismatchMemory = XtraAlgorithmMismatchMemory(strategy.algorithmId)
    override fun hashAlgorithm() = null

    override suspend fun contentMatchesLocal(
        remoteId: String,
        remotePath: String,
        local: Path,
    ): ContentProof? = null

    override val reportsContentIds: Boolean get() = false

    // A share link would serve the stored ciphertext, unreadable to whoever follows it, so the layer refuses; links that
    // exist already stay listable and revocable through the delegation.
    override suspend fun share(
        path: String,
        expiryHours: Int,
        password: String?,
    ): CapabilityResult<String> =
        CapabilityResult.Unsupported(
            Capability.Share,
            "X-tra encrypts this profile's content on the client — a share link would serve ciphertext its readers cannot open",
        )

    // The inner provider's time change would answer the ciphertext's item (size, hash), which the engine must not record
    // for the plaintext; a time set after the upload rides the next upload here.
    override fun capabilities(): Set<Capability> = inner.capabilities() - Capability.SetModifiedTime

    override suspend fun setModifiedTime(
        remoteId: String,
        remotePath: String,
        modified: java.time.Instant,
        ifMatch: String?,
    ): CapabilityResult<CloudItem> = CapabilityResult.Unsupported(Capability.SetModifiedTime, "X-tra does not change a stored object's time in place")

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem = uploadOf({ PathUploadSource(localPath) }, remotePath, existingRemoteId, ifMatchETag, onProgress)

    // The source form seals too; `by inner` alone would hand the plaintext to the inner provider.
    override suspend fun upload(
        source: UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem = uploadOf({ source }, remotePath, existingRemoteId, ifMatchETag, onProgress)

    // A plaintext that changes under an AES-GCM upload restarts it from a fresh [plain] under a new file key and IV, so
    // changed bytes never reuse a nonce.
    private suspend fun uploadOf(
        plain: () -> UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        mismatchMemory.forget(existingRemoteId, remotePath)
        var attempt = 1
        while (true) {
            try {
                val source = withContext(Dispatchers.IO) { plain() }
                return uploadSealed(strategy, source) { sealed -> inner.upload(sealed, remotePath, existingRemoteId, ifMatchETag, onProgress) }
            } catch (e: IOException) {
                if (attempt++ >= SOURCE_CHANGE_ATTEMPTS || !causedBySourceChange(e)) throw e
            } catch (e: ProviderException) {
                if (attempt++ >= SOURCE_CHANGE_ATTEMPTS || !causedBySourceChange(e)) throw e
            }
        }
    }

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long = mismatchMemory.rememberingRefusal(null, remotePath, { inner.getMetadata(remotePath) }) {
        val tmp = withContext(Dispatchers.IO) { XtraStaging.newFile() }
        try {
            inner.download(remotePath, tmp)
            withContext(Dispatchers.IO) {
                decrypt(strategy, tmp, destination)
                Files.size(destination)
            }
        } finally {
            withContext(NonCancellable + Dispatchers.IO) { Files.deleteIfExists(tmp) }
        }
    }

    override suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long = mismatchMemory.rememberingRefusal(remoteId, remotePath, { inner.getMetadata(remotePath) }) {
        val tmp = withContext(Dispatchers.IO) { XtraStaging.newFile() }
        try {
            inner.downloadById(remoteId, remotePath, tmp)
            withContext(Dispatchers.IO) {
                decrypt(strategy, tmp, destination)
                Files.size(destination)
            }
        } finally {
            withContext(NonCancellable + Dispatchers.IO) { Files.deleteIfExists(tmp) }
        }
    }

    /**
     * The receipt keeps the inner provider's identity fields (they name the ciphertext object) and replaces the byte
     * count, staged stats and digest with what the decryption wrote, the target mtime included.
     */
    override suspend fun downloadWithHash(
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt = mismatchMemory.rememberingRefusal(null, remotePath, { inner.getMetadata(remotePath) }) {
        val tmp = withContext(Dispatchers.IO) { XtraStaging.newFile() }
        try {
            val receipt = withContext(PlaintextDigestUnused) { inner.downloadWithHash(remotePath, tmp, targetMtimeMillis) }
            decryptToDestination(strategy, tmp, destination, receipt, targetMtimeMillis)
        } finally {
            withContext(NonCancellable + Dispatchers.IO) { Files.deleteIfExists(tmp) }
        }
    }

    override suspend fun downloadByIdWithHash(
        remoteId: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt = mismatchMemory.rememberingRefusal(remoteId, remotePath, { inner.getMetadata(remotePath) }) {
        val tmp = withContext(Dispatchers.IO) { XtraStaging.newFile() }
        try {
            val receipt = withContext(PlaintextDigestUnused) { inner.downloadByIdWithHash(remoteId, remotePath, tmp, targetMtimeMillis) }
            decryptToDestination(strategy, tmp, destination, receipt, targetMtimeMillis)
        } finally {
            withContext(NonCancellable + Dispatchers.IO) { Files.deleteIfExists(tmp) }
        }
    }
}

// An AES-GCM upload restarts at most this often on a plaintext that changes under it; then the engines' own retry decides.
private const val SOURCE_CHANGE_ATTEMPTS = 3

private fun causedBySourceChange(e: Throwable): Boolean = generateSequence(e) { it.cause }.take(16).any { it is UploadSourceChangedException }

/**
 * One attempt of an upload of [plain]: a fresh file key and IV, the header, and the ciphertext [send] hands to the inner
 * provider: derived on every read for a strategy with a segment sealer, else encrypted once into an owner-only staging
 * file. The answer is the inner provider's, plaintext-sized, with the plaintext's SHA-256 as what was sent.
 */
private suspend fun uploadSealed(
    strategy: XtraEncryptionStrategy,
    plain: UploadSource,
    send: suspend (UploadSource) -> CloudItem,
): CloudItem {
    val fileKey = ByteArray(32).also { SecureRandom().nextBytes(it) }
    try {
        val iv = ByteArray(strategy.ivLength).also { SecureRandom().nextBytes(it) }
        val header = XtraHeader.serialize(strategy.algorithmId, strategy.wrapFileKey(fileKey), iv)
        val sealer = strategy.segmentSealer(fileKey, iv, header)
        if (sealer != null) {
            val ciphertext = withContext(Dispatchers.IO) { XtraCiphertextSource(plain, header, sealer) }
            return send(ciphertext).plaintextSized(strategy).copy(sentSha256 = ciphertext.plaintextSha256)
        }
        val staged = withContext(Dispatchers.IO) { XtraStaging.newFile() }
        try {
            val digest = MessageDigest.getInstance("SHA-256")
            withContext(Dispatchers.IO) {
                FileOutputStream(staged.toFile()).use { out ->
                    out.write(header)
                    DigestInputStream(plain.open(0), digest).use { input -> strategy.encrypt(input, out, fileKey, iv, header) }
                }
                plain.ensureUnchanged()
            }
            val source = withContext(Dispatchers.IO) { StagedCiphertextSource(PathUploadSource(staged), plain) }
            return send(source).plaintextSized(strategy).copy(sentSha256 = HexFormat.of().formatHex(digest.digest()))
        } finally {
            withContext(NonCancellable + Dispatchers.IO) { Files.deleteIfExists(staged) }
        }
    } finally {
        fileKey.fill(0)
    }
}

private suspend fun decryptToDestination(
    strategy: XtraEncryptionStrategy,
    encryptedFile: Path,
    destination: Path,
    receipt: DownloadReceipt,
    targetMtimeMillis: Long?,
): DownloadReceipt = withContext(Dispatchers.IO) {
    val digest = MessageDigest.getInstance("SHA-256")
    decrypt(strategy, encryptedFile, destination, digest)
    // The mtime the inner provider applied to its staged ciphertext does not survive the decryption (a fresh file), so the
    // wrapper applies the target itself; the mirror restores it only if the receipt says it was not.
    if (targetMtimeMillis != null) Files.setLastModifiedTime(destination, FileTime.fromMillis(targetMtimeMillis))
    val size = Files.size(destination)
    receipt.copy(
        bytesWritten = size,
        plaintextSha256 = HexFormat.of().formatHex(digest.digest()),
        stagedSize = size,
        stagedMtimeMillis = Files.getLastModifiedTime(destination).toMillis(),
        mtimeAppliedBeforePlacement = true,
    )
}

// Reads, decrypts, writes and syncs the whole file: call it on Dispatchers.IO (#1713). [digest] takes the plaintext as it is written.
private suspend fun decrypt(
    strategy: XtraEncryptionStrategy,
    encryptedFile: Path,
    destination: Path,
    digest: MessageDigest? = null,
) {
    FileInputStream(encryptedFile.toFile()).use { input ->
        val header = validHeaderFor(strategy, XtraHeader.read(input), encryptedFile.toString())
        val fileKey = unwrapOrRefuse(strategy, header, encryptedFile)
        try {
            decryptStaged(strategy, input, fileKey, header, destination, encryptedFile, digest)
        } finally {
            // The key's last use is the decrypt (the AES-GCM strategy hands it to SecretKeySpec, which copies).
            fileKey.fill(0)
        }
    }
}

/**
 * The header checks every read path shares (the whole-file download here, [AgeV1Strategy.rangedReader]), so a stored
 * file is answered the same whichever path reads it. Run before the strategy demands a key (its unwrap or identity load
 * asks for the passphrase) or reads a body it did not write. Damaged header bytes are refused like a failed seal, since
 * another attempt reads the same bytes. Two bytes cannot be: the magic (a file without it was stored before X-tra was
 * on and nothing re-encrypts it: a permanent refusal) and the algorithm id (a changed one is indistinguishable from a
 * file of the other algorithm, which must come back after a switch back).
 */
internal fun validHeaderFor(
    strategy: XtraEncryptionStrategy,
    result: XtraHeader.ReadResult,
    name: String,
): XtraHeader.ReadResult.Valid =
    when (result) {
        is XtraHeader.ReadResult.NotEncrypted -> throw plainFileRefusal(name)
        is XtraHeader.ReadResult.Corrupted ->
            throw RemoteContentRefusedDownloadException("XTRA header corrupted: ${result.reason}: $name", "header corrupted")
        is XtraHeader.ReadResult.Valid -> result.also {
            refuseOtherAlgorithm(strategy, it, name)
            refuseMalformed(strategy, it, name)
        }
    }

private fun refuseMalformed(
    strategy: XtraEncryptionStrategy,
    header: XtraHeader.ReadResult.Valid,
    name: String,
) {
    if (header.wrappedKey.size == strategy.wrappedKeyLength && header.iv.size == strategy.ivLength) return
    throw RemoteContentRefusedDownloadException(
        "XTRA header corrupted: wrapped key ${header.wrappedKey.size} / IV ${header.iv.size} bytes, the algorithm " +
            "writes ${strategy.wrappedKeyLength} / ${strategy.ivLength}: $name",
        "header corrupted",
    )
}

// A slot the strategy cannot unwrap is refused like a failed seal; a key store that does not load (wrong passphrase,
// missing file) throws something else and stays this installation's error. It loads before [decryptStaged], since a key
// file's failed GCM tag is an AEADBadTagException the decrypt's catch would refuse as content.
private fun unwrapOrRefuse(
    strategy: XtraEncryptionStrategy,
    header: XtraHeader.ReadResult.Valid,
    encryptedFile: Path,
): ByteArray =
    try {
        strategy.unwrapFileKey(header.wrappedKey)
    } catch (e: XtraFileKeyRefusedException) {
        throw RemoteContentRefusedDownloadException("X-tra file key does not unwrap: $encryptedFile", "authentication failed", e)
    }

// Not a content refusal: see XtraAlgorithmMismatchException.
private fun refuseOtherAlgorithm(
    strategy: XtraEncryptionStrategy,
    header: XtraHeader.ReadResult.Valid,
    name: String,
) {
    if (header.algorithmId == strategy.algorithmId) return
    throw mismatchRefusal(header.algorithmId, strategy.algorithmId, name)
}

// The decryption never writes the destination itself: a segment is written once its tag passes, so a stream failing in
// a later segment would leave earlier plaintext in place of the user's file. It goes into a sibling staging file (same
// directory, so the move is one atomic step), is synced, and replaces the destination only when the whole stream
// authenticated. The staging file is owner-only from the first byte (a decrypted file is the plaintext the layer
// exists to keep from others) and takes an existing destination's permissions before the move.
@Suppress("TooGenericExceptionCaught") // whatever fails (an Error too), the staging file goes and the failure is rethrown
private suspend fun decryptStaged(
    strategy: XtraEncryptionStrategy,
    input: InputStream,
    fileKey: ByteArray,
    header: XtraHeader.ReadResult.Valid,
    destination: Path,
    encryptedFile: Path,
    digest: MessageDigest?,
) {
    val absolute = destination.toAbsolutePath()
    Files.createDirectories(absolute.parent)
    val staging = absolute.resolveSibling(stagingSiblingName(absolute.fileName.toString(), ".${UUID.randomUUID()}${FrozenNames.STAGING_SUFFIX}"))
    try {
        createOwnerOnlyStagingFile(staging)
        FileOutputStream(staging.toFile()).use { out ->
            strategy.decrypt(input, if (digest == null) out else DigestOutputStream(out, digest), fileKey, header.iv, header.bytes)
            out.fd.sync()
        }
        takePreviousPermissions(absolute, staging)
        withLocalIoRetry { Files.move(staging, absolute, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING) }
    } catch (e: AEADBadTagException) {
        // The seal does not authenticate (truncated, spliced or tampered ciphertext, or a changed header): another
        // attempt reads the same bytes, so it is a permanent refusal, neither retryable nor a local edit.
        dropStaging(staging, absolute, e)
        throw RemoteContentRefusedDownloadException("X-tra content failed its integrity check: $encryptedFile", "authentication failed", e)
    } catch (e: Throwable) {
        dropStaging(staging, absolute, e)
        throw e
    }
}

// The empty staging file, owner-only before anything is written. Fails closed like OwnerOnlyAtomicWrite: where the
// restriction cannot be made (Windows without a working ACL change, no modes nor ACLs) it is refused, not left readable.
internal fun createOwnerOnlyStagingFile(
    staging: Path,
    restrict: (Path) -> OwnerOnly.Outcome = OwnerOnly::restrictFile,
    posix: Boolean = FileSystems.getDefault().supportedFileAttributeViews().contains("posix"),
) {
    createOwnerOnlyFile(staging, restrict, posix)
}

// Best effort: the replacement takes the permissions of the file it replaces; when they cannot be read the staging file
// stays owner-only, narrower and never wider. Failing to preserve must not fail a decrypt whose bytes are on disk.
private fun takePreviousPermissions(
    destination: Path,
    staging: Path,
) {
    if (Files.getFileAttributeView(staging, PosixFileAttributeView::class.java) == null) return
    runCatching {
        if (Files.exists(destination)) {
            Files.setPosixFilePermissions(staging, Files.getPosixFilePermissions(destination))
        }
    }
}

// A cleanup that fails must not replace the failure that matters.
private fun dropStaging(
    staging: Path,
    destination: Path,
    failure: Throwable,
) {
    val held = runCatching { Files.size(staging) > 0L }.getOrDefault(false)
    runCatching { Files.deleteIfExists(staging) }.exceptionOrNull()?.let(failure::addSuppressed)
    if (held) StagingDrops.dropped(destination) // a streamed read may hold plaintext of this attempt
}

// A plain file under X-tra: the same bytes answer the same on every attempt, so it is a content refusal the engines
// quarantine, not a provider error they would retry; the mount remembers it until the object's version changes.
private fun plainFileRefusal(name: String) =
    RemoteContentRefusedForVersionException(
        "not encrypted; upload it again under X-tra or turn X-tra off: $name",
        "not encrypted; upload it again under X-tra or turn X-tra off",
    )
