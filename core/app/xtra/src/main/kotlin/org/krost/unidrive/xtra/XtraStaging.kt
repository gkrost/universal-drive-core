package org.krost.unidrive.xtra

import org.krost.unidrive.FrozenNames
import org.krost.unidrive.PathUploadSource
import org.krost.unidrive.UploadSource
import org.krost.unidrive.io.createOwnerOnlyTempDirectory
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.util.concurrent.TimeUnit

/**
 * Where X-tra keeps the ciphertext it cannot derive again: age-v1 and Tink uploads (fresh randomness per run) and
 * downloads until they decrypt as they arrive. Never the shared temp folder itself, whose ACL on Windows can grant
 * other principals Modify: a per-process folder only the current user can reach ([createOwnerOnlyTempDirectory]), made
 * on first use and made again if a temp cleaner removed it.
 *
 * The first use also sweeps what earlier runs left in the temp root: `unidrive-xtra-*` folders and `xtra-*.tmp` files,
 * each untouched for a day.
 */
internal object XtraStaging {
    private const val DIR_PREFIX = FrozenNames.XTRA_STAGING_DIR_PREFIX
    private val staleMillis = TimeUnit.DAYS.toMillis(1)

    @Volatile private var dir: Path? = null

    /** A new empty file in this process's owner-only staging folder; the caller deletes it. */
    fun newFile(): Path = Files.createTempFile(folder(), "xtra-", ".tmp")

    @Synchronized
    private fun folder(): Path {
        dir?.takeIf { Files.isDirectory(it) }?.let { return it }
        val tempRoot = Path.of(System.getProperty("java.io.tmpdir"))
        if (dir == null) sweep(tempRoot, System.currentTimeMillis())
        return createOwnerOnlyTempDirectory(tempRoot, DIR_PREFIX).also { dir = it }
    }

    /** Removes the staging left in [tempRoot] by earlier runs: untouched for a day before [nowMillis]. Best effort. */
    internal fun sweep(
        tempRoot: Path,
        nowMillis: Long,
    ) {
        val entries = runCatching { Files.list(tempRoot).use { it.toList() } }.getOrDefault(emptyList())
        for (entry in entries) {
            val attrs =
                runCatching {
                    Files.readAttributes(entry, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
                }.getOrNull() ?: continue
            if (attrs.isSymbolicLink || attrs.isOther) continue
            val name = entry.fileName.toString()
            val ours =
                (name.startsWith(DIR_PREFIX) && attrs.isDirectory) ||
                    (name.startsWith("xtra-") && name.endsWith(".tmp") && attrs.isRegularFile)
            if (!ours || entry == dir) continue
            if (nowMillis - attrs.lastModifiedTime().toMillis() < staleMillis) continue
            runCatching { deleteTree(entry) }
        }
    }

    private fun deleteTree(path: Path) {
        val attrs = Files.readAttributes(path, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
        if (attrs.isDirectory && !attrs.isSymbolicLink && !attrs.isOther) {
            Files.list(path).use { children -> children.toList().forEach { runCatching { deleteTree(it) } } }
        }
        Files.deleteIfExists(path)
    }
}

/**
 * Ciphertext staged in [file] for the upload of [plain]: the bytes are the file's, everything a provider records is the
 * plaintext's. [resumeKey] and [localPath] are null, so every provider reads through [open] and keeps no resume record.
 */
internal class StagedCiphertextSource(
    private val file: PathUploadSource,
    private val plain: UploadSource,
) : UploadSource {
    override val length: Long get() = file.length

    override val modifiedMillis: Long get() = plain.modifiedMillis

    override val createdMillis: Long? get() = plain.createdMillis

    override val resumeKey: String? get() = null

    override val localPath: Path? get() = null

    override fun open(offset: Long): InputStream = file.open(offset)

    override fun ensureUnchanged() = file.ensureUnchanged()
}
