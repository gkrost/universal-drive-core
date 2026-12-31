package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.StoredObject
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.nio.ByteBuffer
import java.time.Instant

/**
 * gkrost/unidrive-cli#976: a [CloudItem] as bytes and back, every field, for the enumeration's spilled change set
 * ([SpilledChanges]). A string is written char by char (UTF-16 units), so a name with a lone surrogate comes back as it
 * went in. A field added to [CloudItem] or [StoredObject] must be added here too: `CloudItemCodecTest` counts them.
 */
internal object CloudItemCodec {
    // The booleans of an item, one bit each.
    private const val FOLDER = 1
    private const val DELETED = 2
    private const val HYDRATED = 4
    private const val ACCESS_REVOKED = 8
    private const val NAME_OVERRIDDEN = 16
    private const val TRASHED = 32
    private const val KEPT_BOTH = 64
    private const val BACKUP = 128

    fun encode(item: CloudItem): ByteArray {
        val bytes = ByteArrayOutputStream(INITIAL_BYTES)
        DataOutputStream(bytes).use { out ->
            out.writeText(item.id)
            out.writeText(item.name)
            out.writeText(item.path)
            out.writeLong(item.size)
            out.writeInstant(item.modified)
            out.writeInstant(item.created)
            out.writeText(item.hash)
            out.writeText(item.mimeType)
            out.writeInt(flagsOf(item))
            out.writeText(item.parentId)
            out.writeText(item.version)
            out.writeText(item.contentId)
            out.writeText(item.sentSha256)
            val stored = item.storedObject
            out.writeBoolean(stored != null)
            if (stored != null) {
                out.writeText(stored.id)
                out.writeText(stored.bucket)
                out.writeText(stored.encoding)
                out.writeLong(stored.size)
                out.writeText(stored.modifiedRaw)
                out.writeInstant(stored.updatedAt)
            }
        }
        return bytes.toByteArray()
    }

    fun decode(bytes: ByteArray): CloudItem =
        DataInputStream(ByteArrayInputStream(bytes)).use { input ->
            val id = input.readRequired(input.available())
            val name = input.readRequired(input.available())
            val path = input.readRequired(input.available())
            val size = input.readLong()
            val modified = input.readInstant()
            val created = input.readInstant()
            val hash = input.readText(input.available())
            val mimeType = input.readText(input.available())
            val flags = input.readInt()
            val parentId = input.readText(input.available())
            val version = input.readText(input.available())
            val contentId = input.readText(input.available())
            val sentSha256 = input.readText(input.available())
            val stored =
                if (!input.readBoolean()) {
                    null
                } else {
                    StoredObject(
                        id = input.readRequired(input.available()),
                        bucket = input.readRequired(input.available()),
                        encoding = input.readText(input.available()),
                        size = input.readLong(),
                        modifiedRaw = input.readText(input.available()),
                        updatedAt = input.readInstant(),
                    )
                }
            CloudItem(
                id = id,
                name = name,
                path = path,
                size = size,
                isFolder = flags and FOLDER != 0,
                modified = modified,
                created = created,
                hash = hash,
                mimeType = mimeType,
                deleted = flags and DELETED != 0,
                hydrated = flags and HYDRATED != 0,
                parentId = parentId,
                accessRevoked = flags and ACCESS_REVOKED != 0,
                nameOverridden = flags and NAME_OVERRIDDEN != 0,
                trashed = flags and TRASHED != 0,
                version = version,
                keptBoth = flags and KEPT_BOTH != 0,
                contentId = contentId,
                backup = flags and BACKUP != 0,
                sentSha256 = sentSha256,
                storedObject = stored,
            )
        }

    private fun flagsOf(item: CloudItem): Int {
        var flags = 0
        if (item.isFolder) flags = flags or FOLDER
        if (item.deleted) flags = flags or DELETED
        if (item.hydrated) flags = flags or HYDRATED
        if (item.accessRevoked) flags = flags or ACCESS_REVOKED
        if (item.nameOverridden) flags = flags or NAME_OVERRIDDEN
        if (item.trashed) flags = flags or TRASHED
        if (item.keptBoth) flags = flags or KEPT_BOTH
        if (item.backup) flags = flags or BACKUP
        return flags
    }

    // -1: null; otherwise the length in chars, then the chars.
    private fun DataOutputStream.writeText(text: String?) {
        if (text == null) return writeInt(-1)
        writeInt(text.length)
        writeChars(text)
    }

    private fun DataInputStream.readText(remaining: Int): String? {
        val length = readInt()
        if (length < 0) return null
        if (length > remaining / 2) throw EOFException()
        val bytes = ByteArray(length * 2).also(::readFully)
        val chars = CharArray(length)
        ByteBuffer.wrap(bytes).asCharBuffer().get(chars)
        return String(chars)
    }

    private fun DataInputStream.readRequired(remaining: Int): String = checkNotNull(readText(remaining)) { "a field that is never null read as null" }

    private fun DataOutputStream.writeInstant(instant: Instant?) {
        writeBoolean(instant != null)
        if (instant == null) return
        writeLong(instant.epochSecond)
        writeInt(instant.nano)
    }

    private fun DataInputStream.readInstant(): Instant? = if (!readBoolean()) null else Instant.ofEpochSecond(readLong(), readInt().toLong())

    private const val INITIAL_BYTES = 256
}
