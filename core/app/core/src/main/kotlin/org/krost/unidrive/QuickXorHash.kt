package org.krost.unidrive

import java.io.InputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.Base64

/**
 * Microsoft's QuickXorHash (the "QuickXorHash algorithm" document of the OneDrive developer docs).
 *
 * A circular 160-bit register: byte k of the input is XORed in at bit offset `(11 * k) mod 160`, bits that
 * pass bit 159 wrap to bit 0. At the end the 64-bit little-endian input length is XORed into bytes 12..19.
 * Its little-endian bit order is the byte layout OneDrive reports. The offsets repeat every 160 bytes, so [update] only
 * XORs the input into a block of that size, which the JIT vectorises, and [digest] shifts that block in once (#1718).
 *
 * Lives here rather than in the engine so the OneDrive provider can compare a local file with the
 * `quickXorHash` of a remote item without depending on the engine.
 */
class QuickXorHash {
    private val block = ByteArray(BLOCK_BYTES)
    private var lengthSoFar = 0L

    fun update(
        buffer: ByteArray,
        offset: Int,
        length: Int,
    ) {
        val end = offset + length
        val at = (lengthSoFar % BLOCK_BYTES).toInt()
        var i = offset + minOf(length, (BLOCK_BYTES - at) % BLOCK_BYTES)
        fold(buffer, offset, i - offset, at)
        while (end - i >= BLOCK_BYTES) {
            foldBlock(buffer, i)
            i += BLOCK_BYTES
        }
        fold(buffer, i, end - i, 0)
        lengthSoFar += length
    }

    private fun fold(
        buffer: ByteArray,
        offset: Int,
        length: Int,
        at: Int,
    ) {
        for (j in 0 until length) block[at + j] = (block[at + j].toInt() xor buffer[offset + j].toInt()).toByte()
    }

    // A constant length in a method of its own: the shape the JIT vectorises.
    private fun foldBlock(
        buffer: ByteArray,
        offset: Int,
    ) {
        val into = block
        for (j in 0 until BLOCK_BYTES) into[j] = (into[j].toInt() xor buffer[offset + j].toInt()).toByte()
    }

    /** The 20-byte hash of what was fed so far; does not change the state, so more input may follow. */
    fun digest(): ByteArray {
        val result = ByteArray(WIDTH_BYTES)
        for (k in 0 until BLOCK_BYTES) {
            val position = SHIFT * k % WIDTH_BITS
            val low = position ushr 3
            // The byte shifted to its bit offset spans at most two register bytes.
            val shifted = (block[k].toInt() and 0xFF) shl (position and 7)
            result[low] = (result[low].toInt() xor shifted).toByte()
            val high = (low + 1) % WIDTH_BYTES
            result[high] = (result[high].toInt() xor (shifted ushr 8)).toByte()
        }
        var remaining = lengthSoFar
        for (i in 0 until Long.SIZE_BYTES) {
            val index = WIDTH_BYTES - Long.SIZE_BYTES + i
            result[index] = (result[index].toInt() xor (remaining and 0xFF).toInt()).toByte()
            remaining = remaining ushr 8
        }
        return result
    }

    /** [digest] as Base64, the form OneDrive reports (and compares against). */
    fun digestBase64(): String = Base64.getEncoder().encodeToString(digest())

    companion object {
        private const val WIDTH_BITS = 160
        private const val WIDTH_BYTES = WIDTH_BITS / 8
        private const val SHIFT = 11
        private const val BLOCK_BYTES = WIDTH_BITS

        /** The QuickXorHash of the file at [path], Base64 as OneDrive reports it. */
        fun of(path: Path): String = Files.newInputStream(path).use { of(it) }

        /** The QuickXorHash of everything [input] yields, Base64 as OneDrive reports it. Does not close [input]. */
        fun of(input: InputStream): String {
            val qxh = QuickXorHash()
            val buffer = ByteArray(64 * 1024)
            var read: Int
            while (input.read(buffer).also { read = it } != -1) {
                qxh.update(buffer, 0, read)
            }
            return qxh.digestBase64()
        }
    }
}
