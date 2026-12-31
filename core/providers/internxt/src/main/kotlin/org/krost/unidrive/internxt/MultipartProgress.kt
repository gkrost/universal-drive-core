package org.krost.unidrive.internxt

/**
 * Byte progress of one multipart upload: completed parts plus bytes in flight, reported in plaintext bytes, held below
 * [fileSize] until the caller's final report and never lower than already reported (parts report in any order, a retry
 * or fresh session counts again from 0).
 */
internal class MultipartProgress(
    private val fileSize: Long,
    private val encryptedSize: Long,
    private val onProgress: ((Long, Long) -> Unit)?,
) {
    private val lock = Any()
    private var doneBytes = 0L
    private val inFlight = HashMap<Int, Long>()
    private var reported = -1L

        /** [completedSizes]: ciphertext sizes of the parts the session already holds, by index. */
    fun startSession(completedSizes: Map<Int, Long>) =
        synchronized(lock) {
            doneBytes = completedSizes.values.sum()
            inFlight.clear()
        }

    fun partSent(
        index: Int,
        sent: Long,
    ) = synchronized(lock) {
        inFlight[index] = sent
        report()
    }

    fun partDone(
        index: Int,
        size: Long,
    ) = synchronized(lock) {
        inFlight.remove(index)
        doneBytes += size
        report()
    }

    // Under [lock], so two parts cannot hand the callback their values out of order.
    private fun report() {
        val callback = onProgress ?: return
        if (encryptedSize <= 0 || fileSize <= 0) return
        val cipherBytes = doneBytes + inFlight.values.sum()
        val scaled = (cipherBytes.toDouble() / encryptedSize * fileSize).toLong().coerceIn(0L, fileSize - 1)
        if (scaled <= reported) return
        reported = scaled
        callback(scaled, fileSize)
    }
}
