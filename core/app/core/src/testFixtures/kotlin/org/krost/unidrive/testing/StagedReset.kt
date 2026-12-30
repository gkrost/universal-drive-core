package org.krost.unidrive.testing

import kotlinx.coroutines.delay

/**
 * The connection reset of a resume test: it may come only once the partial file holds bytes, or the retry rightly starts from
 * zero and no resume is tested (#1349, #1379). [staged] reads the size of that file.
 *
 * The staging gathers what arrives in a write buffer (at most 256 KiB, #1718) and puts it in the file when the buffer is full, or with
 * a chunk that comes a second after the oldest byte in it (#1407). A test body fills no buffer, so its last [HELD_BACK] bytes are sent one
 * by one, more than a second apart, until the file has grown. Waiting for a file that nothing makes grow cost each test the whole
 * timeout (#1693).
 */
class StagedReset(
    private val timeoutMs: Long = 45_000L,
    private val staged: () -> Long,
) {
    @Volatile private var lapse: IllegalStateException? = null

    /** Sends at most the first [upTo] bytes of the body through [write] (a range of it) and returns once the file holds bytes; the caller then resets. */
    suspend fun sendUntilStaged(
        upTo: Int,
        write: suspend (from: Int, to: Int) -> Unit,
    ) {
        require(upTo > HELD_BACK) { "a body that breaks after $upTo bytes is too short" }
        val deadline = System.nanoTime() + timeoutMs * NANOS_PER_MS
        write(0, upTo - HELD_BACK)
        for (at in upTo - HELD_BACK until upTo) {
            if (stagedBy(minOf(deadline, System.nanoTime() + BUFFER_AGE_MS * NANOS_PER_MS))) return
            write(at, at + 1)
        }
        if (stagedBy(deadline)) return
        throw IllegalStateException("The partial file held no byte $timeoutMs ms after the body began, so the reset would test no resume").also { lapse = it }
    }

    /** Call at every request: a wait that ran out fails the retry too, so that the download ends with it and not with a later symptom. */
    fun check() {
        lapse?.let { throw it }
    }

    private suspend fun stagedBy(deadline: Long): Boolean {
        while (staged() <= 0L) {
            if (System.nanoTime() >= deadline) return false
            delay(POLL_MS)
        }
        return true
    }

    private companion object {
        const val HELD_BACK = 4
        const val BUFFER_AGE_MS = 1_100L
        const val POLL_MS = 10L
        const val NANOS_PER_MS = 1_000_000L
    }
}
