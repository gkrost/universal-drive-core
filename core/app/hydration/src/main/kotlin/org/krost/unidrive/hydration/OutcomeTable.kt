package org.krost.unidrive.hydration

/**
 * The last outcome of every handle, in memory for [OUTCOME_TTL_MS] (at most [OUTCOME_CAP]), fed at the fan-out so it
 * needs no subscriber: a reconnecting client asks `hydration.handle_status`. Lost on restart; the upload's replay
 * reports under the client's handle id ([HydrationImpl.replayPendingUploads]).
 */
internal class OutcomeTable(private val nowMs: () -> Long) {
    private class Outcome(val atMs: Long, val line: String)

    private val byHandle = LinkedHashMap<String, Outcome>()

    @Synchronized
    fun record(handleId: String, line: String) {
        byHandle.remove(handleId) // re-insert at the end: the map stays in age order
        byHandle[handleId] = Outcome(nowMs(), line)
        expire()
        while (byHandle.size > OUTCOME_CAP) byHandle.remove(byHandle.keys.first())
    }

    @Synchronized
    fun lookup(handleId: String): String? {
        expire()
        return byHandle[handleId]?.line
    }

    private fun expire() {
        val cutoff = nowMs() - OUTCOME_TTL_MS
        val it = byHandle.values.iterator()
        while (it.hasNext() && it.next().atMs < cutoff) it.remove()
    }

    companion object {
        const val OUTCOME_TTL_MS = 10 * 60_000L
        const val OUTCOME_CAP = 4096
    }
}
