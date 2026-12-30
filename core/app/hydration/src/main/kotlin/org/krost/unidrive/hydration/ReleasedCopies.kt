package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.Logger
import java.util.concurrent.ConcurrentHashMap

/**
 * The cache copies nothing holds any more, each with the time it may go (gkrost/universal-drive-core#1711): a profile without
 * a content cache evicts these instead of walking its cache folder for them. [evict] decides and deletes, one batch at a time
 * under [passes], the lock of the walks. A path it keeps leaves the queue too: whatever ends that use offers it again, and the
 * next walk finds the rest. A handle keeps the name its file was opened under, so a rename notes the new name: the copy stays
 * while [isOpen] knows the old one, and the close of the old name offers the new one. With a content cache ([active] false)
 * nothing is kept here.
 */
internal class ReleasedCopies(
    private val active: Boolean,
    private val delayMs: Long,
    private val scope: CoroutineScope,
    private val passes: Mutex,
    private val log: Logger,
    private val clock: () -> Long,
    private val usedUntil: (String) -> Long,
    private val isOpen: (String) -> Boolean,
    private val evict: suspend (String) -> Unit,
) {
    private val goesAt = HashMap<String, Long>()
    private var running = false
    private var sleepsUntil = Long.MIN_VALUE
    private val earlier = Channel<Unit>(Channel.CONFLATED)
    private val openedAs = ConcurrentHashMap<String, String>()

    /** Nothing holds the copy of [path] any more: it may go [delayMs] from now, or when its grace ends if that is later. */
    fun release(path: String) = offer(path, clock() + delayMs)

    fun offer(path: String, atMs: Long) {
        if (!active) return
        for (copy in openedAs.filterValues { it == path }.keys + path) enqueue(copy, atMs)
        if (!isOpen(path)) openedAs.values.removeIf { it == path }
    }

    private fun enqueue(path: String, atMs: Long) {
        val start =
            synchronized(goesAt) {
                val at = goesAt.merge(path, maxOf(atMs, usedUntil(path)), ::maxOf)!!
                if (running && at < sleepsUntil) earlier.trySend(Unit)
                !running.also { running = true }
            }
        if (start) scope.launch { run() }
    }

    fun isOpenUnderOldName(path: String): Boolean = openedAs[path]?.let(isOpen) == true

    /** A rename of a file or folder; [open] are the names of the open handles. */
    fun move(from: String, to: String, open: Collection<String>) {
        fun renamed(path: String) = if (path == from || path.startsWith("$from/")) to + path.removePrefix(from) else null
        if (!active) return
        openedAs.values.removeIf { !isOpen(it) }
        for (path in openedAs.keys) renamed(path)?.let { now -> openedAs.remove(path)?.let { openedAs[now] = it } }
        for (path in open) renamed(path)?.let { openedAs[it] = path }
        synchronized(goesAt) {
            for (path in goesAt.keys.toList()) renamed(path)?.let { goesAt.merge(it, goesAt.remove(path)!!, ::maxOf) }
        }
    }

    private suspend fun run() {
        while (true) {
            val waitMs =
                synchronized(goesAt) {
                    val next = goesAt.values.minOrNull()
                    if (next == null) {
                        running = false
                        return
                    }
                    sleepsUntil = next
                    next - clock()
                }
            if (waitMs > 0) withTimeoutOrNull(maxOf(waitMs, BATCH_MS)) { earlier.receive() } else passes.withLock { evictDue() }
        }
    }

    @Suppress("TooGenericExceptionCaught") // whatever one copy meets, the others still go
    private suspend fun evictDue() {
        val now = clock()
        for (path in synchronized(goesAt) { goesAt.filterValues { it <= now }.keys.onEach(goesAt::remove) }) {
            try {
                if (usedUntil(path) > now) enqueue(path, now) else evict(path)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.debug("the released copy of {} stays until the next walk: {}", path, e.message)
            }
        }
    }

    private companion object {
        const val BATCH_MS = 1_000L // copies let go of one after another go together
    }
}
