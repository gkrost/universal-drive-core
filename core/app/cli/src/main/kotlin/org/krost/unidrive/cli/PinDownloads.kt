package org.krost.unidrive.cli

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.krost.unidrive.hydration.HydrateResult
import org.krost.unidrive.hydration.HydrationError
import org.krost.unidrive.hydration.PauseGate
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap

/**
 * gkrost/universal-drive-core#1450: the eager downloads of pinned files, one at a time behind any earlier batch.
 *
 *  - A path is queued once: a second trigger (a full listing, another pin) while it waits adds nothing.
 *  - Just before its download the row is read again: a file unpinned, freed of its pin, hydrated, quarantined or deleted
 *    meanwhile is not downloaded, so an `unpin` stops the downloads it no longer wants.
 *  - A pause (`daemon.pause`, the metered auto-pause) stops the batch at the first `paused` answer; the files that were
 *    left wait for the resume, and one line says so.
 *  - A file whose download fails is tried again at the next trigger, at most [MAX_FAILURES] times in this daemon run;
 *    the first failure is a WARN, the later ones DEBUG.
 */
internal class PinDownloads(
    private val db: StateDatabase,
    private val hydrate: suspend (String) -> HydrateResult,
    private val scope: CoroutineScope,
    private val pause: PauseGate? = null,
) {
    private val log = LoggerFactory.getLogger(PinDownloads::class.java)
    private val running = Mutex()
    private val queued: MutableSet<String> = ConcurrentHashMap.newKeySet()
    private val waitingForResume: MutableSet<String> = ConcurrentHashMap.newKeySet()
    private val failures = ConcurrentHashMap<String, Int>()

    init {
        pause?.onResume { enqueue(waitingForResume.toList().also { waitingForResume.removeAll(it.toSet()) }) }
    }

    fun enqueue(paths: Collection<String>): Job {
        val fresh = paths.filter { it !in waitingForResume && queued.add(it) }
        return scope.launch {
            if (fresh.isEmpty()) return@launch
            running.withLock { run(fresh) }
        }
    }

    private suspend fun run(batch: List<String>) {
        for ((i, path) in batch.withIndex()) {
            if (!wanted(path)) {
                queued.remove(path)
                continue
            }
            val r = hydrate(path)
            queued.remove(path)
            if (r !is HydrateResult.Failed) continue
            if (r.error == HydrationError.Paused) {
                val left = batch.drop(i) // this file too: its transfer was aborted mid-flight
                queued.removeAll(left.toSet())
                if (pause?.isPaused != true) {
                    enqueue(left) // the daemon resumed while the transfer was aborted; the download starts over
                    return
                }
                waitingForResume += left
                log.info("pinned downloads wait for the daemon to resume: {} file(s)", left.size)
                return
            }
            val n = failures.merge(path, 1, Int::plus) ?: 1
            if (n == 1) log.warn("pinned file {} not downloaded: {}", LogPath.of(path), r.error.javaClass.simpleName)
            log.debug("pinned file {} not downloaded ({} of {}): {}", path, n, MAX_FAILURES, r.error.message)
        }
    }

    private fun wanted(path: String): Boolean {
        val row = db.getEntry(path) ?: return false
        return row.isPinned && !row.isFolder && !row.isHydrated && !row.downloadQuarantined && (failures[path] ?: 0) < MAX_FAILURES
    }

    companion object {
        const val MAX_FAILURES = 3
    }
}
