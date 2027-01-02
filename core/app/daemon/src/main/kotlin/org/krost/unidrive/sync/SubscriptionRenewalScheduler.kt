package org.krost.unidrive.sync

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.slf4j.LoggerFactory
import java.time.Clock
import java.time.Instant

/**
 * Schedules one webhook-subscription renewal per `(lifetime - renewBeforeExpiry)` window,
 * tied to [scope]. [renew] must be idempotent across restarts.
 */
class SubscriptionRenewalScheduler(
    private val scope: CoroutineScope,
    private val store: SubscriptionStore,
    private val renew: suspend (profileName: String) -> Unit,
    private val clock: Clock = Clock.systemUTC(),
    private val renewBeforeExpiry: java.time.Duration = java.time.Duration.ofHours(24),
) {
    private val log = LoggerFactory.getLogger(SubscriptionRenewalScheduler::class.java)
    private val jobs = mutableMapOf<String, Job>()

    /** (Re)schedules renewal for [profileName] from its persisted `expiresAt`; cancels any prior job. */
    @Synchronized
    fun schedule(profileName: String) {
        jobs.remove(profileName)?.cancel()
        val sub = store.get(profileName) ?: return
        val now = Instant.now(clock)
        val fireAt = sub.expiresAt.minus(renewBeforeExpiry)
        val delayMs =
            java.time.Duration
                .between(now, fireAt)
                .toMillis()
                .coerceAtLeast(0L)
        val job =
            scope.launch {
                delay(delayMs)
                // Remove only this job's slot before calling renew() so isScheduledAndValid() won't short-circuit
                // and a rescheduled replacement job stays mapped.
                removeSelf(profileName, coroutineContext.job)
                try {
                    renew(profileName)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(
                        log,
                        "Scheduled webhook renewal failed for profile {}: {}: {}",
                        profileName,
                        e.nameAndStatus(),
                        LogPath.atDebug(e.message),
                    )
                }
            }
        jobs[profileName] = job
        log.debug(
            "Scheduled webhook renewal for profile {} in {}ms (expires {}, fire {})",
            profileName,
            delayMs,
            sub.expiresAt,
            fireAt,
        )
    }

    /** True when a renewal job is active and more than [renewBeforeExpiry] remains before expiry. */
    @Synchronized
    fun isScheduledAndValid(profileName: String): Boolean {
        val job = jobs[profileName] ?: return false
        if (!job.isActive) return false
        val sub = store.get(profileName) ?: return false
        val now = Instant.now(clock)
        val remaining = java.time.Duration.between(now, sub.expiresAt)
        return remaining > renewBeforeExpiry
    }

    @Synchronized
    fun cancel(profileName: String) {
        jobs.remove(profileName)?.cancel()
    }

    @Synchronized
    private fun removeSelf(
        profileName: String,
        job: Job,
    ) {
        jobs.remove(profileName, job)
    }

    @Synchronized
    fun cancelAll() {
        jobs.values.forEach { it.cancel() }
        jobs.clear()
    }
}
