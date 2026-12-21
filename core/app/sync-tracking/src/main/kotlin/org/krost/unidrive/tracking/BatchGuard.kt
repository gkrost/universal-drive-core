package org.krost.unidrive.tracking

/**
 * Second line of defence behind the tracking-set invariant: refuses a delete batch when it exceeds
 * [maxDeleteRatio] of the tracked set or [maxDeleteAbsolute] deletes (either axis trips alone).
 * A tripped guard applies none of the batch's deletes; other actions still proceed.
 * A permissive guard (1.0 / [Int.MAX_VALUE]) disables it.
 */
class BatchGuard(
    private val maxDeleteRatio: Double = 0.5,
    private val maxDeleteAbsolute: Int = 50,
) {
    init {
        require(maxDeleteRatio in 0.0..1.0) { "maxDeleteRatio must be in [0.0, 1.0]" }
        require(maxDeleteAbsolute >= 0) { "maxDeleteAbsolute must be >= 0" }
    }

    /** [Verdict.Deny] carries the offending counts so the caller can render an actionable error. */
    fun inspect(
        actions: List<ReconcileAction>,
        trackedTotal: Int,
    ): Verdict {
        val deletes =
            actions.count {
                it is ReconcileAction.PropagateLocalDelete || it is ReconcileAction.PropagateRemoteDelete
            }
        if (deletes == 0) return Verdict.Allow

        val ratio = if (trackedTotal == 0) 1.0 else deletes.toDouble() / trackedTotal.toDouble()
        val ratioTrip = ratio > maxDeleteRatio
        val absoluteTrip = deletes > maxDeleteAbsolute

        return if (ratioTrip || absoluteTrip) {
            Verdict.Deny(
                deleteCount = deletes,
                trackedTotal = trackedTotal,
                ratio = ratio,
                maxRatio = maxDeleteRatio,
                maxAbsolute = maxDeleteAbsolute,
                ratioTripped = ratioTrip,
                absoluteTripped = absoluteTrip,
            )
        } else {
            Verdict.Allow
        }
    }

    sealed class Verdict {
        object Allow : Verdict()

        data class Deny(
            val deleteCount: Int,
            val trackedTotal: Int,
            val ratio: Double,
            val maxRatio: Double,
            val maxAbsolute: Int,
            val ratioTripped: Boolean,
            val absoluteTripped: Boolean,
        ) : Verdict() {
            fun describe(): String =
                buildString {
                    append("BatchGuard tripped: ")
                    append(deleteCount).append(" delete(s) requested ")
                    append("(tracked total: ").append(trackedTotal).append(", ")
                    append("ratio: ").append("%.2f".format(ratio)).append(").")
                    if (ratioTripped) {
                        append(" Ratio exceeds ").append("%.2f".format(maxRatio)).append(".")
                    }
                    if (absoluteTripped) {
                        append(" Absolute count exceeds ").append(maxAbsolute).append(".")
                    }
                    append(" No deletes applied this pass.")
                }
        }
    }
}
