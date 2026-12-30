package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.put
import org.krost.unidrive.ProviderRegistry
import org.krost.unidrive.engine.effectiveTransferBudget
import org.krost.unidrive.engine.transferBudgetCap
import org.krost.unidrive.sync.DirectionKbps
import org.krost.unidrive.sync.MAX_CONCURRENT_TRANSFERS
import org.krost.unidrive.sync.RawGeneral
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.sync.bandwidthLimitsOf
import org.krost.unidrive.sync.verifyIntegrityEffective

internal fun JsonObjectBuilder.putEffectiveSettings(
    general: RawGeneral,
    rp: RawProvider,
    type: String,
) {
    val metadata = ProviderRegistry.getMetadata(type)
    val own = rp.max_concurrent_transfers
    val usable = own == null || own in 1..MAX_CONCURRENT_TRANSFERS
    put("max_concurrent_transfers_effective", metadata?.takeIf { usable }?.let { effectiveTransferBudget(own, it) })
    put("max_concurrent_transfers_cap", metadata?.let { transferBudgetCap(it) })
    val generalKbps = DirectionKbps(general.max_download_kbps, general.max_upload_kbps)
    val ownKbps = DirectionKbps(rp.max_download_kbps, rp.max_upload_kbps)
    val limits = bandwidthLimitsOf(general.max_bandwidth_kbps, generalKbps, ownKbps)
    // A negative value of either key, in either section, refuses the start: nothing runs at it.
    val startable = listOf(generalKbps, ownKbps).flatMap { listOfNotNull(it.download, it.upload) }.all { it >= 0 }
    put("max_download_kbps_effective", (limits.download ?: 0).takeIf { startable })
    put("max_upload_kbps_effective", (limits.upload ?: 0).takeIf { startable })
    put("verify_integrity_effective", verifyIntegrityEffective(rp.verify_integrity, general.verify_integrity))
}
