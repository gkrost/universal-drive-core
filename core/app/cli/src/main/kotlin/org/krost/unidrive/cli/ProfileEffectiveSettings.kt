package org.krost.unidrive.cli

import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.put
import org.krost.unidrive.ProviderRegistry
import org.krost.unidrive.engine.effectiveTransferBudget
import org.krost.unidrive.engine.transferBudgetCap
import org.krost.unidrive.sync.MAX_CONCURRENT_TRANSFERS
import org.krost.unidrive.sync.RawGeneral
import org.krost.unidrive.sync.RawProvider
import org.krost.unidrive.sync.verifyIntegrityEffective

/**
 * #1681: the values a profile's daemon runs with, beside the configured ones of `profile list --json`. Offline: the
 * cap comes from the provider's static metadata. A transfer member is null when the provider type is unknown, and the
 * effective one also when the configured value is out of range (the daemon refuses to start on it).
 */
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
    put("verify_integrity_effective", verifyIntegrityEffective(rp.verify_integrity, general.verify_integrity))
}
