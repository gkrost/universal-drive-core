package org.krost.unidrive.engine

import org.krost.unidrive.ProviderMetadata

/** The provider's audited transfer cap; 4 for a host that names no known provider (a test). */
fun transferBudgetCap(metadata: ProviderMetadata?): Int = metadata?.maxConcurrentTransfers ?: 4

/** The transfer budget a profile runs at: its `max_concurrent_transfers` may lower the audited cap, never widen it. */
fun effectiveTransferBudget(
    override: Int?,
    metadata: ProviderMetadata?,
): Int = minOf(override?.coerceAtLeast(1) ?: Int.MAX_VALUE, transferBudgetCap(metadata))
