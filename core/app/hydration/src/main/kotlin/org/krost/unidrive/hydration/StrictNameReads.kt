package org.krost.unidrive.hydration

import org.krost.unidrive.NameRefusedException
import org.krost.unidrive.sync.StateDatabase

/**
 * The refusal of a read or hydrate of an item the provider's strict-name mode blocks, or null. It is not materialised,
 * or the download's row write would clear the block until the next poll. A too-similar-sibling block stays readable.
 */
internal fun StateDatabase.strictNameRefusal(path: String): HydrationError? =
    nameBlock(path)
        ?.takeIf { it.reason.startsWith(NameRefusedException.NAME_INCOMPATIBLE) }
        ?.let { HydrationError.NameRefused(it.reason, null) }
