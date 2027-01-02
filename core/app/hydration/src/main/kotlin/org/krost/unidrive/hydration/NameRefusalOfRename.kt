package org.krost.unidrive.hydration

import org.krost.unidrive.NameRefusedException

/**
 * Maps a [NameRefusedException] from rename to [HydrationError.NameRefused] so its 409 cause does not turn into
 * `new_path_exists`. Null for any other failure.
 */
internal fun nameRefusal(e: Throwable): RenameResult? =
    (e as? NameRefusedException)?.let { RenameResult.Failed(HydrationError.NameRefused(it.reason, it.sibling)) }
