package org.krost.unidrive.xtra

import org.krost.unidrive.ProviderException

/**
 * A stored X-tra file whose [XtraHeader] names another algorithm than the profile's `xtra_algorithm`. Raised by
 * [XtraEncryptedProvider] after reading the header and before any key demand, so the configured strategy never asks for
 * a passphrase or parses a body it did not write.
 *
 * Deliberately NOT a [org.krost.unidrive.PermanentDownloadFailureException]: the bytes are fine, the configuration does
 * not name them, and a permanent failure stays quarantined in `state.db` until a changed item arrives, so a file whose
 * profile switches back would never download again. As a plain [ProviderException] the engines retry it next pass and
 * the mount answers EIO. The daemon reads `xtra_algorithm` only at start, so after the restart a switch requires, a
 * profile naming the file's algorithm downloads it with no manual step.
 *
 * It costs one download per object version per run (no partial read in the provider SPI, so the header comes from the
 * full file); [XtraAlgorithmMismatchMemory] answers later downloads with this exception and no transfer. A changed
 * algorithm byte is indistinguishable from a file of the other algorithm, so it lands here, not as a content refusal.
 */
class XtraAlgorithmMismatchException(
    val storedAlgorithmId: Byte,
    val configuredAlgorithmId: Byte,
    message: String,
) : ProviderException(message)

internal fun mismatchRefusal(
    storedAlgorithmId: Byte,
    configuredAlgorithmId: Byte,
    name: String,
): XtraAlgorithmMismatchException = XtraAlgorithmMismatchException(
    storedAlgorithmId,
    configuredAlgorithmId,
    "X-tra file written with algorithm $storedAlgorithmId, the profile's xtra_algorithm decrypts " +
        "algorithm $configuredAlgorithmId: $name is left alone until the profile names its algorithm again",
)
