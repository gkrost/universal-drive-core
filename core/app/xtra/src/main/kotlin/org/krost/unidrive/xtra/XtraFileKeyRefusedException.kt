package org.krost.unidrive.xtra

import java.security.GeneralSecurityException

/**
 * A wrapped-key slot the strategy's loaded key material does not unwrap: a changed slot, or a file of another
 * installation's key (RSA-OAEP cannot tell the two apart). [XtraEncryptedProvider] refuses the content permanently.
 * Raised only around the unwrap, never around loading the key store, so a wrong passphrase or a missing key file stays
 * this installation's error and never quarantines content.
 */
class XtraFileKeyRefusedException(
    message: String,
    cause: Throwable? = null,
) : GeneralSecurityException(message, cause)
