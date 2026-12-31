package org.krost.unidrive.internxt

import org.krost.unidrive.AuthenticationException

/** Email or password rejected by the login routes. */
class BadCredentialsException(
    message: String,
    requestId: String? = null,
) : AuthenticationException(message, requestId = requestId)

/** The login challenge says `tfa: true` and no code was supplied. */
class TfaRequiredException(
    message: String = "Two-factor authentication code required",
    requestId: String? = null,
) : AuthenticationException(message, requestId = requestId)

/** The TFA code was rejected; email and password are fine. */
class TfaInvalidException(
    message: String,
    requestId: String? = null,
) : AuthenticationException(message, requestId = requestId)
